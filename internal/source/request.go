package source

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/route"
)

// maxBody is the limit for the body of a request, one for the whole API.
const maxBody = 32 << 20

// maxDecisions is how many bytes of decisions the answer to one request holds.
// A record may give thousands of events, so without a limit one request would
// take gigabytes until its answer goes out.
const maxDecisions = 32 << 20

// headerPrefix starts the headers of a request that become headers of its
// records.
const headerPrefix = "x-record-"

var topicPattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,249}$`)

// request is a request on its way through Run.
type request struct {
	records *recordReader
	// sync tells that the answer holds the decisions on the records.
	sync bool
	// room is how many bytes of decisions the answer still takes. It belongs
	// to Run.
	room int
	// reply is written by Run and read after done is closed.
	reply syncReply
	// done is closed when all records of the request are written for good.
	done chan struct{}
}

// reply is the answer: what became of the records.
type reply struct {
	Records int `json:"records"`
	Events  int `json:"events"`
	Labels  int `json:"labels"`
	Skipped int `json:"skipped"`
	DLQ     int `json:"dlq"`
}

// syncReply is the answer to a request with sync=1.
type syncReply struct {
	reply
	// Decisions are on the events of the request, from every pipeline and of
	// every level.
	Decisions []json.RawMessage `json:"decisions"`
	// Omitted is how many decisions are over maxDecisions and not here.
	Omitted int `json:"decisions_omitted"`
}

func (r *reply) add(results []Result) {
	r.Records += len(results)
	for i := range results {
		switch results[i].Outcome {
		case route.Skipped:
			r.Skipped++
		case route.Failed:
			r.DLQ++
		}
		r.Events += results[i].Events
		r.Labels += results[i].Labels
	}
}

func newRequest(records *recordReader, sync bool) *request {
	return &request{
		records: records,
		sync:    sync,
		room:    maxDecisions,
		// Without decisions the answer has an empty list and not null.
		reply: syncReply{Decisions: []json.RawMessage{}},
		done:  make(chan struct{}),
	}
}

// take adds the decisions of an acknowledged batch to the answer.
func (r *request) take(d *decided) {
	r.room = d.room
	r.reply.Decisions = append(r.reply.Decisions, d.list...)
	r.reply.Omitted += d.omitted
}

// answer is the body of the answer to a request that is written for good.
func (r *request) answer() any {
	if r.sync {
		return r.reply
	}
	return r.reply.reply
}

// ServeHTTP takes the records of a request to the topic named in the path as
// {topic}. The body is one record, or a record in every line when it is NDJSON.
// With envelope=1 it is not the record itself but its envelope, and with sync=1
// the answer holds the decisions on the events of the request.
func (i *Ingest) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	taken, status, err := i.accept(w, r)
	if err != nil {
		writeError(w, status, err.Error())
		return
	}
	if !taken.records.more() {
		writeJSON(w, http.StatusOK, taken.answer())
		return
	}
	select {
	case i.requests <- taken:
	case <-i.stopped:
		writeError(w, http.StatusServiceUnavailable, "the process is stopping")
		return
	case <-r.Context().Done():
		return
	}
	// From here on the records are written even when the client has gone.
	select {
	case <-taken.done:
	case <-i.stopped:
		// Both may have come: the last batch is written before the stop.
		select {
		case <-taken.done:
		default:
			writeError(w, http.StatusServiceUnavailable, "the process is stopping")
			return
		}
	case <-r.Context().Done():
		return
	}
	writeJSON(w, http.StatusOK, taken.answer())
}

// accept reads a request and checks all of it before a single record is taken.
// With an error it returns the status of the answer.
func (i *Ingest) accept(w http.ResponseWriter, r *http.Request) (*request, int, error) {
	at := i.now()
	topic := r.PathValue("topic")
	if !topicPattern.MatchString(topic) {
		return nil, http.StatusBadRequest, errors.New("the topic must be 1 to 249 characters out of A-Z, a-z, 0-9, '.', '_' and '-'")
	}
	query := r.URL.Query()
	inEnvelope, err := flagOf(query, "envelope")
	if err != nil {
		return nil, http.StatusBadRequest, err
	}
	sync, err := flagOf(query, "sync")
	if err != nil {
		return nil, http.StatusBadRequest, err
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	if err != nil {
		if tooLarge := (*http.MaxBytesError)(nil); errors.As(err, &tooLarge) {
			return nil, http.StatusRequestEntityTooLarge, fmt.Errorf("the body is bigger than %d bytes", tooLarge.Limit)
		}
		return nil, http.StatusBadRequest, errors.New("the body could not be read")
	}
	mediaType, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	bodies := bodyReader{rest: body, whole: mediaType != "application/x-ndjson"}
	template := event.Record{Source: NameHTTP, Topic: topic, Partition: partitionHTTP, Time: at}
	if inEnvelope {
		for number, check := 1, bodies; ; number++ {
			body, ok := check.next()
			if !ok {
				break
			}
			if _, err := openEnvelope(body, template); err != nil {
				return nil, http.StatusBadRequest, fmt.Errorf("record %d: %w", number, err)
			}
		}
	} else {
		template.Headers = recordHeaders(r.Header)
	}
	return newRequest(newRecordReader(bodies, template, inEnvelope), sync), 0, nil
}

// flagOf reads a parameter that is either 1 or absent.
func flagOf(query url.Values, name string) (bool, error) {
	if !query.Has(name) {
		return false, nil
	}
	if query.Get(name) != "1" {
		return false, fmt.Errorf("the parameter %s may only be 1", name)
	}
	return true, nil
}

// recordHeaders returns the headers a request gives to its records.
func recordHeaders(headers http.Header) map[string]string {
	record := make(map[string]string)
	for name, values := range headers {
		if name, ok := strings.CutPrefix(strings.ToLower(name), headerPrefix); ok && name != "" {
			// As in Kafka, the last of several headers holds.
			record[name] = values[len(values)-1]
		}
	}
	return record
}

// bodyReader cuts a body into the bodies of records. A copy of it reads the
// same bodies once more.
type bodyReader struct {
	rest []byte
	// whole tells that the body is one record, even an empty one.
	whole bool
	read  bool
}

func (b *bodyReader) next() ([]byte, bool) {
	if b.whole {
		body := b.rest
		b.rest = nil
		first := !b.read
		b.read = true
		return body, first
	}
	for len(b.rest) > 0 {
		var line []byte
		line, b.rest, _ = bytes.Cut(b.rest, []byte("\n"))
		if line = bytes.TrimSuffix(line, []byte("\r")); len(line) > 0 {
			return line, true
		}
	}
	return nil, false
}

// recordReader makes the records of a request one by one: a body of the
// greatest size may hold millions of them.
type recordReader struct {
	bodies bodyReader
	// template is a record without its body.
	template   event.Record
	inEnvelope bool
	// body is the body of the next record when ahead is true.
	body  []byte
	ahead bool
}

func newRecordReader(bodies bodyReader, template event.Record, inEnvelope bool) *recordReader {
	r := &recordReader{bodies: bodies, template: template, inEnvelope: inEnvelope}
	r.body, r.ahead = r.bodies.next()
	return r
}

// more tells whether next has a record to give.
func (r *recordReader) more() bool {
	return r.ahead
}

// next returns the next record, without its offset. The records of a request
// share one map of headers.
func (r *recordReader) next() event.Record {
	record := r.template
	if r.inEnvelope {
		// The envelopes are checked before the first record is taken.
		record, _ = openEnvelope(r.body, r.template)
	} else {
		record.Value = r.body
	}
	r.body, r.ahead = r.bodies.next()
	return record
}

// openEnvelope turns an envelope into its record. The template has the topic
// of the path and the time for a record without its own. The error does not
// quote the envelope.
func openEnvelope(body []byte, template event.Record) (event.Record, error) {
	record := template
	// The fields are not left to a struct: it would take names in any case
	// and null for no value.
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil || fields == nil {
		return record, errors.New("the envelope is not a JSON object")
	}
	value, ok := fields["value"]
	if !ok {
		return record, errors.New("the envelope has no field value")
	}
	record.Value = value
	delete(fields, "value")

	topic := template.Topic
	var ts int64
	var headers map[string]*string
	for _, field := range []struct {
		name   string
		target any
		kind   string
	}{
		{"key", &record.Key, "a string"},
		{"headers", &headers, "an object of strings"},
		{"ts", &ts, "an integer, in milliseconds of Unix"},
		{"topic", &topic, "a string"},
	} {
		value, ok := fields[field.name]
		if !ok {
			continue
		}
		if err := json.Unmarshal(value, field.target); err != nil || string(value) == "null" {
			return record, fmt.Errorf("the field %s of the envelope must be %s", field.name, field.kind)
		}
		if field.name == "ts" {
			record.Time = time.UnixMilli(ts)
		}
		delete(fields, field.name)
	}
	if len(fields) > 0 {
		return record, errors.New("the envelope has a field beside value, key, headers, ts and topic")
	}
	if topic != template.Topic {
		return record, errors.New("the topic of the envelope is not the topic of the path")
	}
	record.Headers = make(map[string]string, len(headers))
	for name, header := range headers {
		if header == nil {
			return record, errors.New("the field headers of the envelope must be an object of strings")
		}
		record.Headers[name] = *header
	}
	return record, nil
}

// errorCodes are the codes of the API for the statuses the intake answers with.
var errorCodes = map[int]string{
	http.StatusBadRequest:            "bad_request",
	http.StatusRequestEntityTooLarge: "too_large",
	http.StatusServiceUnavailable:    "unavailable",
}

func writeError(w http.ResponseWriter, status int, message string) {
	type apiError struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	writeJSON(w, status, map[string]apiError{"error": {errorCodes[status], message}})
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	encoder := json.NewEncoder(w)
	// A decision goes out as the bytes that lie in the storage.
	encoder.SetEscapeHTML(false)
	// An error here means the client has gone: there is nobody to tell.
	_ = encoder.Encode(body)
}
