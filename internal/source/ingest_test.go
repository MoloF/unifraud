package source

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/store"
)

// intake is the HTTP intake behind a server, with its storage and handler.
type intake struct {
	t       testing.TB
	handler *handler
	log     *logBuffer
	clock   *clock
	ingest  *Ingest
	running *running
	server  *httptest.Server
}

// routesOfIntake give an event and a label of every record with an ID; a record
// with "off" is skipped.
const routesOfIntake = `
routes:
  - name: orders
    topics: ["*"]
    when: body.off != true
    event: {type: seen, entity: {type: user, id: =body.id}, attrs: {mark: '=headers["x-mark"] ?? ""'}}
  - name: marks
    topics: ["*"]
    when: body.bad == true
    label: {name: known, value: 1, entity: {type: user, id: =body.id}}
`

func newIntake(t testing.TB, s store.Store, linger time.Duration, engine string) *intake {
	t.Helper()
	loaded := loadConfig(t, engine+routesOfIntake)
	moment := &clock{now: time.Date(2026, 3, 3, 9, 15, 0, 123_456_789, time.UTC)}
	n := &intake{t: t, handler: newHandler(t, s, loaded, moment.Now), log: &logBuffer{}, clock: moment}
	n.ingest = NewIngest(linger, Options{Store: s, MaxBatch: loaded.Engine.MaxBatch, Log: newLog(n.log), Now: moment.Now})
	mux := http.NewServeMux()
	mux.Handle("POST /api/v1/ingest/{topic}", n.ingest)
	n.server = httptest.NewServer(mux)
	t.Cleanup(n.server.Close)
	return n
}

func (n *intake) run() *intake {
	n.running = run(n.t, n.ingest, n.handler)
	return n
}

// post sends a request and returns the status and the body of the answer.
// headers are pairs of names and values.
func (n *intake) post(target string, body io.Reader, headers ...string) (int, string) {
	n.t.Helper()
	status, answer, err := n.send(context.Background(), target, body, headers...)
	if err != nil {
		n.t.Fatalf("post %s: %v", target, err)
	}
	return status, answer
}

func (n *intake) send(ctx context.Context, target string, body io.Reader, headers ...string) (int, string, error) {
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, n.server.URL+"/api/v1/ingest/"+target, body)
	if err != nil {
		return 0, "", err
	}
	for i := 0; i < len(headers); i += 2 {
		r.Header.Add(headers[i], headers[i+1])
	}
	response, err := n.server.Client().Do(r)
	if err != nil {
		return 0, "", err
	}
	defer response.Body.Close()
	answer, err := io.ReadAll(response.Body)
	if got := response.Header.Get("Content-Type"); err == nil && got != "application/json" && response.StatusCode != http.StatusNotFound {
		err = fmt.Errorf("content type %q", got)
	}
	return response.StatusCode, strings.TrimSpace(string(answer)), err
}

// records returns the records of the written batches, in order.
func (n *intake) records() []event.Record {
	n.handler.mu.Lock()
	defer n.handler.mu.Unlock()
	var records []event.Record
	for _, b := range n.handler.batches {
		records = append(records, b.Records...)
	}
	return records
}

const ndjson = "application/x-ndjson"

func TestIngest_records(t *testing.T) {
	checkGoroutines(t)
	at := time.Date(2026, 3, 3, 9, 15, 0, 123_456_789, time.UTC)
	record := func(offset int64, value string) event.Record {
		return event.Record{Source: "http", Topic: "shop.orders", Partition: -1, Offset: offset, Headers: map[string]string{}, Value: []byte(value), Time: at}
	}
	with := func(r event.Record, change func(*event.Record)) event.Record {
		change(&r)
		return r
	}
	tests := []struct {
		name    string
		target  string
		body    string
		headers []string
		answer  string
		want    []event.Record
	}{
		{
			name: "one object", target: "shop.orders", body: "{\"id\": 1}\n",
			answer: `{"records":1,"events":1,"labels":0,"skipped":0,"dlq":0}`,
			want:   []event.Record{record(0, "{\"id\": 1}\n")},
		},
		{
			name: "object over several lines", target: "shop.orders", body: "{\n\"id\":\n1}", headers: []string{"Content-Type", "application/json"},
			answer: `{"records":1,"events":1,"labels":0,"skipped":0,"dlq":0}`,
			want:   []event.Record{record(0, "{\n\"id\":\n1}")},
		},
		{
			name: "lines", target: "shop.orders", headers: []string{"Content-Type", ndjson + "; charset=utf-8"},
			body:   "{\"id\": 1}\n\r\n\n{\"id\": 2, \"bad\": true}\r\n  \n{\"off\": true}\n{\"id\": ",
			answer: `{"records":5,"events":2,"labels":1,"skipped":1,"dlq":2}`,
			want:   []event.Record{record(0, `{"id": 1}`), record(1, `{"id": 2, "bad": true}`), record(2, "  "), record(3, `{"off": true}`), record(4, `{"id": `)},
		},
		{
			name: "empty body", target: "shop.orders",
			answer: `{"records":1,"events":0,"labels":0,"skipped":1,"dlq":0}`,
			want:   []event.Record{record(0, "")},
		},
		{
			name: "no lines", target: "shop.orders", body: "\n\r\n", headers: []string{"Content-Type", ndjson},
			answer: `{"records":0,"events":0,"labels":0,"skipped":0,"dlq":0}`,
		},
		{
			name: "no lines, with the decisions", target: "shop.orders?sync=1", body: "\n", headers: []string{"Content-Type", ndjson},
			answer: `{"records":0,"events":0,"labels":0,"skipped":0,"dlq":0,"decisions":[],"decisions_omitted":0}`,
		},
		{
			name: "broken body", target: "shop.orders", body: "\xff{",
			answer: `{"records":1,"events":0,"labels":0,"skipped":0,"dlq":1}`,
			want:   []event.Record{record(0, "\xff{")},
		},
		{
			name: "headers", target: "shop.orders?sync=1", body: "{\"id\": 1}\n{\"id\": 2}",
			headers: []string{"Content-Type", ndjson, "X-Record-X-Event-Id", "evt-7f3a", "x-record-a", "1", "X-RECORD-A", "2", "X-Record-", "none", "X-Other", "none"},
			answer:  `{"records":2,"events":2,"labels":0,"skipped":0,"dlq":0,"decisions":[],"decisions_omitted":0}`,
			want: []event.Record{
				with(record(0, `{"id": 1}`), func(r *event.Record) { r.Headers = map[string]string{"x-event-id": "evt-7f3a", "a": "2"} }),
				with(record(1, `{"id": 2}`), func(r *event.Record) { r.Headers = map[string]string{"x-event-id": "evt-7f3a", "a": "2"} }),
			},
		},
		{
			name: "envelope", target: "shop.orders?envelope=1", headers: []string{"X-Record-A", "not read"},
			body:   `{"value": {"id" : 1}, "key": "1042", "headers": {"X-Event-Id": "evt-7f3a"}, "ts": 1773480413120, "topic": "shop.orders"}`,
			answer: `{"records":1,"events":1,"labels":0,"skipped":0,"dlq":0}`,
			want: []event.Record{with(record(0, `{"id" : 1}`), func(r *event.Record) {
				r.Key, r.Headers, r.Time = "1042", map[string]string{"X-Event-Id": "evt-7f3a"}, time.UnixMilli(1773480413120)
			})},
		},
		{
			name: "envelopes in lines", target: "shop.orders?envelope=1", headers: []string{"Content-Type", ndjson},
			body:   "{\"value\": \"text\"}\n\n{\"value\": null , \"ts\": -1}\n",
			answer: `{"records":2,"events":0,"labels":0,"skipped":0,"dlq":2}`,
			want: []event.Record{
				record(0, `"text"`),
				with(record(1, `null`), func(r *event.Record) { r.Time = time.UnixMilli(-1) }),
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := newIntake(t, newMemory(t), 0, "").run()
			status, answer := n.post(tt.target, strings.NewReader(tt.body), tt.headers...)
			if status != http.StatusOK || answer != tt.answer {
				t.Errorf("answer %d %s, want %s", status, answer, tt.answer)
			}
			got := n.records()
			if len(got) != len(tt.want) {
				t.Fatalf("%d records, want %d: %+v", len(got), len(tt.want), got)
			}
			for i, want := range tt.want {
				if !got[i].Time.Equal(want.Time) {
					t.Errorf("time of record %d is %v, want %v", i, got[i].Time, want.Time)
				}
				got[i].Time = want.Time
				if string(got[i].Value) != string(want.Value) {
					t.Errorf("body of record %d is %q, want %q", i, got[i].Value, want.Value)
				}
				got[i].Value = want.Value
				if !reflect.DeepEqual(got[i], want) {
					t.Errorf("record %d\ngot  %+v\nwant %+v", i, got[i], want)
				}
			}
			if next := savedPosition(t, n.handler.store, "http", "shop.orders", -1); len(tt.want) > 0 && next != int64(len(tt.want)) {
				t.Errorf("position %d, want %d", next, len(tt.want))
			}
		})
	}
}

// TestIngest_refused checks that nothing of a refused request is taken, even
// when its first records are good.
func TestIngest_refused(t *testing.T) {
	checkGoroutines(t)
	const good = `{"value": {"id": 1}}`
	long := strings.Repeat("a", 249)
	tests := []struct {
		name    string
		target  string
		body    string
		message string
	}{
		{"character of the topic", "shop%20orders", "{}", "topic"},
		{"slash in the topic", "shop%2Forders", "{}", "topic"},
		{"letters of another alphabet", "%D0%B7", "{}", "topic"},
		{"long topic", long + "a", "{}", "topic"},
		{"envelope is not 1", "t?envelope=true", good, "envelope"},
		{"sync is not 1", "t?sync=", "{}", "sync"},
		{"envelope is not JSON", "t?envelope=1", good + "\n{", "record 2: the envelope is not a JSON object"},
		{"envelope is an array", "t?envelope=1", good + "\n[1]", "record 2: "},
		{"envelope is null", "t?envelope=1", good + "\nnull", "record 2: "},
		{"line of blanks", "t?envelope=1", good + "\n  \n", "record 2: "},
		{"no value", "t?envelope=1", good + "\n" + `{"key": "a"}`, "no field value"},
		{"field in another case", "t?envelope=1", good + "\n" + `{"Value": 1}`, "no field value"},
		{"field of another name", "t?envelope=1", good + "\n" + `{"value": 1, "offset": 7}`, "beside value"},
		{"another topic", "t?envelope=1", good + "\n" + `{"value": 1, "topic": "u"}`, "topic"},
		{"topic is null", "t?envelope=1", good + "\n" + `{"value": 1, "topic": null}`, "topic"},
		{"key is a number", "t?envelope=1", good + "\n" + `{"value": 1, "key": 5}`, "key"},
		{"key is null", "t?envelope=1", good + "\n" + `{"value": 1, "key": null}`, "key"},
		{"time is a string", "t?envelope=1", good + "\n" + `{"value": 1, "ts": "2026-03-03"}`, "ts"},
		{"time is a fraction", "t?envelope=1", good + "\n" + `{"value": 1, "ts": 1.5}`, "ts"},
		{"headers are a list", "t?envelope=1", good + "\n" + `{"value": 1, "headers": []}`, "headers"},
		{"header is a number", "t?envelope=1", good + "\n" + `{"value": 1, "headers": {"a": 1}}`, "headers"},
		{"header is null", "t?envelope=1", good + "\n" + `{"value": 1, "headers": {"a": null}}`, "headers"},
	}
	n := newIntake(t, newMemory(t), 0, "").run()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			status, answer := n.post(tt.target, strings.NewReader(tt.body), "Content-Type", ndjson)
			n.checkError(t, status, answer, http.StatusBadRequest, "bad_request", tt.message)
		})
	}
	if got := n.records(); len(got) != 0 {
		t.Errorf("%d records are taken, want none", len(got))
	}
	// The longest name passes.
	if status, answer := n.post(long, strings.NewReader("{}")); status != http.StatusOK {
		t.Errorf("a topic of 249 characters: %d %s", status, answer)
	}
}

func (n *intake) checkError(t *testing.T, status int, answer string, want int, code, message string) {
	t.Helper()
	var got struct {
		Error struct{ Code, Message string }
	}
	if err := json.Unmarshal([]byte(answer), &got); err != nil {
		t.Fatalf("answer %d %s: %v", status, answer, err)
	}
	if status != want || got.Error.Code != code || !strings.Contains(got.Error.Message, message) {
		t.Errorf("answer %d %s, want %d, %s and %q", status, answer, want, code, message)
	}
}

func TestIngest_bodyLimit(t *testing.T) {
	checkGoroutines(t)
	n := newIntake(t, newMemory(t), 0, "").run()
	line := []byte("{\"id\": 1}\n")
	body := bytes.Repeat(line, maxBody/len(line)+1)
	status, answer := n.post("t", bytes.NewReader(body), "Content-Type", ndjson)
	n.checkError(t, status, answer, http.StatusRequestEntityTooLarge, "too_large", "33554432")
	if got := n.records(); len(got) != 0 {
		t.Errorf("%d records are taken, want none", len(got))
	}
	// A body of the greatest size passes: one record with a long tail.
	exact := append([]byte(`{"id": 2}`), bytes.Repeat([]byte(" "), maxBody-len(line)+1)...)
	if status, answer := n.post("t", bytes.NewReader(exact)); status != http.StatusOK {
		t.Errorf("a body of %d bytes: %d %s", len(exact), status, answer)
	}
}

// TestIngest_answerAfterApply holds the handler and looks at the client.
func TestIngest_answerAfterApply(t *testing.T) {
	checkGoroutines(t)
	n := newIntake(t, newMemory(t), 0, "")
	reached, release := make(chan struct{}), make(chan struct{})
	n.handler.setKill(func(_ *Batch, written bool) bool {
		if !written {
			reached <- struct{}{}
			<-release
		}
		return false
	})
	n.run()
	answers := make(chan string, 1)
	go func() {
		status, answer, err := n.send(context.Background(), "t", strings.NewReader(`{"id": 1}`))
		answers <- fmt.Sprint(status, answer, err)
	}()
	<-reached
	// Nothing can tell that an answer will not come but some time without
	// it.
	select {
	case answer := <-answers:
		t.Errorf("the answer came before Apply: %s", answer)
		answers <- answer
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	if answer := <-answers; !strings.HasPrefix(answer, "200{") {
		t.Errorf("answer %s", answer)
	}
}

// TestIngest_linger sends requests at once: they come within linger and make
// one batch.
func TestIngest_linger(t *testing.T) {
	checkGoroutines(t)
	const requests = 8
	n := newIntake(t, newMemory(t), time.Hour, fmt.Sprintf("engine: {max_batch: %d}\n", 3*requests)).run()
	var wait sync.WaitGroup
	for k := range requests {
		wait.Go(func() {
			// The batch is closed by its size: an hour does not pass.
			body := strings.Repeat(fmt.Sprintf("{\"id\": %d}\n", k), 3)
			status, answer, err := n.send(context.Background(), fmt.Sprintf("t%d", k%2), strings.NewReader(body), "Content-Type", ndjson)
			if err != nil || status != http.StatusOK || answer != `{"records":3,"events":3,"labels":0,"skipped":0,"dlq":0}` {
				t.Errorf("answer %d %s, %v", status, answer, err)
			}
		})
	}
	wait.Wait()
	if got := len(n.handler.batches); got != 1 {
		t.Errorf("%d batches, want 1", got)
	}
	// Every topic has numbers of its own, in a row.
	next := map[string]int64{}
	for _, record := range n.records() {
		if record.Offset != next[record.Topic] {
			t.Errorf("record %s/%d, want number %d", record.Topic, record.Offset, next[record.Topic])
		}
		next[record.Topic]++
	}

	// A batch that is not full is closed by the time.
	n = newIntake(t, newMemory(t), time.Millisecond, "").run()
	if status, answer := n.post("t", strings.NewReader(`{"id": 1}`)); status != http.StatusOK {
		t.Errorf("answer %d %s", status, answer)
	}
}

// TestIngest_bigRequest sends more records than a batch may hold.
func TestIngest_bigRequest(t *testing.T) {
	checkGoroutines(t)
	for _, size := range []int{9, 10, 11} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			n := newIntake(t, newMemory(t), 0, "engine: {max_batch: 5}\n").run()
			var body strings.Builder
			for k := range size {
				fmt.Fprintf(&body, "{\"id\": %d}\n", k)
			}
			status, answer := n.post("t", strings.NewReader(body.String()), "Content-Type", ndjson)
			if want := fmt.Sprintf(`{"records":%d,"events":%d,"labels":0,"skipped":0,"dlq":0}`, size, size); status != http.StatusOK || answer != want {
				t.Errorf("answer %d %s, want %s", status, answer, want)
			}
			if got, want := len(n.handler.batches), (size+4)/5; got != want {
				t.Errorf("%d batches, want %d", got, want)
			}
			for k, record := range n.records() {
				if record.Offset != int64(k) || string(record.Value) != fmt.Sprintf(`{"id": %d}`, k) {
					t.Errorf("record %d has number %d and body %s", k, record.Offset, record.Value)
				}
			}
			for _, b := range n.handler.batches {
				if len(b.Records) > 5 {
					t.Errorf("a batch holds %d records, the limit is 5", len(b.Records))
				}
			}
		})
	}
}

// TestIngest_numbersGoOn opens the storage again: the numbers go on, so the IDs
// of events by default do not repeat.
func TestIngest_numbersGoOn(t *testing.T) {
	checkGoroutines(t)
	path := t.TempDir()
	var offsets []int64
	for range 3 {
		s, err := store.OpenBadger(store.BadgerOptions{Path: path, MemtableMB: 8, BlockCacheMB: 8, Log: newLog(&logBuffer{})})
		if err != nil {
			t.Fatal(err)
		}
		n := newIntake(t, s, 0, "").run()
		for range 2 {
			if status, answer := n.post("t", strings.NewReader(`{"id": 1}`)); status != http.StatusOK {
				t.Fatalf("answer %d %s", status, answer)
			}
		}
		n.running.stop()
		for _, record := range n.records() {
			offsets = append(offsets, record.Offset)
		}
		for i, item := range n.handler.items {
			if want := fmt.Sprintf("t/-1/%d", len(offsets)-2+i); item.Event.ID != want {
				t.Errorf("event %s, want %s", item.Event.ID, want)
			}
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if want := []int64{0, 1, 2, 3, 4, 5}; !reflect.DeepEqual(offsets, want) {
		t.Errorf("numbers %v, want %v", offsets, want)
	}
}

// TestIngest_positionIsRead changes the position in the storage between two
// requests: the intake keeps nothing of topics in memory.
func TestIngest_positionIsRead(t *testing.T) {
	checkGoroutines(t)
	s := newMemory(t)
	n := newIntake(t, s, 0, "").run()
	n.post("t", strings.NewReader(`{"id": 1}`))
	writes := store.NewBatch()
	PutPosition(writes, "http", Position{Topic: "t", Partition: -1, Next: 40})
	apply(t, s, writes)
	n.post("t", strings.NewReader(`{"id": 1}`))
	if got := n.records()[1].Offset; got != 40 {
		t.Errorf("number %d, want 40", got)
	}
}

// TestIngest_unavailable looks at the requests that wait when the source ends.
func TestIngest_unavailable(t *testing.T) {
	type answer struct {
		status int
		body   string
		err    error
	}
	broken := errors.New("disk is full")
	tests := []struct {
		name string
		// end brings the source to its end while a batch is with the
		// handler.
		end  func(n *intake, b *Batch)
		want error
		// taken is the answer to the request whose record is in the batch.
		taken int
	}{
		{"the batch fails", func(_ *intake, b *Batch) { b.Fail(broken) }, broken, http.StatusServiceUnavailable},
		{"the process stops and the batch is written", func(n *intake, b *Batch) {
			b.Take()
			n.running.cancel()
			n.handler.write(b)
		}, nil, http.StatusOK},
		{"the process stops before the batch is taken", func(n *intake, b *Batch) {
			n.running.cancel()
			n.handler.handle(b)
		}, nil, http.StatusServiceUnavailable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			checkGoroutines(t)
			n := newIntake(t, newMemory(t), 0, "")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			batches := make(chan *Batch)
			n.running = &running{t: t, source: n.ingest, cancel: cancel, done: make(chan struct{})}
			go func() {
				defer close(n.running.done)
				n.running.err = n.ingest.Run(ctx, batches)
			}()
			post := func() chan answer {
				answers := make(chan answer, 1)
				go func() {
					var a answer
					a.status, a.body, a.err = n.send(context.Background(), "t", strings.NewReader(`{"id": 1}`))
					answers <- a
				}()
				return answers
			}
			taken := post()
			b := <-batches
			waiting := post()
			tt.end(n, b)
			if err := n.running.wait(); !errors.Is(err, tt.want) {
				t.Errorf("the source returned %v, want %v", err, tt.want)
			}
			if a := <-taken; a.err != nil || a.status != tt.taken {
				t.Errorf("the taken request got %+v, want %d", a, tt.taken)
			}
			for _, a := range []answer{<-waiting, <-post()} {
				if a.err != nil {
					t.Fatal(a.err)
				}
				n.checkError(t, a.status, a.body, http.StatusServiceUnavailable, "unavailable", "stopping")
			}
		})
	}
}

// TestIngest_writtenAtTheStop has a request that learns at one moment that its
// records are written and that the source has stopped: the answer is 200. With
// 503 the client would send the records once more. The select of Go takes one of
// two ready cases at random, so the moment is repeated.
func TestIngest_writtenAtTheStop(t *testing.T) {
	for range 50 {
		synctest.Test(t, func(t *testing.T) {
			ingest := NewIngest(0, Options{Store: newMemory(t), MaxBatch: 1, Log: newLog(&logBuffer{}), Now: time.Now})
			answer := httptest.NewRecorder()
			go func() {
				r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(`{"id": 1}`))
				r.SetPathValue("topic", "t")
				ingest.ServeHTTP(answer, r)
			}()
			// The request waits for Run, whose part the test takes.
			synctest.Wait()
			taken := <-ingest.requests
			close(taken.done)
			close(ingest.stopped)
			synctest.Wait()
			if answer.Code != http.StatusOK {
				t.Fatalf("answer %d %s, want 200", answer.Code, answer.Body)
			}
		})
	}
}

// TestIngest_clientGone has clients that do not wait for the answer: a record
// nobody took is dropped, and one that is taken is written.
func TestIngest_clientGone(t *testing.T) {
	checkGoroutines(t)
	n := newIntake(t, newMemory(t), 0, "")
	serve := func(ctx context.Context, topic string) {
		r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/", strings.NewReader("{\"id\": 1}\n{\"id\": 2}"))
		r.SetPathValue("topic", topic)
		r.Header.Set("Content-Type", ndjson)
		n.ingest.ServeHTTP(httptest.NewRecorder(), r)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	// Run is not at work yet, so nobody takes the records.
	serve(ctx, "early")

	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	n.handler.setKill(func(_ *Batch, written bool) bool {
		if !written {
			cancel()
		}
		return false
	})
	n.run()
	serve(ctx, "late")
	waitFor(t, "record of the client that is gone", func() bool { return savedPosition(t, n.handler.store, "http", "late", -1) == 2 })
	n.handler.setKill(nil)
	if status, answer := n.post("late", strings.NewReader(`{"id": 3}`)); status != http.StatusOK {
		t.Errorf("the next request got %d %s", status, answer)
	}
	if got := savedPosition(t, n.handler.store, "http", "early", -1); got != -1 {
		t.Errorf("the topic of the first client has position %d, want none", got)
	}
}

func TestIngest_brokenPosition(t *testing.T) {
	checkGoroutines(t)
	s := newMemory(t)
	writes := store.NewBatch()
	writes.Put([]byte("o/http/t/-1"), []byte("broken"))
	apply(t, s, writes)
	n := newIntake(t, s, 0, "").run()
	status, answer := n.post("t", strings.NewReader(`{"id": 1}`))
	n.checkError(t, status, answer, http.StatusServiceUnavailable, "unavailable", "")
	if err := n.running.wait(); err == nil || !strings.Contains(err.Error(), "source http: ") {
		t.Errorf("the source returned %v", err)
	}
}

// TestIngest_failures counts the failed records and keeps their text out of the
// log.
func TestIngest_failures(t *testing.T) {
	checkGoroutines(t)
	n := newIntake(t, newMemory(t), 0, "").run()
	status, answer := n.post("t", strings.NewReader("{\"id\": 1}\n{\"off\": true}\n{\"id\": \""+secret+"\""), "Content-Type", ndjson)
	if want := `{"records":3,"events":1,"labels":0,"skipped":1,"dlq":1}`; status != http.StatusOK || answer != want {
		t.Errorf("answer %d %s, want %s", status, answer, want)
	}
	if got := n.ingest.Counts(); got != (Counts{Skipped: 1, DLQ: 1}) {
		t.Errorf("counts %+v", got)
	}
	letters := deadLetters(t, n.handler.store)
	if len(letters) != 1 || letters[0].Record.Source != "http" || letters[0].Record.Offset != 2 {
		t.Errorf("records in the DLQ: %+v", letters)
	}
	if got := n.log.lines("records went to the DLQ"); len(got) != 1 || !strings.Contains(got[0], `"source":"http"`) {
		t.Errorf("lines of the log: %v", got)
	}
	if strings.Contains(n.log.String(), secret) {
		t.Errorf("the log holds the body:\n%s", n.log)
	}
}

// TestIngest_lingerByTime counts the time by the clock of a bubble: it stands
// while the requests are on their way. The first request opens a group, and what
// comes within linger is in one batch with it.
func TestIngest_lingerByTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const linger = 5 * time.Millisecond
		loaded := loadConfig(t, routesOfIntake)
		s := newMemory(t)
		h := newHandler(t, s, loaded, time.Now)
		ingest := NewIngest(linger, Options{Store: s, MaxBatch: loaded.Engine.MaxBatch, Log: newLog(&logBuffer{}), Now: time.Now})
		running := run(t, ingest, h)
		started := time.Now()
		tests := []struct {
			// at is when a request comes, and answered is when it has its
			// answer.
			at, answered time.Duration
		}{
			{0, linger},
			{time.Millisecond, linger},
			{linger - 1, linger},
			// The group is closed: this request opens the next one.
			{linger + 1, 2*linger + 1},
			{2 * linger, 2*linger + 1},
			{time.Hour, time.Hour + linger},
		}
		var wait sync.WaitGroup
		for k, tt := range tests {
			wait.Go(func() {
				time.Sleep(tt.at)
				r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(fmt.Sprintf(`{"id": %d}`, k)))
				r.SetPathValue("topic", "t")
				answer := httptest.NewRecorder()
				ingest.ServeHTTP(answer, r)
				if took := time.Since(started); answer.Code != http.StatusOK || took != tt.answered {
					t.Errorf("request %d got %d after %v, want 200 after %v", k, answer.Code, took, tt.answered)
				}
			})
		}
		wait.Wait()
		running.stop()
		var sizes []int
		for _, b := range h.batches {
			sizes = append(sizes, len(b.Records))
		}
		if want := []int{3, 2, 1}; !reflect.DeepEqual(sizes, want) {
			t.Errorf("batches of %v records, want %v", sizes, want)
		}
	})
}

// TestIngest_clientsUnderLoad has many clients at once; some do not wait for
// their answers. The intake and its storage are closed and opened again
// meanwhile, and a client that is refused repeats its request. What is answered
// with 200 is written once, a request is written as a whole or not at all, and
// the numbers of every topic are in a row.
func TestIngest_clientsUnderLoad(t *testing.T) {
	checkGoroutines(t)
	const clients, requests, restarts = 12, 60, 4
	loaded := loadConfig(t, routesOfIntake)
	path := t.TempDir()
	disk := openBadgerAt(t, path)
	defer func() { _ = disk.Close() }()
	h := newHandler(t, disk, loaded, time.Now)
	var current atomic.Pointer[Ingest]
	start := func() *running {
		ingest := NewIngest(time.Millisecond, Options{Store: disk, MaxBatch: loaded.Engine.MaxBatch, Log: newLog(&logBuffer{}), Now: time.Now})
		current.Store(ingest)
		return run(t, ingest, h)
	}
	r := start()
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/ingest/{topic}", func(w http.ResponseWriter, r *http.Request) { current.Load().ServeHTTP(w, r) })
	server := httptest.NewServer(mux)
	defer server.Close()

	var mu sync.Mutex
	// answered are the records of the requests with the answer 200, left the
	// requests whose clients have gone.
	var answered []string
	var left [][]string
	refused := 0
	client := func(number int) error {
		random := rand.New(rand.NewPCG(uint64(number), 100004))
		n := &intake{t: t, server: server}
		for k := range requests {
			var ids []string
			var body strings.Builder
			for i := range 1 + random.IntN(4) {
				ids = append(ids, fmt.Sprintf("%d-%d-%d", number, k, i))
				fmt.Fprintf(&body, "{\"id\": %q}\n", ids[i])
			}
			topic := fmt.Sprintf("t%d", random.IntN(3))
			ctx, cancel := context.WithCancel(context.Background())
			if k%4 == 0 {
				ctx, cancel = context.WithTimeout(context.Background(), time.Duration(random.IntN(3000))*time.Microsecond)
			}
			for {
				status, answer, err := n.send(ctx, topic, strings.NewReader(body.String()), "Content-Type", ndjson)
				mu.Lock()
				switch {
				case err != nil && ctx.Err() != nil:
					left = append(left, ids)
				case err != nil:
				case status == http.StatusOK && answer == fmt.Sprintf(`{"records":%d,"events":%[1]d,"labels":0,"skipped":0,"dlq":0}`, len(ids)):
					answered = append(answered, ids...)
				case status == http.StatusServiceUnavailable:
					refused++
				default:
					err = fmt.Errorf("answer %d %s", status, answer)
				}
				mu.Unlock()
				if err != nil && ctx.Err() == nil {
					cancel()
					return err
				}
				if status != http.StatusServiceUnavailable {
					break
				}
			}
			cancel()
		}
		return nil
	}
	var wait sync.WaitGroup
	for number := range clients {
		wait.Go(func() {
			if err := client(number); err != nil {
				t.Errorf("client %d: %v", number, err)
			}
		})
	}
	for range restarts {
		seen := h.count()
		waitFor(t, "records of the clients", func() bool { return h.count() > seen+100 })
		r.stop()
		if err := disk.Close(); err != nil {
			t.Fatalf("close the storage: %v", err)
		}
		disk = openBadgerAt(t, path)
		h.setStore(disk)
		r = start()
	}
	wait.Wait()
	r.stop()

	written := make(map[string]int)
	for _, id := range h.entities() {
		written[id]++
	}
	for _, id := range answered {
		if written[id] != 1 {
			t.Errorf("record %s has the answer 200 and is written %d times", id, written[id])
		}
		delete(written, id)
	}
	for _, ids := range left {
		for _, id := range ids {
			if written[id] > 1 || written[id] != written[ids[0]] {
				t.Errorf("record %s of a client that has gone is written %d times, the first of its request %d", id, written[id], written[ids[0]])
			}
		}
		for _, id := range ids {
			delete(written, id)
		}
	}
	if len(written) > 0 {
		t.Errorf("records nobody sent are written: %v", written)
	}
	if len(answered) == 0 || len(left) == 0 {
		t.Errorf("%d records are answered, %d clients have gone, %d requests are refused: the test checks nothing", len(answered), len(left), refused)
	}
	next := make(map[string]int64)
	for _, b := range h.batches {
		for _, record := range b.Records {
			if record.Offset != next[record.Topic] {
				t.Fatalf("record %s/%d, want number %d", record.Topic, record.Offset, next[record.Topic])
			}
			next[record.Topic]++
		}
	}
	for topic, want := range next {
		if got := savedPosition(t, disk, "http", topic, -1); got != want {
			t.Errorf("the position of %s is %d, want %d", topic, got, want)
		}
	}
	t.Logf("%d records are answered, %d clients have gone, %d requests are refused, %d batches", len(answered), len(left), refused, len(h.batches))
}

// TestIngest_bigBrokenBody sends a broken body of the greatest size to a storage
// whose transaction is far smaller: it lies in the DLQ as it came, and the next
// request passes.
func TestIngest_bigBrokenBody(t *testing.T) {
	checkGoroutines(t)
	n := newIntake(t, openBadger(t, 8), 0, "").run()
	body := bytes.Repeat([]byte("{\x00\xff\x80"), maxBody/4)
	status, answer := n.post("t", bytes.NewReader(body))
	if want := `{"records":1,"events":0,"labels":0,"skipped":0,"dlq":1}`; status != http.StatusOK || answer != want {
		t.Fatalf("answer %d %s, want %s", status, answer, want)
	}
	letters := deadLetters(t, n.handler.store)
	if len(letters) != 1 || !bytes.Equal(letters[0].Record.Value, body) {
		t.Errorf("%d records in the DLQ, want one with the body as it came", len(letters))
	}
	if status, answer := n.post("t", strings.NewReader(`{"id": 1}`)); status != http.StatusOK || !strings.Contains(answer, `"events":1`) {
		t.Errorf("the next request got %d %s", status, answer)
	}
	if next := savedPosition(t, n.handler.store, "http", "t", -1); next != 2 {
		t.Errorf("position %d, want 2", next)
	}
}
