package source

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/store"
)

// DeadLetter is a record whose mapping failed, as the DLQ keeps it.
type DeadLetter struct {
	// Record is the record as it came.
	Record event.Record
	// Route is the name of the route that failed, empty when the body did
	// not decode.
	Route string
	// Error is the text of the error. It may cite the record, so it is not
	// for the log.
	Error string
	// At is when the record failed, by the clock of the server.
	At time.Time
}

const (
	deadLetterVersion = 1
	// maxErrorSize is the longest text of an error that is kept, in bytes.
	maxErrorSize = 4096
)

// deadLetterValue is the value of the storage. Every field is written, and the
// pointers let the reader tell a field that is not there from an empty one.
// What came from outside is in base64: a string of JSON would replace the bytes
// that are not UTF-8.
type deadLetterValue struct {
	Version   int         `json:"v"`
	Source    *string     `json:"source"`
	Topic     *string     `json:"topic"`
	Partition *int32      `json:"partition"`
	Offset    *int64      `json:"offset"`
	Key       *string     `json:"key"`
	Headers   [][]*string `json:"headers"`
	Value     *string     `json:"value"`
	Time      []*int64    `json:"time"`
	At        []*int64    `json:"at"`
	Route     *string     `json:"route"`
	Error     *string     `json:"error"`
}

// PutDeadLetter adds to a batch of the storage a record whose mapping failed.
// The value disappears after ttl, which is storage.dlq_ttl.
func PutDeadLetter(b *store.Batch, d DeadLetter, ttl time.Duration) {
	b.PutTTL(deadLetterKey(d), encodeDeadLetter(d), ttl)
}

// deadLetterKey counts the time back from the end, so that a walk over the
// keys goes from the new records to the old ones.
func deadLetterKey(d DeadLetter) []byte {
	back := uint64(math.MaxInt64) - uint64(d.At.UnixNano())
	return store.Key(store.PrefixDLQ, fmt.Sprintf("%016x", back), d.Record.Source, d.Record.Topic,
		strconv.Itoa(int(d.Record.Partition)), strconv.FormatInt(d.Record.Offset, 10))
}

func encodeDeadLetter(d DeadLetter) []byte {
	encode := func(data string) *string {
		text := base64.StdEncoding.EncodeToString([]byte(data))
		return &text
	}
	headers := make([][]*string, 0, len(d.Record.Headers))
	for _, name := range slices.Sorted(maps.Keys(d.Record.Headers)) {
		headers = append(headers, []*string{encode(name), encode(d.Record.Headers[name])})
	}
	body := base64.StdEncoding.EncodeToString(d.Record.Value)
	text := cutError(d.Error)
	// Marshal fails only on a value that has no form in JSON; strings and
	// integers have one.
	value, _ := json.Marshal(deadLetterValue{
		Version:   deadLetterVersion,
		Source:    &d.Record.Source,
		Topic:     &d.Record.Topic,
		Partition: &d.Record.Partition,
		Offset:    &d.Record.Offset,
		Key:       encode(d.Record.Key),
		Headers:   headers,
		Value:     &body,
		Time:      momentPair(d.Record.Time),
		At:        momentPair(d.At),
		Route:     &d.Route,
		Error:     &text,
	})
	return value
}

// momentPair writes a time as seconds and nanoseconds: the producer sets the
// time of a record, and the forms of time.Time in JSON and in nanoseconds do
// not take every one.
func momentPair(t time.Time) []*int64 {
	seconds, nanoseconds := t.Unix(), int64(t.Nanosecond())
	return []*int64{&seconds, &nanoseconds}
}

// cutError brings the text of an error to what the DLQ keeps: UTF-8 of no more
// than maxErrorSize bytes, cut between two characters.
func cutError(text string) string {
	text = strings.ToValidUTF8(text, string(utf8.RuneError))
	if len(text) <= maxErrorSize {
		return text
	}
	end := maxErrorSize
	for !utf8.RuneStart(text[end]) {
		end--
	}
	return text[:end]
}

// ReadDeadLetter reads a value of the DLQ. An error means the value is damaged
// or written by another version of the engine.
func ReadDeadLetter(value []byte) (DeadLetter, error) {
	d, err := decodeDeadLetter(value)
	if err != nil {
		return DeadLetter{}, fmt.Errorf("read a record of the DLQ: %w", err)
	}
	return d, nil
}

func decodeDeadLetter(data []byte) (DeadLetter, error) {
	// The version comes first: the fields of another one may be of other
	// types.
	var version struct {
		Version int `json:"v"`
	}
	if err := json.Unmarshal(data, &version); err != nil {
		return DeadLetter{}, err
	}
	if version.Version != deadLetterVersion {
		return DeadLetter{}, fmt.Errorf("the value has version %d, not %d", version.Version, deadLetterVersion)
	}
	var value deadLetterValue
	if err := json.Unmarshal(data, &value); err != nil {
		return DeadLetter{}, err
	}
	if value.Source == nil || value.Topic == nil || value.Partition == nil || value.Offset == nil ||
		value.Key == nil || value.Headers == nil || value.Value == nil || value.Route == nil || value.Error == nil {
		return DeadLetter{}, errors.New("a field is missing")
	}
	d := DeadLetter{
		Record: event.Record{
			Source:    *value.Source,
			Topic:     *value.Topic,
			Partition: *value.Partition,
			Offset:    *value.Offset,
			Headers:   make(map[string]string, len(value.Headers)),
		},
		Route: *value.Route,
		Error: *value.Error,
	}
	key, err := base64.StdEncoding.DecodeString(*value.Key)
	if err != nil {
		return DeadLetter{}, fmt.Errorf("key: %w", err)
	}
	d.Record.Key = string(key)
	if d.Record.Value, err = base64.StdEncoding.DecodeString(*value.Value); err != nil {
		return DeadLetter{}, fmt.Errorf("value: %w", err)
	}
	for _, header := range value.Headers {
		if len(header) != 2 || header[0] == nil || header[1] == nil {
			return DeadLetter{}, errors.New("headers: expected pairs of a name and a value")
		}
		name, err := base64.StdEncoding.DecodeString(*header[0])
		if err != nil {
			return DeadLetter{}, fmt.Errorf("headers: %w", err)
		}
		content, err := base64.StdEncoding.DecodeString(*header[1])
		if err != nil {
			return DeadLetter{}, fmt.Errorf("headers: %w", err)
		}
		d.Record.Headers[string(name)] = string(content)
	}
	if d.Record.Time, err = momentOf(value.Time); err != nil {
		return DeadLetter{}, fmt.Errorf("time: %w", err)
	}
	if d.At, err = momentOf(value.At); err != nil {
		return DeadLetter{}, fmt.Errorf("at: %w", err)
	}
	return d, nil
}

func momentOf(pair []*int64) (time.Time, error) {
	if len(pair) != 2 || pair[0] == nil || pair[1] == nil {
		return time.Time{}, errors.New("expected seconds and nanoseconds")
	}
	if *pair[1] < 0 || *pair[1] >= int64(time.Second) {
		return time.Time{}, fmt.Errorf("%d nanoseconds are out of range", *pair[1])
	}
	return time.Unix(*pair[0], *pair[1]).UTC(), nil
}
