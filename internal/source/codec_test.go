package source

import (
	"bytes"
	"context"
	"encoding/hex"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/store"
)

func newMemory(t testing.TB) *store.Memory {
	t.Helper()
	return store.NewMemory(store.Budget{}, time.Now)
}

func openBadger(t testing.TB, memtableMB int) *store.Badger {
	t.Helper()
	b, err := store.OpenBadger(store.BadgerOptions{Path: t.TempDir(), MemtableMB: memtableMB, BlockCacheMB: 16, Log: newLog(&logBuffer{})})
	if err != nil {
		t.Fatalf("open badger: %v", err)
	}
	t.Cleanup(func() {
		if err := b.Close(); err != nil {
			t.Errorf("close badger: %v", err)
		}
	})
	return b
}

func apply(t testing.TB, s store.Store, writes *store.Batch) {
	t.Helper()
	if err := s.Apply(context.Background(), writes); err != nil {
		t.Fatalf("apply: %v", err)
	}
}

// TestPosition_bytes holds the bytes of a position: they outlive the process,
// and the next version of the engine reads them.
func TestPosition_bytes(t *testing.T) {
	tests := []struct {
		name      string
		position  Position
		key, want string
	}{
		{"after record 1207", Position{Topic: "shop.orders", Partition: 3, Next: 1208}, "o/main/shop.orders/3", "0100000000000004b8"},
		{"zero", Position{Topic: "a", Partition: -1, Next: 0}, "o/main/a/-1", "010000000000000000"},
		{"the greatest", Position{Topic: "a", Partition: math.MaxInt32, Next: math.MaxInt64}, "o/main/a/2147483647", "017fffffffffffffff"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newMemory(t)
			writes := store.NewBatch()
			PutPosition(writes, "main", tt.position)
			apply(t, s, writes)
			value, found, err := s.Get(context.Background(), []byte(tt.key))
			if err != nil || !found {
				t.Fatalf("no value under %s: %v", tt.key, err)
			}
			if got := hex.EncodeToString(value); got != tt.want {
				t.Errorf("value %s, want %s", got, tt.want)
			}
			next, found, err := ReadPosition(context.Background(), s, "main", tt.position.Topic, tt.position.Partition)
			if err != nil || !found || next != tt.position.Next {
				t.Errorf("read %d, %v, %v, want %d", next, found, err, tt.position.Next)
			}
		})
	}
}

func TestReadPosition_absent(t *testing.T) {
	s := newMemory(t)
	writes := store.NewBatch()
	PutPosition(writes, "main", Position{Topic: "a", Partition: 1, Next: 5})
	apply(t, s, writes)
	for _, key := range []struct {
		source, topic string
		partition     int32
	}{{"main", "a", 0}, {"main", "b", 1}, {"other", "a", 1}} {
		if _, found, err := ReadPosition(context.Background(), s, key.source, key.topic, key.partition); found || err != nil {
			t.Errorf("%v: found %v, error %v, want no position", key, found, err)
		}
	}
}

func TestReadPosition_damaged(t *testing.T) {
	tests := []struct{ name, value string }{
		{"empty", ""},
		{"no version", "00000000000004b8"},
		{"cut", "01000000000000"},
		{"long", "0100000000000004b800"},
		{"version 0", "0000000000000004b8"},
		{"version 2", "0200000000000004b8"},
		{"negative", "01ffffffffffffffff"},
		{"over int64", "018000000000000000"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			value, err := hex.DecodeString(tt.value)
			if err != nil {
				t.Fatal(err)
			}
			s := newMemory(t)
			writes := store.NewBatch()
			writes.Put([]byte("o/main/a/1"), value)
			apply(t, s, writes)
			next, found, err := ReadPosition(context.Background(), s, "main", "a", 1)
			if err == nil || found {
				t.Errorf("read %d, %v, want an error", next, found)
			}
		})
	}
}

// letterOfTheRecord is the example the spec gives of a value of the DLQ.
func letterOfTheRecord() (DeadLetter, string) {
	return DeadLetter{
			Record: event.Record{
				Source: "main", Topic: "shop.orders", Partition: 3, Offset: 1207,
				Key: "1042", Headers: map[string]string{"x-event-id": "evt-7f3a"},
				Value: []byte("{\"id\":\"\xff\""), Time: time.Unix(1772529300, 0).UTC(),
			},
			Error: "unexpected end of JSON input",
			At:    time.Unix(1772529300, 250_000_000).UTC(),
		},
		`{"v":1,"source":"main","topic":"shop.orders","partition":3,"offset":1207,"key":"MTA0Mg==","headers":[["eC1ldmVudC1pZA==","ZXZ0LTdmM2E="]],"value":"eyJpZCI6Iv8i","time":[1772529300,0],"at":[1772529300,250000000],"route":"","error":"unexpected end of JSON input"}`
}

func TestDeadLetter_bytes(t *testing.T) {
	letter, want := letterOfTheRecord()
	if got := string(encodeDeadLetter(letter)); got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
	// 2^63-1 less the nanoseconds of At, in 16 digits.
	if got, want := string(deadLetterKey(letter)), "q/6766b5fe20a0857f/main/shop.orders/3/1207"; got != want {
		t.Errorf("key %s, want %s", got, want)
	}
}

func TestDeadLetter_roundTrip(t *testing.T) {
	all := make([]byte, 256)
	for i := range all {
		all[i] = byte(i)
	}
	letter, _ := letterOfTheRecord()
	tests := []struct {
		name   string
		letter DeadLetter
	}{
		{"example", letter},
		{"empty", DeadLetter{Record: event.Record{Headers: map[string]string{}, Value: []byte{}, Time: time.Unix(0, 0).UTC()}, At: time.Unix(0, 0).UTC()}},
		{"any bytes", DeadLetter{
			Record: event.Record{
				Source: "http", Topic: "a_b-c.d", Partition: -1, Offset: math.MaxInt64, Key: string(all), Value: all,
				Headers: map[string]string{"": "", string(all): string(all), "b": "2", "a": "1"},
				Time:    time.Unix(1, 999_999_999).UTC(),
			},
			Route: "r-1", Error: `quoted "text" <b>&</b> ` + "\u2028\n\x00", At: time.Unix(1772529300, 1).UTC(),
		}},
		// The producer sets the time of a record: it may be out of the range
		// of nanoseconds in int64 and of the years of RFC 3339.
		{"time of another age", DeadLetter{Record: event.Record{Headers: map[string]string{}, Value: []byte("{"), Time: time.Unix(-1<<40, 5).UTC()}, At: time.Unix(1, 0).UTC()}},
		{"distant time", DeadLetter{Record: event.Record{Headers: map[string]string{}, Value: []byte("{"), Time: time.UnixMilli(math.MaxInt64 / 2).UTC()}, At: time.Unix(1, 0).UTC()}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ReadDeadLetter(encodeDeadLetter(tt.letter))
			if err != nil {
				t.Fatalf("read: %v", err)
			}
			if !reflect.DeepEqual(got, tt.letter) {
				t.Errorf("got  %+v\nwant %+v", got, tt.letter)
			}
		})
	}
}

func TestReadDeadLetter_damaged(t *testing.T) {
	_, good := letterOfTheRecord()
	replace := func(old, with string) string {
		if !strings.Contains(good, old) {
			t.Fatalf("the example has no %s", old)
		}
		return strings.Replace(good, old, with, 1)
	}
	tests := []struct{ name, value string }{
		{"empty", ""},
		{"not JSON", "\x01\x02"},
		{"not an object", `[1]`},
		{"null", "null"},
		{"cut", good[:len(good)-1]},
		{"with a tail", good + "{}"},
		{"no version", replace(`"v":1,`, "")},
		{"version 0", replace(`"v":1`, `"v":0`)},
		{"version 2", replace(`"v":1`, `"v":2`)},
		{"version is a string", replace(`"v":1`, `"v":"1"`)},
		{"no source", replace(`"source":"main",`, "")},
		{"no value", replace(`"value":"eyJpZCI6Iv8i",`, "")},
		{"no error", replace(`,"error":"unexpected end of JSON input"`, "")},
		{"route is null", replace(`"route":""`, `"route":null`)},
		{"topic is a number", replace(`"topic":"shop.orders"`, `"topic":5`)},
		{"offset is a fraction", replace(`1207`, `1207.5`)},
		{"partition is out of range", replace(`"partition":3`, `"partition":3000000000`)},
		{"value is not base64", replace(`"eyJpZCI6Iv8i"`, `"{}"`)},
		{"value is a list of bytes", replace(`"eyJpZCI6Iv8i"`, `[123, 125]`)},
		{"key is not base64", replace(`"MTA0Mg=="`, `"MTA0Mg"`)},
		{"headers is null", replace(`[["eC1ldmVudC1pZA==","ZXZ0LTdmM2E="]]`, `null`)},
		{"headers is an object", replace(`[["eC1ldmVudC1pZA==","ZXZ0LTdmM2E="]]`, `{"a": "b"}`)},
		{"header without a value", replace(`,"ZXZ0LTdmM2E="`, ``)},
		{"header of three parts", replace(`,"ZXZ0LTdmM2E="`, `,"ZXZ0LTdmM2E=","ZXZ0LTdmM2E="`)},
		{"header value is not base64", replace(`"ZXZ0LTdmM2E="`, `"-"`)},
		{"time without nanoseconds", replace(`"time":[1772529300,0]`, `"time":[1772529300]`)},
		{"time is a string", replace(`"time":[1772529300,0]`, `"time":"2026-03-03"`)},
		{"nanoseconds out of range", replace(`250000000`, `1000000000`)},
		{"negative nanoseconds", replace(`250000000`, `-1`)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if letter, err := ReadDeadLetter([]byte(tt.value)); err == nil {
				t.Errorf("read %+v, want an error", letter)
			}
		})
	}
}

func TestDeadLetter_errorIsCut(t *testing.T) {
	tests := []struct {
		name, text, want string
	}{
		{"at the limit", strings.Repeat("a", 4096), strings.Repeat("a", 4096)},
		{"over the limit", strings.Repeat("a", 4097), strings.Repeat("a", 4096)},
		{"between characters", strings.Repeat("a", 4095) + "яя", strings.Repeat("a", 4095)},
		{"character of four bytes", strings.Repeat("a", 4093) + "\U0001F600", strings.Repeat("a", 4093)},
		{"not UTF-8", "a\xffb", "a\uFFFDb"},
		{"replaced and then cut", strings.Repeat("a", 4095) + "\xff", strings.Repeat("a", 4095)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ReadDeadLetter(encodeDeadLetter(DeadLetter{Error: tt.text}))
			if err != nil {
				t.Fatalf("read: %v", err)
			}
			if got.Error != tt.want || !utf8.ValidString(got.Error) {
				t.Errorf("got %d bytes, want %d", len(got.Error), len(tt.want))
			}
		})
	}
}

func TestPutDeadLetter_newFirst(t *testing.T) {
	s := openBadger(t, 64)
	start := time.Unix(1772529300, 0)
	writes := store.NewBatch()
	for _, i := range []int{3, 0, 4, 1, 2} {
		PutDeadLetter(writes, DeadLetter{Record: event.Record{Source: "main", Topic: "t", Offset: int64(i)}, At: start.Add(time.Duration(i))}, time.Hour)
	}
	apply(t, s, writes)
	var order []int64
	for _, letter := range deadLetters(t, s) {
		order = append(order, letter.Record.Offset)
	}
	if want := []int64{4, 3, 2, 1, 0}; !reflect.DeepEqual(order, want) {
		t.Errorf("the walk gives %v, want %v", order, want)
	}
}

func TestPutDeadLetter_ttl(t *testing.T) {
	now := &clock{now: time.Unix(1772529300, 0)}
	s := store.NewMemory(store.Budget{}, now.Now)
	writes := store.NewBatch()
	PutDeadLetter(writes, DeadLetter{Record: event.Record{Source: "main", Topic: "t"}, At: now.Now()}, 72*time.Hour)
	apply(t, s, writes)
	now.add(72*time.Hour - time.Second)
	if got := len(deadLetters(t, s)); got != 1 {
		t.Errorf("%d records before the end of the time, want 1", got)
	}
	now.add(2 * time.Second)
	if got := len(deadLetters(t, s)); got != 0 {
		t.Errorf("%d records after the end of the time, want none", got)
	}
}

// TestPutDeadLetter_anyBody checks that a body comes back byte for byte from
// the disk.
func TestPutDeadLetter_anyBody(t *testing.T) {
	s := openBadger(t, 64)
	bodies := [][]byte{{}, {0}, []byte("\xff\xfe{"), bytes.Repeat([]byte{0, 0xff}, 500_000)}
	writes := store.NewBatch()
	for i, body := range bodies {
		PutDeadLetter(writes, DeadLetter{Record: event.Record{Source: "main", Topic: "t", Offset: int64(i), Value: body}}, time.Hour)
	}
	apply(t, s, writes)
	for _, letter := range deadLetters(t, s) {
		if !bytes.Equal(letter.Record.Value, bodies[letter.Record.Offset]) {
			t.Errorf("the body of record %d came back changed", letter.Record.Offset)
		}
	}
}
