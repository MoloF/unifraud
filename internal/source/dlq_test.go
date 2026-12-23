package source

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/route"
)

// TestDLQ_reasons sends three records through one partition; the middle one
// does not fit its route. The rows are all the reasons for the DLQ.
func TestDLQ_reasons(t *testing.T) {
	const (
		seen  = "    event: {type: seen, entity: {type: user, id: =body.id}}\n"
		attr  = "    event: {type: seen, entity: {type: user, id: =body.id}, attrs: {a: %s}}\n"
		label = "    label: {name: known, value: %s, entity: {type: user, id: =body.id}}\n"
	)
	tests := []struct {
		name  string
		route string
		// good are the fields of the first and the third record beside id.
		good, bad string
		// failed and text are the route and a part of the error in the
		// storage.
		failed, text string
	}{
		{"body is not JSON", seen, ``, "{\"id\": \"\xff\x00", "", "body: "},
		{"when fails", "    when: body.n > 1\n" + seen, `, "n": 2`, `{"id": 2, "n": "x"}`, "strict", "when: "},
		{"foreach fails", "    foreach: map(body.n, int(#))\n" + seen, `, "n": ["1"]`, `{"id": 2, "n": ["x"]}`, "strict", "foreach: "},
		{"a field fails", fmt.Sprintf(attr, "'=int(body.n)'"), `, "n": "1"`, `{"id": 2, "n": "x"}`, "strict", "event.attrs.a: "},
		{"foreach over no array", "    foreach: body.n\n" + seen, `, "n": [1]`, `{"id": 2, "n": 1}`, "strict", "foreach: expected an array"},
		{"no required value", seen, ``, `{"id": null}`, "strict", "event.entity.id: is required"},
		{"empty required value", seen, ``, `{"id": ""}`, "strict", "event.entity.id: is required"},
		{"time does not parse", "    event: {time: =body.n, type: seen, entity: {type: user, id: =body.id}}\n", `, "n": "2026-03-03T09:15:00Z"`, `{"id": 2, "n": "x"}`, "strict", "event.time: "},
		{"value of a label", fmt.Sprintf(label, "=body.n"), `, "n": 1`, `{"id": 2, "n": 5}`, "strict", "label.value: "},
		{"ID is an object", seen, ``, `{"id": {}}`, "strict", "event.entity.id: "},
		{"number is infinite", fmt.Sprintf(attr, "=1 / body.n"), `, "n": 1`, `{"id": 2, "n": 0}`, "strict", "event.attrs.a: "},
		{"value is too long", seen, ``, `{"id": "` + strings.Repeat("x", 70_000) + `"}`, "strict", "event.entity.id: "},
		{"more results than max_batch", "    foreach: body.n\n" + seen, `, "n": [1]`, `{"id": 2, "n": [1, 2, 3, 4, 5, 6]}`, "strict", "engine.max_batch"},
		{"one element of two fails", "    foreach: body.n\n    event: {type: seen, entity: {type: user, id: =item}}\n", `, "n": [1]`, `{"n": [7, null]}`, "strict", "event.entity.id: is required"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			checkGoroutines(t)
			c := newFakeCluster(t)
			topic := c.create("orders")
			moment := &clock{now: time.Date(2026, 3, 3, 9, 15, 0, 250_000_000, time.UTC)}
			// The first route takes the same records without an error:
			// it must give nothing for the middle one.
			s := newSetupOn(t, c, openBadger(t, 64), moment, "    topics: ["+topic+"]", `
engine: {max_batch: 5}
routes:
  - name: easy
    topics: ["*"]
    when: body.n != "never"
    event: {type: easy, entity: {type: user, id: '="easy"'}}
  - name: strict
    topics: ["*"]
`+tt.route)
			written := time.UnixMilli(1772529300123).UTC()
			bad := &kgo.Record{
				Topic: topic, Partition: 1, Key: []byte("\x00key\xff"), Value: []byte(tt.bad), Timestamp: written,
				Headers: []kgo.RecordHeader{{Key: "b", Value: []byte("1")}, {Key: "a", Value: []byte("\xff")}, {Key: "b", Value: []byte("2")}},
			}
			names := c.send(
				&kgo.Record{Topic: topic, Partition: 1, Value: []byte(`{"id": 1` + tt.good + `}`)},
				bad,
				&kgo.Record{Topic: topic, Partition: 1, Value: []byte(`{"id": 3` + tt.good + `}`)},
			)
			r := s.run()
			s.handler.waitOnce(names)
			r.stop()

			if got := len(s.handler.entities()); got != 4 || strings.Count(strings.Join(s.handler.entities(), ","), "easy") != 2 {
				t.Errorf("the first and the third record gave %v, want two results each", s.handler.entities())
			}
			letters := deadLetters(t, s.store)
			if len(letters) != 1 {
				t.Fatalf("%d records in the DLQ, want 1", len(letters))
			}
			got := letters[0]
			if !strings.Contains(got.Error, tt.text) || got.Route != tt.failed {
				t.Errorf("route %q, error %q, want %q and %q", got.Route, got.Error, tt.failed, tt.text)
			}
			want := DeadLetter{Route: got.Route, Error: got.Error, At: moment.Now()}
			want.Record.Source, want.Record.Topic, want.Record.Partition, want.Record.Offset = "main", topic, 1, 1
			want.Record.Key, want.Record.Value, want.Record.Time = "\x00key\xff", []byte(tt.bad), written
			want.Record.Headers = map[string]string{"a": "\xff", "b": "2"}
			got.Record.Time = got.Record.Time.UTC()
			if !reflect.DeepEqual(got, want) {
				t.Errorf("got  %+v\nwant %+v", got, want)
			}
			if next := savedPosition(t, s.store, "main", topic, 1); next != 3 {
				t.Errorf("position %d, want 3", next)
			}
			if counts := r.source.Counts(); counts != (Counts{DLQ: 1}) {
				t.Errorf("counts %+v, want one record of the DLQ", counts)
			}
		})
	}
}

// TestDLQ_longValue goes over the fields whose length the mapping limits: a
// value of the middle record is one character over its limit.
func TestDLQ_longValue(t *testing.T) {
	tests := []struct {
		field string
		limit int
		route string
	}{
		{"event.entity.type", 255, "event: {type: seen, entity: {type: =body.v, id: =body.id}}"},
		{"event.entity.id", 64_000, "event: {type: seen, entity: {type: user, id: =body.v}}"},
		{"event.links.ip", 64_000, "event: {type: seen, entity: {type: user, id: =body.id}, links: {ip: =body.v}}"},
		{"label.name", 255, "label: {name: =body.v, value: 1, entity: {type: user, id: =body.id}}"},
		{"label.entity.type", 255, "label: {name: known, value: 1, entity: {type: =body.v, id: =body.id}}"},
		{"label.entity.id", 64_000, "label: {name: known, value: 1, entity: {type: user, id: =body.v}}"},
	}
	for _, tt := range tests {
		for _, value := range []struct{ name, text string }{
			{"plain", strings.Repeat("a", tt.limit+1)},
			// A slash takes three characters of a key.
			{"escaped", strings.Repeat("/", tt.limit/3+1)},
		} {
			t.Run(tt.field+" "+value.name, func(t *testing.T) {
				checkGoroutines(t)
				c := newFakeCluster(t)
				topic := c.create("orders")
				s := newSetupOn(t, c, openBadger(t, 64), &clock{now: time.Unix(1772529300, 0)}, "    topics: ["+topic+"]",
					"routes:\n  - name: limited\n    topics: [\"*\"]\n    "+tt.route+"\n")
				exact := strings.Repeat("a", tt.limit)
				var records []*kgo.Record
				for i, v := range []string{exact, value.text, exact} {
					records = append(records, &kgo.Record{Topic: topic, Value: fmt.Appendf(nil, `{"id": "%d", "v": "%s"}`, i+1, v)})
				}
				names := c.send(records...)
				r := s.run()
				s.handler.waitOnce(names)
				r.stop()
				if got := s.handler.entities(); len(got) != 2 {
					t.Errorf("%d results, want those of the first and the third record", len(got))
				}
				letters := deadLetters(t, s.store)
				if len(letters) != 1 {
					t.Fatalf("%d records in the DLQ, want 1", len(letters))
				}
				got := letters[0]
				size := len(value.text)
				if value.name == "escaped" {
					size *= 3
				}
				for _, part := range []string{tt.field + ": ", fmt.Sprint(size), fmt.Sprint(tt.limit)} {
					if !strings.Contains(got.Error, part) {
						t.Errorf("error %q does not name %q", got.Error, part)
					}
				}
				if got.Route != "limited" || got.Record.Offset != 1 || len(got.Error) > 300 {
					t.Errorf("route %q, offset %d, error of %d bytes", got.Route, got.Record.Offset, len(got.Error))
				}
				if next := savedPosition(t, s.store, "main", topic, 0); next != 3 {
					t.Errorf("position %d, want 3", next)
				}
			})
		}
	}
}

// TestKafka_skipped counts the records no route is concerned with.
func TestKafka_skipped(t *testing.T) {
	checkGoroutines(t)
	c := newFakeCluster(t)
	topic, other := c.create("orders"), c.create("other")
	s := newSetup(t, c, "    topics: ["+topic+", "+other+"]", `
routes:
  - name: orders
    topics: [`+topic+`]
    when: body.on
    foreach: body.items
    event: {type: seen, entity: {type: user, id: =item}}
  - name: another_source
    source: http
    topics: [`+other+`]
    event: {type: seen, entity: {type: user, id: =body.id}}
`)
	names := c.send(
		&kgo.Record{Topic: topic, Value: []byte(`{"on": true, "items": [1]}`)},
		&kgo.Record{Topic: topic, Value: nil},
		&kgo.Record{Topic: topic, Value: []byte(`{"on": false, "items": [2]}`)},
		// No route takes the topic, so the body is not decoded.
		&kgo.Record{Topic: other, Value: []byte(`{"id": `)},
		// The route fired and gave nothing.
		&kgo.Record{Topic: topic, Value: []byte(`{"on": true, "items": []}`)},
		&kgo.Record{Topic: topic, Value: []byte(`{"on": true}`)},
	)
	r := s.run()
	s.handler.waitOnce(names)
	r.stop()
	if got, want := r.source.Counts(), (Counts{Skipped: 3}); got != want {
		t.Errorf("counts %+v, want %+v", got, want)
	}
	if got := s.handler.entities(); !reflect.DeepEqual(got, []string{"1"}) {
		t.Errorf("results %v, want one", got)
	}
	if got := len(deadLetters(t, s.store)); got != 0 {
		t.Errorf("%d records in the DLQ, want none", got)
	}
}

// amountRoute fails on an amount that is no number.
const amountRoute = `
routes:
  - name: amounts
    topics: ["*"]
    event: {type: seen, entity: {type: user, id: =body.id}, attrs: {amount: '=int(body.amount)'}}
`

// secret is a value of a record that must not get into the log.
const secret = "4111-1111-very-notable"

// TestDLQ_copy looks at the copy of a failed record and at what the log says of
// the record.
func TestDLQ_copy(t *testing.T) {
	checkGoroutines(t)
	c := newFakeCluster(t)
	topic, copies := c.create("orders"), c.create("copies")
	s := newSetup(t, c, "    topics: ["+topic+"]\n    dlq_topic: "+copies, amountRoute)
	body := []byte(`{"id": 1, "amount": "` + secret + `", "other": "` + "\xff" + `"}`)
	names := c.send(
		&kgo.Record{Topic: topic, Partition: 2, Value: []byte(`{"id": 0, "amount": "5"}`)},
		&kgo.Record{Topic: topic, Partition: 2, Key: []byte("k\x00"), Value: body, Headers: []kgo.RecordHeader{{Key: "z", Value: []byte("1")}, {Key: "a", Value: []byte("2")}}},
		&kgo.Record{Topic: topic, Partition: 2, Value: []byte(`{"id": 2, "amount": "6"}`)},
	)
	r := s.run()
	s.handler.waitOnce(names)
	got := c.read(copies, 1)[0]
	r.stop()

	letters := deadLetters(t, s.store)
	if len(letters) != 1 || !strings.Contains(letters[0].Error, secret) {
		t.Fatalf("records in the DLQ: %+v, want one with the value in its error", letters)
	}
	if !bytes.Equal(got.Key, []byte("k\x00")) || !bytes.Equal(got.Value, body) {
		t.Errorf("the copy has key %q and value %q", got.Key, got.Value)
	}
	want := []kgo.RecordHeader{
		{Key: "a", Value: []byte("2")},
		{Key: "z", Value: []byte("1")},
		{Key: "x-dlq-source", Value: []byte("main")},
		{Key: "x-dlq-topic", Value: []byte(topic)},
		{Key: "x-dlq-partition", Value: []byte("2")},
		{Key: "x-dlq-offset", Value: []byte("1")},
		{Key: "x-dlq-route", Value: []byte("amounts")},
		{Key: "x-dlq-error", Value: []byte(letters[0].Error)},
	}
	if !reflect.DeepEqual(got.Headers, want) {
		t.Errorf("headers of the copy %q\nwant %q", got.Headers, want)
	}
	if got := r.source.Counts(); got != (Counts{DLQ: 1}) {
		t.Errorf("counts %+v", got)
	}

	lines := s.log.lines("records went to the DLQ")
	if len(lines) != 1 || !strings.Contains(lines[0], `"first":{"route":"amounts","field":"event.attrs.amount"}`) {
		t.Errorf("lines of the log: %v", lines)
	}
	if strings.Contains(s.log.String(), secret) || strings.Contains(s.log.String(), "invalid") {
		t.Errorf("the log holds the text of the error:\n%s", s.log)
	}
}

// TestDLQ_copyAfterWrite kills the process before the batch is written: no copy
// may be sent by then.
func TestDLQ_copyAfterWrite(t *testing.T) {
	checkGoroutines(t)
	c := newFakeCluster(t)
	topic, copies := c.create("orders"), c.create("copies")
	s := newSetup(t, c, "    topics: ["+topic+"]\n    dlq_topic: "+copies, amountRoute)
	names := c.send(&kgo.Record{Topic: topic, Value: []byte(`{"id": 1, "amount": "x"}`)})
	s.handler.setKill(func(b *Batch, written bool) bool { return !written && len(b.Records) > 0 })
	if err := s.run().wait(); err == nil {
		t.Fatal("the source did not end with the error of the handler")
	}
	if got := c.size(copies); got != 0 {
		t.Errorf("%d copies of a record that is not written", got)
	}
	s.handler.setKill(nil)
	r := s.run()
	s.handler.waitOnce(names)
	r.stop()
	if got := c.size(copies); got != 1 {
		t.Errorf("%d copies, want 1", got)
	}
}

// TestDLQ_copyFails refuses every copy.
func TestDLQ_copyFails(t *testing.T) {
	checkGoroutines(t)
	c := newFakeCluster(t)
	topic, copies := c.create("orders"), c.create("copies")
	s := newSetup(t, c, "    topics: ["+topic+"]\n    dlq_topic: "+copies, amountRoute)
	s.options = quick
	c.fake.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.Produce}, Topic: copies, Count: -1})
	names := c.send(
		&kgo.Record{Topic: topic, Value: []byte(`{"id": 1, "amount": "x"}`)},
		&kgo.Record{Topic: topic, Value: []byte(`{"id": 2, "amount": "y"}`)},
		&kgo.Record{Topic: topic, Value: []byte(`{"id": 3, "amount": "7"}`)},
	)
	r := s.run()
	s.handler.waitOnce(names)
	waitFor(t, "count of failed copies", func() bool { return r.source.Counts().DLQCopyErrors == 2 })
	r.stop()
	if got := r.source.Counts(); got != (Counts{DLQ: 2, DLQCopyErrors: 2}) {
		t.Errorf("counts %+v", got)
	}
	if got := len(deadLetters(t, s.store)); got != 2 {
		t.Errorf("%d records in the DLQ, want 2", got)
	}
	if got := s.log.lines("copies of DLQ records are not sent"); len(got) != 1 || !strings.Contains(got[0], copies) {
		t.Errorf("lines of the log: %v", got)
	}
}

// TestDLQ_manyFailures checks that a stream of broken records does not fill the
// log.
func TestDLQ_manyFailures(t *testing.T) {
	checkGoroutines(t)
	c := newFakeCluster(t)
	topic := c.create("orders")
	s := newSetup(t, c, "    topics: ["+topic+"]", smallBatches(10))
	var records []*kgo.Record
	for range 1000 {
		records = append(records, &kgo.Record{Topic: topic, Value: []byte(`{"id": `)})
	}
	names := c.send(records...)
	r := s.run()
	waitFor(t, "records of the DLQ", func() bool { return r.source.Counts().DLQ == uint64(len(names)) })
	if got := s.log.lines("records went to the DLQ"); len(got) != 1 {
		t.Errorf("%d lines of the log, want 1: %v", len(got), got)
	}
	// The next line tells how many there were since the first one.
	s.clock.add(logEvery)
	c.send(&kgo.Record{Topic: topic, Value: []byte(`{"id": `)})
	waitFor(t, "second line of the log", func() bool { return len(s.log.lines("records went to the DLQ")) == 2 })
	r.stop()
	first, second := 0, 0
	lines := s.log.lines("records went to the DLQ")
	for i, count := range []*int{&first, &second} {
		if _, err := fmt.Sscanf(lines[i][strings.Index(lines[i], `"count":`):], `"count":%d`, count); err != nil {
			t.Fatalf("no count in %s: %v", lines[i], err)
		}
	}
	if first+second != 1001 {
		t.Errorf("the lines count %d and %d records, want 1001 together", first, second)
	}
}

// TestDLQ_bigRecord sends a broken record that is bigger than a transaction of
// the storage with a small memtable may be.
func TestDLQ_bigRecord(t *testing.T) {
	checkGoroutines(t)
	const size = 3 << 20
	c := newFakeCluster(t, kfake.BrokerConfigs(map[string]string{"message.max.bytes": fmt.Sprint(2 * size)}))
	c.options = append(c.options, kgo.ProducerBatchMaxBytes(2*size))
	topic := c.create("orders")
	s := newSetupOn(t, c, openBadger(t, 8), &clock{now: time.Unix(1772529300, 0)}, "    topics: ["+topic+"]", routesOfTests)
	body := bytes.Repeat([]byte("\x00\xff{"), size/3)
	names := c.send(
		&kgo.Record{Topic: topic, Value: []byte(`{"id": 1}`)},
		&kgo.Record{Topic: topic, Value: body},
		&kgo.Record{Topic: topic, Value: []byte(`{"id": 3}`)},
	)
	r := s.run()
	s.handler.waitOnce(names)
	r.stop()
	letters := deadLetters(t, s.store)
	if len(letters) != 1 || !bytes.Equal(letters[0].Record.Value, body) {
		t.Errorf("%d records in the DLQ, want one with the body as it came", len(letters))
	}
	if next := savedPosition(t, s.store, "main", topic, 0); next != 3 {
		t.Errorf("position %d, want 3", next)
	}
	if got := s.handler.entities(); !reflect.DeepEqual(got, []string{"1", "3"}) {
		t.Errorf("events of %v, want those of the first and the third record", got)
	}
}

// TestDLQ_copyTooBig has a broken record that is bigger than the topic for
// copies takes: its copy is dropped and counted, the reading and the next copies
// go on.
func TestDLQ_copyTooBig(t *testing.T) {
	checkGoroutines(t)
	const size = 3 << 20
	c := newFakeCluster(t, kfake.BrokerConfigs(map[string]string{"message.max.bytes": fmt.Sprint(2 * size)}))
	c.options = append(c.options, kgo.ProducerBatchMaxBytes(2*size))
	topic, copies := c.create("orders"), c.create("copies")
	s := newSetupOn(t, c, openBadger(t, 8), &clock{now: time.Unix(1772529300, 0)}, "    topics: ["+topic+"]\n    dlq_topic: "+copies, routesOfTests)
	names := c.send(
		&kgo.Record{Topic: topic, Value: bytes.Repeat([]byte("{"), size)},
		&kgo.Record{Topic: topic, Value: []byte("{small")},
		&kgo.Record{Topic: topic, Value: []byte(`{"id": 3}`)},
	)
	r := s.run()
	s.handler.waitOnce(names)
	if got := c.read(copies, 1)[0]; string(got.Value) != "{small" {
		t.Errorf("a copy of %d bytes, want that of the small record", len(got.Value))
	}
	r.stop()
	if got := r.source.Counts(); got != (Counts{DLQ: 2, DLQCopyErrors: 1}) {
		t.Errorf("counts %+v, want two records of the DLQ and one failed copy", got)
	}
	if got := len(deadLetters(t, s.store)); got != 2 {
		t.Errorf("%d records in the DLQ, want 2", got)
	}
}

// TestDLQ_silentTopic has a broker that takes the copies and never answers. It
// must not hold the reading, take more memory than its limit or hold the stop.
func TestDLQ_silentTopic(t *testing.T) {
	checkGoroutines(t)
	c := newFakeCluster(t)
	topic, copies := c.create("orders"), c.create("copies")
	s := newSetup(t, c, "    topics: ["+topic+"]\n    dlq_topic: "+copies, smallBatches(100))
	c.silence(copies)
	var records []*kgo.Record
	for range 3 * maxCopies {
		records = append(records, &kgo.Record{Topic: topic, Value: []byte(`{"id": `)})
	}
	names := c.send(records...)
	source := s.open()
	started := time.Now()
	r := run(t, source, s.handler)
	s.handler.waitOnce(names)
	waitFor(t, "acknowledged records", func() bool { return source.Counts().DLQ == uint64(len(names)) })
	// What finds no place is dropped at once and counted. The client tells of
	// it from a goroutine of its own, so the number is a little behind.
	waitFor(t, "dropped copies", func() bool { return source.Counts().DLQCopyErrors >= uint64(len(names)-maxCopies) })
	// This is before the first copy is given up for its time.
	if took := time.Since(started); took > copyTimeout/2 {
		t.Errorf("the records took %v: the reading waits for the copies", took)
	}
	if got := source.copies.client.BufferedProduceRecords(); got == 0 || got > maxCopies {
		t.Errorf("%d copies are kept, the limit is %d", got, maxCopies)
	}
	stopped := time.Now()
	r.stop()
	if took := time.Since(stopped); took > copyFlushTimeout+3*time.Second {
		t.Errorf("the stop took %v, the copies have %v", took, copyFlushTimeout)
	}
	if got := source.Counts().DLQCopyErrors; got != uint64(len(names)) {
		t.Errorf("%d failed copies are counted, want all %d", got, len(names))
	}
	if got := s.log.lines("copies of DLQ records are not sent"); len(got) != 1 {
		t.Errorf("%d lines of the log, want 1: %v", len(got), got)
	}
}

// TestDLQ_copyGivenUp has a broker that takes the copies and never answers: they
// are dropped and counted in their time, while the source runs, and make room
// for the next ones.
func TestDLQ_copyGivenUp(t *testing.T) {
	checkGoroutines(t)
	c := newFakeCluster(t)
	topic, copies := c.create("orders"), c.create("copies")
	s := newSetup(t, c, "    topics: ["+topic+"]\n    dlq_topic: "+copies, amountRoute)
	c.silence(copies)
	names := c.send(
		&kgo.Record{Topic: topic, Value: []byte(`{"id": 1, "amount": "x"}`)},
		&kgo.Record{Topic: topic, Value: []byte(`{"id": 2, "amount": "y"}`)},
	)
	source := s.open()
	source.copies.options = append(source.copies.options,
		kgo.RecordDeliveryTimeout(time.Second), kgo.ProduceRequestTimeout(300*time.Millisecond), kgo.RequestTimeoutOverhead(300*time.Millisecond))
	r := run(t, source, s.handler)
	s.handler.waitOnce(names)
	waitFor(t, "count of copies given up", func() bool { return source.Counts().DLQCopyErrors == 2 })
	if got := source.copies.client.BufferedProduceRecords(); got != 0 {
		t.Errorf("%d copies are kept after their time", got)
	}
	r.stop()
}

// TestDLQ_copyMemory looks at the memory of the copies that wait for a silent
// topic. Each of them is a small record that came in one batch with a big one:
// it must not keep the batch.
func TestDLQ_copyMemory(t *testing.T) {
	checkGoroutines(t)
	const (
		batches = 300
		size    = 900_000
		// The batches take 270 MB, their small records less than one.
		limit = 80 << 20
	)
	c := newFakeCluster(t)
	topic, copies := c.create("orders"), c.create("copies")
	s := newSetup(t, c, "    topics: ["+topic+"]\n    dlq_topic: "+copies, routesOfTests)
	// One request brings a few batches, not all of them.
	s.options = []kgo.Opt{kgo.FetchMaxPartitionBytes(200_000)}
	c.silence(copies)
	producer, err := kgo.NewClient(kgo.SeedBrokers(c.brokers...), kgo.DefaultProduceTopic(topic), kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.ManualFlushing())
	if err != nil {
		t.Fatalf("open a producer: %v", err)
	}
	defer producer.Close()
	ctx := c.context()
	for range batches {
		// What is written between two flushes goes in one batch. A record
		// without a body is skipped, so the big part is a key; compressed, it
		// takes little of the memory of the broker.
		producer.Produce(ctx, &kgo.Record{Key: make([]byte, size)}, nil)
		producer.Produce(ctx, &kgo.Record{Key: []byte("k"), Value: []byte(`{"id": `), Headers: []kgo.RecordHeader{{Key: "a", Value: []byte("1")}}}, nil)
		if err := producer.Flush(ctx); err != nil {
			t.Fatalf("produce: %v", err)
		}
	}
	// The handler of the tests remembers its batches.
	s.handler.setKill(func(*Batch, bool) bool {
		s.handler.batches = nil
		return false
	})
	source := s.open()
	// No copy is given up while the test looks at them.
	source.copies.options = append(source.copies.options, kgo.RecordDeliveryTimeout(2*waitLimit))
	before := heapInUse()
	r := run(t, source, s.handler)
	waitFor(t, "failed records", func() bool { return source.Counts().DLQ == batches })
	waitFor(t, "copies of all failed records", func() bool { return source.copies.client.BufferedProduceRecords() == batches })
	if grown := int64(heapInUse()) - int64(before); grown > limit {
		t.Errorf("%d copies of %d bytes take %d MB of memory", batches, source.copies.client.BufferedProduceBytes(), grown>>20)
	}
	source.copies.cancel()
	r.stop()
}

// heapInUse returns how much memory is in use after everything that can be freed
// is.
func heapInUse() uint64 {
	// What a pool holds goes with the second collection.
	runtime.GC()
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return stats.HeapAlloc
}

// TestCopier_times looks at the times the client of the copies works with. That a
// copy is given up in its time shows TestDLQ_copyGivenUp, with a shorter one;
// without these a silent topic would hold the places of the copies for good.
func TestCopier_times(t *testing.T) {
	checkGoroutines(t)
	var source base
	source.init("main", Options{Log: newLog(&logBuffer{}), Now: time.Now})
	copies, err := newCopier(&source, "copies", []kgo.Opt{kgo.SeedBrokers("127.0.0.1:1")})
	if err != nil {
		t.Fatalf("new copier: %v", err)
	}
	if err := copies.open(); err != nil {
		t.Fatalf("open: %v", err)
	}
	defer copies.close()
	if got := copies.client.OptValue(kgo.RecordDeliveryTimeout); got != copyTimeout {
		t.Errorf("a copy is given up after %v, want %v", got, copyTimeout)
	}
	// The client waits for an answer as long as both take together.
	request, _ := copies.client.OptValue(kgo.ProduceRequestTimeout).(time.Duration)
	overhead, _ := copies.client.OptValue(kgo.RequestTimeoutOverhead).(time.Duration)
	if got := request + overhead; got <= 0 || got > copyTimeout {
		t.Errorf("one request may take %v, want no more than %v", got, copyTimeout)
	}
}

// TestCopier_tooBig has a copy that is bigger than all copies together may be:
// the log must blame its size and not the number of copies on their way.
func TestCopier_tooBig(t *testing.T) {
	checkGoroutines(t)
	var source base
	log := &logBuffer{}
	source.init("main", Options{Log: newLog(log), Now: time.Now})
	copies, err := newCopier(&source, "copies", []kgo.Opt{kgo.SeedBrokers("127.0.0.1:1")})
	if err != nil {
		t.Fatalf("new copier: %v", err)
	}
	if err := copies.open(); err != nil {
		t.Fatalf("open: %v", err)
	}
	defer copies.close()
	copies.send([]event.Record{{Value: make([]byte, maxCopiesSize+1)}}, []route.Result{{Outcome: route.Failed, Err: &route.Error{Err: errors.New("x")}}})
	lines := log.lines("copies of DLQ records are not sent")
	if len(lines) != 1 || !strings.Contains(lines[0], `"error":"the copy does not fit into the limits of 1000 records and 16 MiB"`) {
		t.Errorf("lines of the log: %v", lines)
	}
	if got := source.Counts().DLQCopyErrors; got != 1 {
		t.Errorf("%d failed copies are counted, want 1", got)
	}
}

// TestCopier_limits fills both limits of the copies with no broker to send them
// to.
func TestCopier_limits(t *testing.T) {
	tests := []struct {
		name    string
		size    int
		records int64
	}{
		{"number", 10, maxCopies},
		{"bytes", 900_000, maxCopiesSize / 900_100},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			checkGoroutines(t)
			var source base
			source.init("main", Options{Log: newLog(&logBuffer{}), Now: time.Now})
			copies, err := newCopier(&source, "copies", []kgo.Opt{kgo.SeedBrokers("127.0.0.1:1")})
			if err != nil {
				t.Fatalf("new copier: %v", err)
			}
			if err := copies.open(); err != nil {
				t.Fatalf("open: %v", err)
			}
			record := event.Record{Value: make([]byte, tt.size)}
			failed := route.Result{Outcome: route.Failed, Err: &route.Error{Err: errors.New("x")}}
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			started := time.Now()
			for range 2 * maxCopies {
				copies.send([]event.Record{record}, []route.Result{failed})
			}
			if took := time.Since(started); took > copyTimeout/2 {
				t.Errorf("sending took %v: it waits for the broker", took)
			}
			runtime.ReadMemStats(&after)
			// The body of a record that finds no place is not copied.
			if taken := after.TotalAlloc - before.TotalAlloc; taken > 4*maxCopiesSize {
				t.Errorf("sending took %d MB of memory, the copies may have %d", taken>>20, maxCopiesSize>>20)
			}
			if got := copies.client.BufferedProduceRecords(); got > tt.records || got < tt.records/2 {
				t.Errorf("%d copies are kept, want about %d", got, tt.records)
			}
			if got := copies.client.BufferedProduceBytes(); got > maxCopiesSize {
				t.Errorf("copies of %d bytes are kept, the limit is %d", got, maxCopiesSize)
			}
			copies.cancel()
			copies.close()
			if got := source.Counts().DLQCopyErrors; got != 2*maxCopies {
				t.Errorf("%d failed copies are counted, want all %d", got, 2*maxCopies)
			}
		})
	}
}

// silence makes the broker take what is sent to a topic and never answer.
func (c *cluster) silence(topic string) {
	c.t.Helper()
	details, err := c.admin.ListTopics(c.context(), topic)
	if err != nil {
		c.t.Fatalf("list topics: %v", err)
	}
	id := details[topic].ID
	c.fake.ControlKey(int16(kmsg.Produce), func(request kmsg.Request) (kmsg.Response, error, bool) {
		c.fake.KeepControl()
		for _, asked := range request.(*kmsg.ProduceRequest).Topics {
			if asked.Topic == topic || kadm.TopicID(asked.TopicID) == id {
				return nil, nil, true
			}
		}
		return nil, nil, false
	})
}

// size returns how many records a topic has.
func (c *cluster) size(topic string) int64 {
	c.t.Helper()
	ends, err := c.admin.ListEndOffsets(c.context(), topic)
	if err != nil {
		c.t.Fatalf("list the ends: %v", err)
	}
	total := int64(0)
	ends.Each(func(end kadm.ListedOffset) { total += end.Offset })
	return total
}

// read waits for records of a topic and returns them.
func (c *cluster) read(topic string, count int) []*kgo.Record {
	c.t.Helper()
	client, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(c.brokers...), kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart())}, c.options...)...)
	if err != nil {
		c.t.Fatalf("open a consumer: %v", err)
	}
	defer client.Close()
	var records []*kgo.Record
	for len(records) < count {
		fetches := client.PollFetches(c.context())
		if err := fetches.Err0(); err != nil {
			c.t.Fatalf("read %s: %v", topic, err)
		}
		records = append(records, fetches.Records()...)
	}
	return records
}
