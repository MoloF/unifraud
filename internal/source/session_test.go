package source

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/MoloF/unifraud/internal/store"
)

// newBareSession makes a session without a client, for what does not ask the
// brokers.
func newBareSession(latest bool) (*session, *logBuffer) {
	log := &logBuffer{}
	k := &Kafka{latest: latest, topicIDs: make(map[partition]kadm.TopicID), chosen: make(map[partition]start)}
	k.init("main", Options{Log: newLog(log), Now: time.Now})
	return &session{source: k, next: make(map[partition]int64), starts: make(map[partition]start), stopPoll: func() {}}, log
}

func fetchesOf(partitions ...kgo.FetchPartition) kgo.Fetches {
	return kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: "t", Partitions: partitions}}}}
}

// TestSession_newRecords checks that a record that is written already does not
// reach the handler even when the client gives it.
func TestSession_newRecords(t *testing.T) {
	s, _ := newBareSession(false)
	s.next[partition{"t", 0}] = 5
	s.next[partition{"t", 1}] = 0
	at := time.Unix(1772529300, 0)
	records := func(number int32, offsets ...int64) kgo.FetchPartition {
		fetched := kgo.FetchPartition{Partition: number}
		for _, offset := range offsets {
			fetched.Records = append(fetched.Records, &kgo.Record{
				Topic: "t", Partition: number, Offset: offset, Timestamp: at, Key: []byte("k"), Value: []byte("v"),
				Headers: []kgo.RecordHeader{{Key: "a", Value: []byte("1")}, {Key: "A", Value: []byte("2")}, {Key: "a", Value: []byte("3")}},
			})
		}
		return fetched
	}
	// Partition 2 has no place: the group took it away or gives it anew.
	got := s.newRecords(fetchesOf(records(0, 3, 4, 5, 7), records(1, 0, 1), records(2, 9)))
	var names []string
	for _, record := range got {
		names = append(names, coordinates(record.Topic, record.Partition, record.Offset))
	}
	if want := []string{"t/0/5", "t/0/7", "t/1/0", "t/1/1"}; !reflect.DeepEqual(names, want) {
		t.Errorf("got %v, want %v", names, want)
	}
	first := got[0]
	if first.Source != "main" || first.Key != "k" || string(first.Value) != "v" || !first.Time.Equal(at) {
		t.Errorf("record %+v", first)
	}
	// The last of two headers with one name holds.
	if want := map[string]string{"a": "3", "A": "2"}; !reflect.DeepEqual(first.Headers, want) {
		t.Errorf("headers %v, want %v", first.Headers, want)
	}
}

// TestSession_recordBeforePosition has a client that went back in the log: the
// records are dropped, and the log says so, but not of every one.
func TestSession_recordBeforePosition(t *testing.T) {
	s, log := newBareSession(false)
	now := &clock{now: time.Unix(1772529300, 0)}
	s.source.log.now = now.Now
	s.next[partition{"t", 1}] = 500
	read := func(first int64) {
		t.Helper()
		fetched := kgo.FetchPartition{Partition: 1}
		for offset := first; offset < first+100; offset++ {
			fetched.Records = append(fetched.Records, &kgo.Record{Topic: "t", Partition: 1, Offset: offset, Value: []byte("body")})
		}
		if got := s.newRecords(fetchesOf(fetched)); len(got) != 0 {
			t.Errorf("%d records before the position are handed over", len(got))
		}
	}
	const message = "records before the position are dropped"
	read(100)
	lines := log.lines(message)
	if len(lines) != 1 {
		t.Fatalf("%d lines of the log, want 1: %v", len(lines), lines)
	}
	for _, part := range []string{`"level":"WARN"`, `"source":"main"`, `"topic":"t"`, `"partition":1`, `"position":500`, `"offset":100`} {
		if !strings.Contains(lines[0], part) {
			t.Errorf("the line %s has no %s", lines[0], part)
		}
	}
	// The next line comes in its time and counts what was dropped before it.
	now.add(logEvery)
	read(200)
	if lines = log.lines(message); len(lines) != 2 || !strings.Contains(lines[1], `"count":100,`) || !strings.Contains(lines[1], `"offset":200`) {
		t.Errorf("lines of the log: %v", lines)
	}
	// A partition without a place is taken away or placed anew: that is no
	// loss.
	now.add(logEvery)
	delete(s.next, partition{"t", 1})
	read(300)
	if lines = log.lines(message); len(lines) != 2 {
		t.Errorf("lines of the log: %v", lines)
	}
}

// TestSession_pollNews has a place that was given before the first poll: the
// poll must not wait for records, for the position is to be handed over.
func TestSession_pollNews(t *testing.T) {
	checkGoroutines(t)
	s, _ := newBareSession(false)
	client, err := kgo.NewClient(kgo.SeedBrokers("127.0.0.1:1"), kgo.ConsumeTopics("t"))
	if err != nil {
		t.Fatalf("open a client: %v", err)
	}
	defer client.Close()
	s.client, s.news = client, true
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	defer cancel()
	s.poll(ctx)
	if ctx.Err() != nil {
		t.Errorf("the poll waited for records")
	}
}

func TestSession_checkErrors(t *testing.T) {
	tests := []struct {
		name         string
		err          error
		lost, failed bool
		start        start
		quiet        bool
	}{
		{name: "end of waiting", err: context.DeadlineExceeded, quiet: true},
		{name: "stop", err: fmt.Errorf("x: %w", context.Canceled), quiet: true},
		{name: "position is not in the log", err: kerr.OffsetOutOfRange, lost: true},
		{name: "topic is created again", err: kerr.UnknownTopicID, lost: true},
		{name: "end of the log is lost", err: &kgo.ErrDataLoss{Topic: "t", Partition: 3, ConsumedTo: 10, ResetTo: 7}, lost: true, start: start{next: 7, reset: true}},
		{name: "leader is not there", err: kerr.LeaderNotAvailable, failed: true},
		{name: "any other", err: errors.New("x"), failed: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, log := newBareSession(false)
			lost, failed := s.checkErrors(fetchesOf(kgo.FetchPartition{Partition: 3, Err: tt.err}))
			if lost != tt.lost || failed != tt.failed {
				t.Errorf("lost %v, failed %v, want %v, %v", lost, failed, tt.lost, tt.failed)
			}
			if got := s.starts[partition{"t", 3}]; got != tt.start {
				t.Errorf("new place %+v, want %+v", got, tt.start)
			}
			if got := len(log.lines("reading failed")); (got == 0) != tt.quiet {
				t.Errorf("%d lines of the log", got)
			}
		})
	}
}

func TestSession_choose(t *testing.T) {
	p := partition{"t", 0}
	one, two := kadm.TopicID{1}, kadm.TopicID{2}
	log := logBounds{topicID: one, known: true, start: 4, end: 9}
	const none = noPosition
	tests := []struct {
		name   string
		latest bool
		saved  int64
		bounds logBounds
		// before is the ID the topic had when it was read last.
		before kadm.TopicID
		want   int64
		ok     bool
		// start is what has to be handed over beside the place.
		start *start
	}{
		{name: "saved in the log", saved: 6, bounds: log, want: 6, ok: true},
		{name: "saved at the start", saved: 4, bounds: log, want: 4, ok: true},
		{name: "saved at the end", saved: 9, bounds: log, latest: true, want: 9, ok: true},
		{name: "saved before the log", saved: 3, bounds: log, latest: true, want: 4, ok: true, start: &start{4, true, 3}},
		{name: "saved after the log", saved: 10, bounds: log, latest: true, want: 4, ok: true, start: &start{4, true, 10}},
		{name: "topic is the same", saved: 6, bounds: log, before: one, want: 6, ok: true},
		{name: "topic is created again", saved: 6, bounds: log, before: two, want: 4, ok: true, start: &start{4, true, 6}},
		{name: "new, earliest", saved: none, bounds: log, want: 4, ok: true, start: &start{4, false, none}},
		{name: "new, latest", saved: none, bounds: log, latest: true, want: 9, ok: true, start: &start{9, false, none}},
		{name: "new, no bounds", saved: none},
		{name: "saved, no bounds", saved: 6, want: 6, ok: true},
		{name: "saved, no bounds but another topic", saved: 6, bounds: logBounds{topicID: one}, before: two, want: 6},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, _ := newBareSession(tt.latest)
			s.source.topicIDs[p] = tt.before
			saved := make(map[partition]int64)
			if tt.saved != none {
				saved[p] = tt.saved
			}
			got, ok := s.choose(p, saved, map[partition]logBounds{p: tt.bounds})
			if ok != tt.ok || ok && got != tt.want {
				t.Errorf("place %d, %v, want %d, %v", got, ok, tt.want, tt.ok)
			}
			chosen, has := s.starts[p]
			if has != (tt.start != nil) || has && chosen != *tt.start {
				t.Errorf("start %+v, %v, want %+v", chosen, has, tt.start)
			}
			if remembered, ok := s.source.chosen[p]; ok != has || remembered != chosen {
				t.Errorf("place %+v, %v is remembered, want %+v", remembered, ok, chosen)
			}
		})
	}
}

// TestSession_chooseNoBounds has a place that an earlier session chose, and
// brokers that do not tell the bounds of the log now: the place is enough to
// read, unless it is in another topic.
func TestSession_chooseNoBounds(t *testing.T) {
	p := partition{"t", 0}
	one, two := kadm.TopicID{1}, kadm.TopicID{2}
	chosen := start{5, false, noPosition}
	for _, tt := range []struct {
		name  string
		topic kadm.TopicID
		ok    bool
	}{{"the same topic", one, true}, {"no topic", kadm.TopicID{}, true}, {"another topic", two, false}} {
		t.Run(tt.name, func(t *testing.T) {
			s, _ := newBareSession(true)
			s.source.chosen[p], s.source.topicIDs[p] = chosen, one
			got, ok := s.choose(p, nil, map[partition]logBounds{p: {topicID: tt.topic}})
			if ok != tt.ok || ok && got != 5 {
				t.Errorf("place %d, %v, want 5, %v", got, ok, tt.ok)
			}
			if place, has := s.starts[p]; has != tt.ok || has && place != chosen {
				t.Errorf("start %+v, %v, want %+v", place, has, chosen)
			}
			if s.source.chosen[p] != chosen {
				t.Error("the place is forgotten before it is handed over")
			}
		})
	}
}

// TestKafka_noBounds has a broker that does not tell the bounds of the logs at
// first: a partition with a position is read without them, a new one waits.
func TestKafka_noBounds(t *testing.T) {
	checkGoroutines(t)
	c := newFakeCluster(t)
	topic := c.create("orders")
	names := c.produce(topic, 0, 5)
	fault := c.fake.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.ListOffsets}, Topic: topic, Err: kerr.UnknownServerError, Count: -1})
	s := newSetup(t, c, "    topics: ["+topic+"]", routesOfTests)
	s.options = quick
	writes := store.NewBatch()
	PutPosition(writes, "main", Position{Topic: topic, Partition: 0, Next: 2})
	PutPosition(writes, "main", Position{Topic: topic, Partition: 1, Next: 4})
	apply(t, s.store, writes)
	source := s.open()
	source.placeRetry = 100 * time.Millisecond

	r := run(t, source, s.handler)
	want := []string{coordinates(topic, 0, 2), coordinates(topic, 0, 3), coordinates(topic, 0, 4), coordinates(topic, 1, 4)}
	s.handler.waitOnce(want)
	// The source asks again and again, and the new partition has no place
	// until there is an answer.
	asked := fault.Hits()
	waitFor(t, "next question about the bounds", func() bool { return fault.Hits() > asked })
	s.handler.once(want)
	fault.Remove()
	for _, name := range names {
		if strings.HasPrefix(name, topic+"/2/") {
			want = append(want, name)
		}
	}
	s.handler.waitOnce(want)
	r.stop()
	s.handler.once(want)
}
