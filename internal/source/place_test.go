package source

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// The tests of this file call place as the client does, at the moments that
// are too short to be met with a source that runs.

// session makes a session that gives places but does not read: its client only
// asks the brokers, and what it commits goes nowhere.
func (s *setup) session(source *Kafka, options ...kgo.Opt) *session {
	s.t.Helper()
	client, err := kgo.NewClient(append(options, kgo.SeedBrokers(s.cluster.brokers...))...)
	if err != nil {
		s.t.Fatalf("open the client of a session: %v", err)
	}
	s.t.Cleanup(client.Close)
	return &session{
		source: source, admin: kadm.NewClient(client), stopPoll: func() {},
		next: make(map[partition]int64), starts: make(map[partition]start),
		commits: &committer{positions: make(map[partition]int64), wake: make(chan struct{}, 1)},
	}
}

// placeOf gives one partition its place and returns the offset, or -1 when it
// got none.
func (s *setup) placeOf(session *session, p partition) int64 {
	s.t.Helper()
	assigned := map[string]map[int32]kgo.Offset{p.topic: {p.number: kgo.NewOffset()}}
	placed, err := session.place(s.cluster.context(), assigned)
	if err != nil {
		s.t.Fatalf("place: %v", err)
	}
	offset, ok := placed[p.topic][p.number]
	if !ok {
		return -1
	}
	return offset.EpochOffset().Offset
}

// handOver takes the places of a session through the handler.
func (s *setup) handOver(session *session) {
	s.t.Helper()
	batches := make(chan *Batch)
	handled := make(chan struct{})
	go func() {
		defer close(handled)
		s.handler.handle(<-batches)
	}()
	if err := session.deliver(s.cluster.context(), batches, nil); err != nil {
		s.t.Fatalf("hand the places over: %v", err)
	}
	<-handled
}

// TestPlace_closedBeforeHandOver has sessions that close after they saw that
// the topic was created again and before the new place is written: the next one
// must see it too, though the old position is in the new log.
func TestPlace_closedBeforeHandOver(t *testing.T) {
	checkGoroutines(t)
	c := newFakeCluster(t)
	topic := c.create("orders")
	c.produce(topic, 0, 5)
	s := newSetup(t, c, "    topics: ["+topic+"]", routesOfTests)
	s.savePositions(topic, 5)
	source := s.open()
	p := partition{topic, 0}
	if got := s.placeOf(s.session(source), p); got != 5 {
		t.Fatalf("place %d, want the saved one, 5", got)
	}
	c.deleteTopic(topic)
	c.createTopic(topic)
	c.produce(topic, 0, 12)
	for range 2 {
		if got := s.placeOf(s.session(source), p); got != 0 {
			t.Fatalf("place %d in the new topic, want 0", got)
		}
	}
	last := s.session(source)
	if got := s.placeOf(last, p); got != 0 {
		t.Fatalf("place %d in the new topic, want 0", got)
	}
	s.handOver(last)
	// The topic is known now, and its position is one like any other.
	s.savePositions(topic, 7)
	if got := s.placeOf(s.session(source), p); got != 7 {
		t.Errorf("place %d, want the saved one, 7", got)
	}
	if got := source.Counts().OffsetResets; got != 1 {
		t.Errorf("%d resets, want 1", got)
	}
}

// TestPlace_againBeforeHandOver gives a partition its place twice before the
// first one is written: with the end of the log for a place, the records that
// came between are not lost.
func TestPlace_againBeforeHandOver(t *testing.T) {
	checkGoroutines(t)
	c := newFakeCluster(t)
	topic := c.create("orders")
	c.produce(topic, 0, 5)
	s := newSetup(t, c, "    start: latest\n    topics: ["+topic+"]", routesOfTests)
	session := s.session(s.open())
	p := partition{topic, 0}
	if got := s.placeOf(session, p); got != 5 {
		t.Fatalf("place %d, want the end of the log, 5", got)
	}
	c.produce(topic, 5, 3)
	if got := s.placeOf(session, p); got != 5 {
		t.Errorf("the second place is %d, want the first one, 5", got)
	}
	s.handOver(session)
	if got := savedPosition(t, s.store, "main", topic, 0); got != 5 {
		t.Errorf("position %d, want 5", got)
	}
}

// TestPlace_nextSession has a session that chose a place and closed before it
// handed it over. The next session must go on from that place, unless it is out
// of date.
func TestPlace_nextSession(t *testing.T) {
	tests := []struct {
		name  string
		start string
		// saved is the position in the storage at first.
		saved int64
		// first is the place the first session chose, in a log of five
		// records.
		first int64
		// between is what happens before the next session.
		between func(s *setup, topic string)
		want    int64
		resets  uint64
	}{
		{"records came after the end of the log was chosen", "latest", noPosition, 5, func(s *setup, topic string) {
			s.cluster.produce(topic, 5, 3)
		}, 5, 0},
		{"the storage got a position", "latest", noPosition, 5, func(s *setup, topic string) {
			s.cluster.produce(topic, 5, 3)
			s.savePositions(topic, 7)
		}, 7, 0},
		{"the storage got a position instead of the one given up", "earliest", 9, 0, func(s *setup, topic string) {
			s.savePositions(topic, 3)
		}, 3, 0},
		// The last three records of eight were lost, and new ones stand in
		// their places.
		{"the log grew up to the position given up", "earliest", 8, 0, func(s *setup, topic string) {
			s.cluster.produce(topic, 5, 4)
		}, 0, 1},
		{"the log grew up to the position given up, latest", "latest", 8, 0, func(s *setup, topic string) {
			s.cluster.produce(topic, 5, 4)
		}, 0, 1},
		// Everything in the new topic came after the choice, so its end is
		// not the place either.
		{"the topic was created again", "latest", noPosition, 5, func(s *setup, topic string) {
			s.cluster.deleteTopic(topic)
			s.cluster.createTopic(topic)
			s.cluster.produce(topic, 0, 8)
		}, 0, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			checkGoroutines(t)
			c := newFakeCluster(t)
			topic := c.create("orders")
			c.produce(topic, 0, 5)
			s := newSetup(t, c, "    start: "+tt.start+"\n    topics: ["+topic+"]", routesOfTests)
			if tt.saved != noPosition {
				s.savePositions(topic, tt.saved)
			}
			source := s.open()
			p := partition{topic, 0}
			if got := s.placeOf(s.session(source), p); got != tt.first {
				t.Fatalf("the first place is %d, want %d", got, tt.first)
			}
			tt.between(s, topic)
			next := s.session(source)
			if got := s.placeOf(next, p); got != tt.want {
				t.Fatalf("the next place is %d, want %d", got, tt.want)
			}
			s.handOver(next)
			if got := savedPosition(t, s.store, "main", topic, 0); got != tt.want {
				t.Errorf("position %d, want %d", got, tt.want)
			}
			if got := source.Counts().OffsetResets; got != tt.resets {
				t.Errorf("%d resets, want %d", got, tt.resets)
			}
			if got := len(source.chosen); got != 0 {
				t.Errorf("%d places are remembered after they are handed over", got)
			}
		})
	}
}

// TestPlace_savedInNewTopic has a position that was written after a session saw
// that the topic was created again and closed: it is for the new topic and
// counts more than the place the session chose.
func TestPlace_savedInNewTopic(t *testing.T) {
	checkGoroutines(t)
	c := newFakeCluster(t)
	topic := c.create("orders")
	c.produce(topic, 0, 5)
	s := newSetup(t, c, "    topics: ["+topic+"]", routesOfTests)
	s.savePositions(topic, 5)
	source := s.open()
	p := partition{topic, 0}
	s.placeOf(s.session(source), p)
	c.deleteTopic(topic)
	c.createTopic(topic)
	c.produce(topic, 0, 12)
	if got := s.placeOf(s.session(source), p); got != 0 {
		t.Fatalf("place %d in the new topic, want 0", got)
	}
	s.savePositions(topic, 3)
	if got := s.placeOf(s.session(source), p); got != 3 {
		t.Errorf("place %d, want the saved one, 3", got)
	}
}

// TestPlace_rememberedPlaces looks at the places nobody hands over: there is one
// for a partition, however many sessions choose it, and it is kept while the
// partition is with another member.
func TestPlace_rememberedPlaces(t *testing.T) {
	checkGoroutines(t)
	c := newFakeCluster(t)
	gone, left := c.create("gone"), c.create("left")
	s := newSetup(t, c, "    start: latest\n    topics: ["+gone+", "+left+"]", routesOfTests)
	source := s.open()
	for range 3 {
		session := s.session(source)
		for number := range int32(partitionsOfTopic) {
			s.placeOf(session, partition{gone, number})
		}
	}
	if got := len(source.chosen); got != partitionsOfTopic {
		t.Fatalf("%d places are remembered, want %d", got, partitionsOfTopic)
	}
	// The partitions of the first topic are not assigned any more.
	s.placeOf(s.session(source), partition{left, 0})
	if got := len(source.chosen); got != partitionsOfTopic+1 {
		t.Errorf("%d places are remembered, want %d: the partitions may come back", got, partitionsOfTopic+1)
	}
}

// TestPlace_topicUnknownForAMoment has a broker that does not know a topic for
// a moment, while its partition is not assigned: the place an earlier session
// chose in it must live through that. The old position is in the new log, so
// without the place the records before it would be skipped.
func TestPlace_topicUnknownForAMoment(t *testing.T) {
	for _, start := range []string{"earliest", "latest"} {
		t.Run(start, func(t *testing.T) {
			checkGoroutines(t)
			c := newFakeCluster(t)
			topic, other := c.create("orders"), c.create("other")
			c.produce(topic, 0, 5)
			s := newSetup(t, c, "    start: "+start+"\n    topics: ["+topic+", "+other+"]", routesOfTests)
			s.savePositions(topic, 5)
			source := s.open()
			p := partition{topic, 0}
			if got := s.placeOf(s.session(source), p); got != 5 {
				t.Fatalf("place %d, want the saved one, 5", got)
			}
			c.deleteTopic(topic)
			c.createTopic(topic)
			c.produce(topic, 0, 12)
			if got := s.placeOf(s.session(source), p); got != 0 {
				t.Fatalf("place %d in the new topic, want 0", got)
			}

			fault := c.fake.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.Metadata}, Topic: topic, Err: kerr.UnknownTopicOrPartition, Count: -1})
			s.placeOf(s.session(source), partition{other, 0})
			fault.Remove()

			if got := s.placeOf(s.session(source), p); got != 0 {
				t.Errorf("place %d, want the one that was chosen, 0", got)
			}
		})
	}
}

// TestPlace_handOverMeanwhile hands the places of a session over while a
// partition is getting its place again: the position of the partition is read by
// then, so its place must wait.
func TestPlace_handOverMeanwhile(t *testing.T) {
	checkGoroutines(t)
	c := newFakeCluster(t)
	topic := c.create("orders")
	c.produce(topic, 0, 5)
	s := newSetup(t, c, "    start: latest\n    topics: ["+topic+"]", routesOfTests)
	session := s.session(s.open())
	p := partition{topic, 0}
	if got := s.placeOf(session, p); got != 5 {
		t.Fatalf("place %d, want the end of the log, 5", got)
	}
	// These are the steps of place.
	saved, err := session.savedPositions(c.context(), map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset()}})
	if err != nil {
		t.Fatalf("read positions: %v", err)
	}
	s.handOver(session)
	c.produce(topic, 5, 3)
	if got, ok := session.choose(p, saved, session.listBounds(c.context(), []string{topic})); !ok || got != 5 {
		t.Errorf("place %d, %v, want the first one, 5", got, ok)
	}
}

// TestPlace_takenAway has a record that comes while its partition is getting a
// new place: the position may be read already, so the record is not handed
// over. It comes again from the new place.
func TestPlace_takenAway(t *testing.T) {
	checkGoroutines(t)
	c := newFakeCluster(t)
	topic := c.create("orders")
	c.produce(topic, 0, 5)
	s := newSetup(t, c, "    topics: ["+topic+"]", routesOfTests)
	s.savePositions(topic, 2)
	session := s.session(s.open())
	p := partition{topic, 0}
	fetched := kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: topic, Partitions: []kgo.FetchPartition{{
		Records: []*kgo.Record{{Topic: topic, Offset: 2}},
	}}}}}}
	if got := s.placeOf(session, p); got != 2 {
		t.Fatalf("place %d, want 2", got)
	}
	if got := len(session.newRecords(fetched)); got != 1 {
		t.Fatalf("%d records from the place, want 1", got)
	}
	if _, err := session.savedPositions(context.Background(), map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset()}}); err != nil {
		t.Fatalf("read positions: %v", err)
	}
	if got := len(session.newRecords(fetched)); got != 0 {
		t.Errorf("%d records without a place, want none", got)
	}
}

// secondQuestion tells when the client has sent two questions about the bounds of
// the logs.
type secondQuestion struct {
	sent atomic.Int32
	seen chan struct{}
}

// OnBrokerWrite is called by the client after every request it sends.
func (q *secondQuestion) OnBrokerWrite(_ kgo.BrokerMetadata, key int16, _ int, _, _ time.Duration, _ error) {
	if key == int16(kmsg.ListOffsets) && q.sent.Add(1) == 2 {
		close(q.seen)
	}
}

// TestPlace_boundsAtOnce has a broker that keeps the first question about the
// bounds of the logs until the second one is sent: asked one after another,
// they would take twice the time from a broker that does not answer.
func TestPlace_boundsAtOnce(t *testing.T) {
	checkGoroutines(t)
	c := newFakeCluster(t)
	topic := c.create("orders")
	c.produce(topic, 0, 5)
	s := newSetup(t, c, "    topics: ["+topic+"]", routesOfTests)
	second := &secondQuestion{seen: make(chan struct{})}
	session := s.session(s.open(), kgo.WithHooks(second))
	c.fake.ControlKey(int16(kmsg.ListOffsets), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.fake.SleepControl(func() {
			select {
			case <-second.seen:
			case <-t.Context().Done():
			}
		})
		return nil, nil, false
	})
	if got := s.placeOf(session, partition{topic, 0}); got != 0 {
		t.Errorf("place %d, want 0: the bounds are asked one after another\n%s", got, s.log)
	}
}
