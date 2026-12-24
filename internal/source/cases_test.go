package source

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/MoloF/unifraud/internal/store"
)

// The cases below hold for any Kafka. They run on the broker inside the
// process in every run of the tests, see TestKafka_cases, and on a real one
// with the tag kafka, see TestBroker_cases.
var cases = []struct {
	name string
	run  func(t *testing.T, c *cluster)
}{
	{"killed after Apply", caseKilledAfterApply},
	{"killed before Apply", caseKilledBeforeApply},
	{"offsets are committed", caseCommit},
	{"group offsets differ from saved ones", caseGroupOffsets},
	{"next batch after Ack", caseNextBatchAfterAck},
	{"start earliest", caseStartEarliest},
	{"start latest", caseStartLatest},
	{"start latest, restart before the first record", caseStartLatestRestart},
	{"start does not touch saved positions", caseStartWithSaved},
	{"saved position before the log", casePositionBeforeLog},
	{"saved position after the log", casePositionAfterLog},
	{"log is cut under the source", caseLogCutUnderSource},
	{"topic created again while the source is down", caseTopicCreatedAgain},
	{"topic created again under the source", caseTopicCreatedAgainUnderSource},
	{"new partitions", caseNewPartitions},
	{"rebalance", caseRebalance},
	{"rebalance while a batch is out", caseRebalanceWithBatch},
	{"stops at every point under load", caseStopsUnderLoad},
	{"rebalance under load", caseRebalanceUnderLoad},
	{"brokers are lost under load", caseBrokersLost},
	{"start latest under load, sessions close before the first batch", caseLatestSessions},
	{"start latest under load, processes die before the first batch", caseLatestProcesses},
}

func smallBatches(size int) string {
	return fmt.Sprintf("%s\nengine: {max_batch: %d}\n", routesOfTests, size)
}

// caseKilledAfterApply ends the process after a batch is written and before
// Kafka hears of it.
func caseKilledAfterApply(t *testing.T, c *cluster) {
	topic := c.create("orders")
	want := c.produce(topic, 0, 20)
	s := newSetup(t, c, "    topics: ["+topic+"]", smallBatches(7))
	written := 0
	s.handler.setKill(func(b *Batch, isWritten bool) bool {
		if isWritten && len(b.Records) > 0 {
			written++
		}
		return isWritten && written == 3
	})
	if err := s.run().wait(); !errors.Is(err, errKilled) {
		t.Fatalf("the source returned %v, want the error of the handler", err)
	}
	s.handler.setKill(nil)
	r := s.run()
	s.handler.waitOnce(want)
	r.stop()
	s.handler.once(want)
	for _, b := range s.handler.batches {
		if len(b.Records) > 7 {
			t.Errorf("a batch holds %d records, the limit is 7", len(b.Records))
		}
	}
}

// caseCommit looks at the offsets the monitoring of lag sees in Kafka.
func caseCommit(t *testing.T, c *cluster) {
	topic := c.create("orders")
	want := c.produce(topic, 0, 20)
	s := newSetup(t, c, "    topics: ["+topic+"]", smallBatches(7))
	r := s.run()
	s.handler.waitOnce(want)
	r.stop()
	for number := range int32(partitionsOfTopic) {
		if got := c.committed(s.config.Sources[0].Group, topic, number); got != 20 {
			t.Errorf("the group has offset %d in partition %d, want 20\n%s", got, number, s.log)
		}
	}
}

// caseKilledBeforeApply ends the process with a batch that is taken and not
// written.
func caseKilledBeforeApply(t *testing.T, c *cluster) {
	topic := c.create("orders")
	want := c.produce(topic, 0, 20)
	s := newSetup(t, c, "    topics: ["+topic+"]", smallBatches(7))
	taken := 0
	s.handler.setKill(func(b *Batch, isWritten bool) bool {
		if !isWritten && len(b.Records) > 0 {
			taken++
		}
		return !isWritten && taken == 3
	})
	if err := s.run().wait(); !errors.Is(err, errKilled) {
		t.Fatalf("the source returned %v, want the error of the handler", err)
	}
	if got := s.handler.count(); got > 14 {
		t.Fatalf("%d records are written before the third batch", got)
	}
	s.handler.setKill(nil)
	r := s.run()
	s.handler.waitOnce(want)
	r.stop()
	s.handler.once(want)
}

// caseGroupOffsets gives the group in Kafka other offsets than the storage has:
// a lower one, a higher one and one that is not in the log.
func caseGroupOffsets(t *testing.T, c *cluster) {
	topic := c.create("orders")
	want := c.produce(topic, 0, 10)
	s := newSetup(t, c, "    topics: ["+topic+"]", routesOfTests)
	r := s.run()
	s.handler.waitOnce(want)
	r.stop()

	group := s.config.Sources[0].Group
	var offsets kadm.Offsets
	for number, offset := range []int64{3, 14, 500} {
		offsets.AddOffset(topic, int32(number), offset, -1)
	}
	if err := c.admin.CommitAllOffsets(c.context(), group, offsets); err != nil {
		t.Fatalf("commit other offsets: %v", err)
	}
	want = append(want, c.produce(topic, 10, 10)...)
	r = s.run()
	s.handler.waitOnce(want)
	r.stop()
	s.handler.once(want)
	if got := r.source.Counts().OffsetResets; got != 0 {
		t.Errorf("%d resets, want none", got)
	}
}

// caseNextBatchAfterAck looks at what the source does while a batch is not
// answered.
func caseNextBatchAfterAck(t *testing.T, c *cluster) {
	topic := c.create("orders")
	c.produce(topic, 0, 20)
	s := newSetup(t, c, "    topics: ["+topic+"]", smallBatches(5))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	batches := make(chan *Batch)
	done := make(chan error, 1)
	go func() { done <- s.open().Run(ctx, batches) }()
	for i := range 6 {
		var b *Batch
		select {
		case b = <-batches:
		case <-time.After(waitLimit):
			t.Fatalf("no batch %d", i)
		}
		if len(b.Records) > 5 {
			t.Errorf("a batch holds %d records, the limit is 5", len(b.Records))
		}
		// Nothing can tell that a batch will not come but some time
		// without it.
		select {
		case <-batches:
			t.Fatal("the next batch came before the answer to the previous one")
		case <-time.After(50 * time.Millisecond):
		}
		s.handler.handle(b)
	}
	cancel()
	if err := <-done; err != nil {
		t.Errorf("the stopped source returned %v", err)
	}
}

func caseStartEarliest(t *testing.T, c *cluster) {
	topic := c.create("orders")
	// Some records are gone already: the earliest one is not number 0.
	all := c.produce(topic, 0, 10)
	c.deleteBefore(topic, 4)
	want := withoutBelow(all, topic, 4)
	s := newSetup(t, c, "    start: earliest\n    topics: ["+topic+"]", routesOfTests)
	r := s.run()
	s.handler.waitOnce(want)
	r.stop()
	s.handler.once(want)
	if got := r.source.Counts().OffsetResets; got != 0 {
		t.Errorf("%d resets, want none", got)
	}
}

func caseStartLatest(t *testing.T, c *cluster) {
	topic := c.create("orders")
	c.produce(topic, 0, 10)
	s := newSetup(t, c, "    start: latest\n    topics: ["+topic+"]", routesOfTests)
	r := s.run()
	s.waitPlaces(topic)
	want := c.produce(topic, 10, 10)
	s.handler.waitOnce(want)
	r.stop()
	s.handler.once(want)
}

// caseStartLatestRestart stops the source after the assignment and before the
// first record: what comes after the assignment is not lost.
func caseStartLatestRestart(t *testing.T, c *cluster) {
	topic := c.create("orders")
	c.produce(topic, 0, 10)
	s := newSetup(t, c, "    start: latest\n    topics: ["+topic+"]", routesOfTests)
	r := s.run()
	s.waitPlaces(topic)
	r.stop()
	want := c.produce(topic, 10, 10)
	r = s.run()
	s.handler.waitOnce(want)
	r.stop()
	s.handler.once(want)
}

func caseStartWithSaved(t *testing.T, c *cluster) {
	topic := c.create("orders")
	all := c.produce(topic, 0, 10)
	for _, start := range []string{"earliest", "latest"} {
		t.Run(start, func(t *testing.T) {
			s := newSetup(t, c, "    start: "+start+"\n    topics: ["+topic+"]", routesOfTests)
			s.savePositions(topic, 6)
			want := withoutBelow(all, topic, 6)
			r := s.run()
			s.handler.waitOnce(want)
			r.stop()
			s.handler.once(want)
		})
	}
}

// casePositionBeforeLog has a position of records that are deleted by the time
// they are kept.
func casePositionBeforeLog(t *testing.T, c *cluster) {
	topic := c.create("orders")
	all := c.produce(topic, 0, 10)
	c.deleteBefore(topic, 5)
	for _, start := range []string{"earliest", "latest"} {
		t.Run(start, func(t *testing.T) {
			s := newSetup(t, c, "    start: "+start+"\n    topics: ["+topic+"]", routesOfTests)
			s.savePositions(topic, 2)
			want := withoutBelow(all, topic, 5)
			r := s.run()
			s.handler.waitOnce(want)
			r.stop()
			s.handler.once(want)
			s.checkResets(r, partitionsOfTopic)
		})
	}
}

// casePositionAfterLog has a position past the end of the log.
func casePositionAfterLog(t *testing.T, c *cluster) {
	topic := c.create("orders")
	want := c.produce(topic, 0, 10)
	for _, start := range []string{"earliest", "latest"} {
		t.Run(start, func(t *testing.T) {
			s := newSetup(t, c, "    start: "+start+"\n    topics: ["+topic+"]", routesOfTests)
			s.savePositions(topic, 1000)
			r := s.run()
			s.handler.waitOnce(want)
			r.stop()
			s.handler.once(want)
			s.checkResets(r, partitionsOfTopic)
		})
	}
}

// caseLogCutUnderSource deletes records the source did not come to yet. The
// client may not go on from the first of those that are left by itself: the
// source would not count it, and the storage would not hear of it.
func caseLogCutUnderSource(t *testing.T, c *cluster) {
	topic := c.create("orders")
	// Every record is a batch of its own, and a request brings one batch, so
	// the client has no more than the next records at hand.
	var all []string
	for i := range 10 {
		all = append(all, c.produce(topic, i, 1)...)
	}
	s := newSetup(t, c, "    topics: ["+topic+"]", routesOfTests)
	s.options = append(slices.Clone(quick), kgo.FetchMaxBytes(1))
	held, release := make(chan struct{}), make(chan struct{})
	first := true
	s.handler.setKill(func(b *Batch, written bool) bool {
		if first && !written && len(b.Records) > 0 {
			first = false
			close(held)
			<-release
		}
		return false
	})
	r := s.run()
	<-held
	c.deleteBefore(topic, 8)
	close(release)
	last := withoutBelow(all, topic, 8)
	waitFor(t, "records after the cut", func() bool { return s.handler.has(last) })
	r.stop()
	s.checkResets(r, partitionsOfTopic)
}

func caseTopicCreatedAgain(t *testing.T, c *cluster) {
	for _, start := range []string{"earliest", "latest"} {
		t.Run(start, func(t *testing.T) {
			topic := c.create("orders-" + start)
			c.produce(topic, 0, 10)
			s := newSetup(t, c, "    start: "+start+"\n    topics: ["+topic+"]", routesOfTests)
			s.savePositions(topic, 10)
			r := s.run()
			waitFor(t, "a source that reads", func() bool { return c.members(s.config.Sources[0].Group) == 1 })
			r.stop()

			c.deleteTopic(topic)
			c.createTopic(topic)
			want := c.produce(topic, 0, 4)
			r = s.run()
			s.handler.waitOnce(want)
			// The places move on as in any other log.
			want = append(want, c.produce(topic, 4, 4)...)
			s.handler.waitOnce(want)
			r.stop()
			s.handler.once(want)
			s.checkResets(r, partitionsOfTopic)
		})
	}
}

// caseTopicCreatedAgainUnderSource deletes the topic while it is read. The new
// one is longer than the old one from the start, so the saved positions are in
// its log.
func caseTopicCreatedAgainUnderSource(t *testing.T, c *cluster) {
	topic := c.create("orders")
	old := c.produce(topic, 0, 5)
	s := newSetup(t, c, "    topics: ["+topic+"]", routesOfTests)
	s.options = quick
	r := s.run()
	s.handler.waitOnce(old)

	s.handler.forget()
	c.deleteTopic(topic)
	c.createTopic(topic)
	want := c.produce(topic, 0, 12)
	s.handler.waitOnce(want)
	want = append(want, c.produce(topic, 12, 3)...)
	s.handler.waitOnce(want)
	r.stop()
	s.handler.once(want)
	s.checkResets(r, partitionsOfTopic)
}

// quick shortens what a test would wait for: the client looks for new
// partitions and topics every five minutes, hears of a rebalance every three
// seconds, leaves a request for records with a broker for five and waits longer
// after every error.
var quick = []kgo.Opt{
	kgo.MetadataMinAge(50 * time.Millisecond), kgo.MetadataMaxAge(100 * time.Millisecond),
	kgo.HeartbeatInterval(100 * time.Millisecond),
	kgo.FetchMaxWait(100 * time.Millisecond),
	kgo.RetryBackoffFn(func(int) time.Duration { return 20 * time.Millisecond }),
}

// caseNewPartitions adds a partition to a topic that is read.
func caseNewPartitions(t *testing.T, c *cluster) {
	topic := c.create("orders")
	want := c.produce(topic, 0, 5)
	s := newSetup(t, c, "    topics: ["+topic+"]", routesOfTests)
	s.options = quick
	r := s.run()
	s.handler.waitOnce(want)
	if _, err := c.admin.CreatePartitions(c.context(), 1, topic); err != nil {
		t.Fatalf("create partitions: %v", err)
	}
	want = append(want, c.send(&kgo.Record{Topic: topic, Partition: partitionsOfTopic, Value: []byte(`{"id": "new"}`)})...)
	want = append(want, c.produce(topic, 5, 5)...)
	s.handler.waitOnce(want)
	r.stop()
	s.handler.once(want)
}

// caseRebalance makes other members of the group come and go while the source
// reads: its partitions are taken away and given back.
func caseRebalance(t *testing.T, c *cluster) {
	topic := c.create("orders")
	want := c.produce(topic, 0, 50)
	s := newSetup(t, c, "    topics: ["+topic+"]", smallBatches(10))
	s.options = quick
	r := s.run()
	waitFor(t, "first records", func() bool { return s.handler.count() > 0 })
	next := 50
	for round := range 3 {
		member := c.join(s.config.Sources[0].Group, topic)
		waitFor(t, "partition of another member", func() bool { return member.partitions() > 0 })
		// The other member leaves in the middle of the reading.
		seen := s.handler.count()
		want = append(want, c.produce(topic, next, 20)...)
		next += 20
		waitFor(t, "records after the rebalance", func() bool { return s.handler.count() > seen })
		member.leave()
		want = append(want, c.produce(topic, next, 20)...)
		next += 20
		waitFor(t, fmt.Sprintf("all records of round %d", round), func() bool { return s.handler.count() == len(want) })
	}
	r.stop()
	s.handler.once(want)
	if got := r.source.Counts().OffsetResets; got != 0 {
		t.Errorf("%d resets, want none", got)
	}
}

// caseRebalanceWithBatch brings another member while the handler holds a batch:
// the partitions of the batch stay with the source until it is written.
func caseRebalanceWithBatch(t *testing.T, c *cluster) {
	topic := c.create("orders")
	want := c.produce(topic, 0, 20)
	s := newSetup(t, c, "    topics: ["+topic+"]", smallBatches(10))
	s.options = quick
	group := s.config.Sources[0].Group
	held, release := make(chan struct{}), make(chan struct{})
	first := true
	s.handler.setKill(func(b *Batch, written bool) bool {
		if first && !written && len(b.Records) > 0 {
			first = false
			close(held)
			<-release
		}
		return false
	})
	r := s.run()
	<-held
	member := c.join(group, topic)
	waitFor(t, "group that hears of another member", func() bool { return c.members(group) != 1 })
	// Nothing can tell that the partitions will not go but some time
	// without it; a rebalance takes a fraction of it.
	deadline := time.Now().Add(700 * time.Millisecond)
	for time.Now().Before(deadline) {
		if got := member.partitions(); got > 0 {
			t.Errorf("%d partitions went to another member while a batch is out", got)
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	close(release)
	waitFor(t, "partition of another member", func() bool { return member.partitions() > 0 })
	member.leave()
	s.handler.waitOnce(want)
	r.stop()
	s.handler.once(want)
}

// deleteBefore deletes the records of every partition before an offset, as the
// time to keep them does.
func (c *cluster) deleteBefore(topic string, offset int64) {
	c.t.Helper()
	var offsets kadm.Offsets
	for number := range int32(partitionsOfTopic) {
		offsets.AddOffset(topic, number, offset, -1)
	}
	responses, err := c.admin.DeleteRecords(c.context(), offsets)
	if err == nil {
		err = responses.Error()
	}
	if err != nil {
		c.t.Fatalf("delete records: %v", err)
	}
}

// withoutBelow returns the coordinates that are not before an offset.
func withoutBelow(names []string, topic string, offset int64) []string {
	below := make(map[string]bool)
	for number := range int32(partitionsOfTopic) {
		for i := range offset {
			below[coordinates(topic, number, i)] = true
		}
	}
	var left []string
	for _, name := range names {
		if !below[name] {
			left = append(left, name)
		}
	}
	return left
}

// members returns how many members a group has when it is at rest.
func (c *cluster) members(group string) int {
	groups, err := c.admin.DescribeGroups(c.context(), group)
	if err != nil || groups[group].State != "Stable" {
		return -1
	}
	return len(groups[group].Members)
}

// member is another member of the group of a source: it takes partitions and
// writes nothing anywhere.
type member struct {
	client *kgo.Client
	owned  chan map[string][]int32
	cancel context.CancelFunc
	done   chan struct{}
	count  int
}

func (c *cluster) join(group, topic string) *member {
	c.t.Helper()
	m := &member{owned: make(chan map[string][]int32, 100), done: make(chan struct{})}
	client, err := kgo.NewClient(kgo.SeedBrokers(c.brokers...), kgo.ConsumerGroup(group), kgo.ConsumeTopics(topic), kgo.DisableAutoCommit(), kgo.HeartbeatInterval(100*time.Millisecond),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, assigned map[string][]int32) { m.owned <- maps.Clone(assigned) }),
	)
	if err != nil {
		c.t.Fatalf("open another member: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	m.client, m.cancel = client, cancel
	go func() {
		defer close(m.done)
		for ctx.Err() == nil {
			client.PollFetches(ctx)
		}
	}()
	return m
}

// partitions returns how many partitions the member was given so far.
func (m *member) partitions() int {
	for {
		select {
		case assigned := <-m.owned:
			for _, numbers := range assigned {
				m.count += len(numbers)
			}
		default:
			return m.count
		}
	}
}

func (m *member) leave() {
	m.cancel()
	<-m.done
	m.client.Close()
}

// savePositions puts one position for every partition of a topic into the
// storage, as a former run of the source left it.
func (s *setup) savePositions(topic string, next int64) {
	s.t.Helper()
	writes := store.NewBatch()
	for number := range int32(partitionsOfTopic) {
		PutPosition(writes, "main", Position{Topic: topic, Partition: number, Next: next})
	}
	if err := s.store.Apply(context.Background(), writes); err != nil {
		s.t.Fatalf("save positions: %v", err)
	}
}

func (s *setup) checkResets(r *running, want uint64) {
	s.t.Helper()
	if got := r.source.Counts().OffsetResets; got != want {
		s.t.Errorf("%d resets, want %d", got, want)
	}
	if len(s.log.lines("the log does not have the saved position")) == 0 {
		s.t.Errorf("the log says nothing of the reset:\n%s", s.log)
	}
}

// has tells whether all of the given records are written.
func (h *handler) has(names []string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return !slices.ContainsFunc(names, func(name string) bool { return h.written[name] == 0 })
}

// forget drops what the handler remembers of the records, for a topic that
// starts from the beginning.
func (h *handler) forget() {
	h.mu.Lock()
	defer h.mu.Unlock()
	clear(h.written)
}
