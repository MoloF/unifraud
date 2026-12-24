package source

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/MoloF/unifraud/internal/store"
)

// The cases of this file run with those of cases_test.go. A stream of records
// goes on while the source is stopped, loses its partitions or its brokers: at
// the end every record is written once and none is missing.

// stream writes records to every partition of a topic until it is ended. One
// record of ten is broken, and one of ten is for no route.
type stream struct {
	cancel context.CancelFunc
	done   chan struct{}

	// These are read after done is closed.
	err error
	// all are the coordinates of the records, broken those of the records
	// the routes cannot map, and ids the IDs of the entities of the rest.
	all, broken, ids []string
	// ends are the offsets after the last records.
	ends [partitionsOfTopic]int64
}

// startStream starts a stream of a few thousand records a second.
func (c *cluster) startStream(topic string) *stream {
	c.t.Helper()
	// A topic that was just created may not be seen by every broker yet.
	client, err := kgo.NewClient(append([]kgo.Opt{
		kgo.SeedBrokers(c.brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.MetadataMinAge(50 * time.Millisecond), kgo.UnknownTopicRetries(-1),
	}, c.options...)...)
	if err != nil {
		c.t.Fatalf("open a producer: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &stream{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(s.done)
		defer client.Close()
		// The pause keeps the stream slower than the source.
		pace := time.NewTicker(5 * time.Millisecond)
		defer pace.Stop()
		for number := 0; s.err == nil; number += 10 {
			select {
			case <-ctx.Done():
				return
			case <-pace.C:
				if s.err = s.write(client, topic, number); s.err != nil {
					// Without it the test would only say that no
					// records come.
					c.t.Errorf("the stream ended: %v", s.err)
				}
			}
		}
	}()
	c.t.Cleanup(func() {
		cancel()
		<-s.done
	})
	return s
}

// write sends ten records to every partition.
func (s *stream) write(client *kgo.Client, topic string, first int) error {
	var records []*kgo.Record
	for number := range int32(partitionsOfTopic) {
		for i := first; i < first+10; i++ {
			body := fmt.Appendf(nil, `{"id": "p%d-%d", "off": %t}`, number, i, i%10 == 7)
			if i%10 == 3 {
				body = body[:len(body)-2]
			}
			records = append(records, &kgo.Record{Topic: topic, Partition: number, Value: body})
		}
	}
	// The results come in the order the brokers answer in, the records keep
	// their own.
	if err := client.ProduceSync(context.Background(), records...).FirstErr(); err != nil {
		return err
	}
	for i, record := range records {
		name := coordinates(topic, record.Partition, record.Offset)
		s.all = append(s.all, name)
		s.ends[record.Partition] = max(s.ends[record.Partition], record.Offset+1)
		switch i % 10 {
		case 3:
			s.broken = append(s.broken, name)
		case 7:
		default:
			s.ids = append(s.ids, fmt.Sprintf("p%d-%d", record.Partition, first+i%10))
		}
	}
	return nil
}

// end ends the stream. What it wrote can be looked at then.
func (s *stream) end(t testing.TB) {
	t.Helper()
	s.cancel()
	<-s.done
	if s.err != nil {
		t.Fatalf("produce: %v", s.err)
	}
}

const routesOfStream = `
routes:
  - name: every
    topics: ["*"]
    when: body.off == false
    event:
      type: seen
      entity: {type: user, id: =body.id}
engine: {max_batch: 50}
`

// checkStream compares everything the source left with the records of a stream:
// each is written once, the good ones gave their events, the broken ones are in
// the DLQ, and the positions are at the ends of the partitions.
func (s *setup) checkStream(topic string, written *stream) {
	s.t.Helper()
	s.handler.once(written.all)
	got := s.handler.entities()
	slices.Sort(got)
	slices.Sort(written.ids)
	if !slices.Equal(got, written.ids) {
		s.t.Errorf("%d events, want %d, one of every good record; the first difference: %s", len(got), len(written.ids), difference(got, written.ids))
	}
	var letters []string
	for _, letter := range deadLetters(s.t, s.store) {
		letters = append(letters, coordinates(letter.Record.Topic, letter.Record.Partition, letter.Record.Offset))
	}
	slices.Sort(letters)
	slices.Sort(written.broken)
	if !slices.Equal(letters, written.broken) {
		s.t.Errorf("%d records in the DLQ, want %d, every broken one; the first difference: %s", len(letters), len(written.broken), difference(letters, written.broken))
	}
	for number, end := range written.ends {
		if next := savedPosition(s.t, s.store, "main", topic, int32(number)); next != end {
			s.t.Errorf("position %d in partition %d, want %d", next, number, end)
		}
	}
}

// difference tells where two sorted lists part.
func difference(got, want []string) string {
	for i := range min(len(got), len(want)) {
		if got[i] != want[i] {
			return fmt.Sprintf("got %s, want %s", got[i], want[i])
		}
	}
	return "one list goes on after the other"
}

// stopPoints are the places in the life of a batch where a source is stopped or
// its process dies. at does it with a batch the handler has taken.
var stopPoints = []struct {
	name string
	at   func(h *handler, b *Batch, stop func())
	want error
}{
	{"stop before Apply", func(h *handler, b *Batch, stop func()) {
		stop()
		h.handle(b)
	}, nil},
	{"stop between Apply and Ack", func(h *handler, b *Batch, stop func()) {
		h.setKill(func(_ *Batch, written bool) bool {
			if written {
				stop()
			}
			return false
		})
		h.handle(b)
	}, nil},
	{"stop after Ack", func(h *handler, b *Batch, stop func()) {
		h.handle(b)
		stop()
	}, nil},
	{"death before Apply", func(h *handler, b *Batch, _ func()) {
		h.setKill(func(_ *Batch, written bool) bool { return !written })
		h.handle(b)
	}, errKilled},
	{"death between Apply and Ack", func(h *handler, b *Batch, _ func()) {
		h.setKill(func(_ *Batch, written bool) bool { return written })
		h.handle(b)
	}, errKilled},
}

// runUntil runs a new source and ends it at a stop point of the batch with the
// given number; with number zero it is stopped as soon as it is started. After
// the stop nobody takes its batches.
func (s *setup) runUntil(point, number int) {
	s.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	source := s.open()
	batches := make(chan *Batch)
	done := make(chan error, 1)
	go func() { done <- source.Run(ctx, batches) }()
	var want error
	if number == 0 {
		cancel()
	}
	for taken := 0; number > 0 && taken < number; {
		select {
		case b := <-batches:
			if len(b.Records) > 0 {
				taken++
			}
			if taken < number {
				s.handler.handle(b)
				continue
			}
			want = stopPoints[point].want
			stopPoints[point].at(s.handler, b, cancel)
			s.handler.setKill(nil)
		case err := <-done:
			s.t.Fatalf("the source ended before batch %d: %v", number, err)
		case <-time.After(waitLimit):
			s.t.Fatalf("no batch %d in %v", number, waitLimit)
		}
	}
	select {
	case err := <-done:
		if !errors.Is(err, want) {
			s.t.Errorf("%s: the source returned %v, want %v", stopPoints[point].name, err, want)
		}
	case <-time.After(waitLimit):
		s.t.Fatalf("%s: the source did not end in %v", stopPoints[point].name, waitLimit)
	}
	if got := source.Counts().OffsetResets; got != 0 {
		s.t.Errorf("%s: %d resets, want none", stopPoints[point].name, got)
	}
}

// openBadgerAt opens a storage that the test closes itself.
func openBadgerAt(t testing.TB, path string) *store.Badger {
	t.Helper()
	b, err := store.OpenBadger(store.BadgerOptions{Path: path, MemtableMB: 16, BlockCacheMB: 16, Log: newLog(&logBuffer{})})
	if err != nil {
		t.Fatalf("open badger: %v", err)
	}
	return b
}

// caseStopsUnderLoad stops the source again and again at every stop point. The
// storage is closed and opened with it, as a new process does.
func caseStopsUnderLoad(t *testing.T, c *cluster) {
	topic, copies := c.create("orders"), c.create("copies")
	path := t.TempDir()
	disk := openBadgerAt(t, path)
	defer func() { _ = disk.Close() }()
	s := newSetupOn(t, c, disk, &clock{now: time.Unix(1772529300, 0)}, "    topics: ["+topic+"]\n    dlq_topic: "+copies, routesOfStream)
	written := c.startStream(topic)
	random := rand.New(rand.NewPCG(3, 100005))
	for round := range 5 * len(stopPoints) {
		s.runUntil(round%len(stopPoints), random.IntN(5))
		if err := disk.Close(); err != nil {
			t.Fatalf("close the storage: %v", err)
		}
		disk = openBadgerAt(t, path)
		s.store = disk
		s.handler.setStore(disk)
	}
	written.end(t)
	r := s.run()
	s.handler.waitOnce(written.all)
	r.stop()
	s.checkStream(topic, written)
	// A copy is not sent twice, and only a record of the DLQ has one.
	if got := c.size(copies); got == 0 || got > int64(len(written.broken)) {
		t.Errorf("%d copies of %d broken records", got, len(written.broken))
	}
}

// caseRebalanceUnderLoad brings other members of the group and lets them go
// while the stream goes on.
func caseRebalanceUnderLoad(t *testing.T, c *cluster) {
	topic := c.create("orders")
	s := newSetup(t, c, "    topics: ["+topic+"]", routesOfStream)
	s.options = quick
	group := s.config.Sources[0].Group
	written := c.startStream(topic)
	r := s.run()
	progress := func(what string) {
		seen := s.handler.count()
		waitFor(t, what, func() bool { return s.handler.count() > seen+100 })
	}
	progress("records before the rebalance")
	for round := range 5 {
		members := []*member{c.join(group, topic)}
		if round%2 == 1 {
			members = append(members, c.join(group, topic))
		}
		for _, m := range members {
			waitFor(t, "partition of another member", func() bool { return m.partitions() > 0 })
		}
		progress("records beside another member")
		for _, m := range members {
			m.leave()
		}
	}
	written.end(t)
	s.handler.waitOnce(written.all)
	r.stop()
	s.checkStream(topic, written)
	if got := r.source.Counts().OffsetResets; got != 0 {
		t.Errorf("%d resets, want none", got)
	}
}

// line is the way to the brokers. Cut, it drops the connections that are open
// and refuses the new ones.
type line struct {
	mu          sync.Mutex
	connections []net.Conn
	isCut       bool
}

func (l *line) dial(ctx context.Context, network, address string) (net.Conn, error) {
	var dialer net.Dialer
	connection, err := dialer.DialContext(ctx, network, address)
	if err != nil {
		return nil, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.isCut {
		_ = connection.Close()
		return nil, errors.New("the line is cut")
	}
	l.connections = append(l.connections, connection)
	return connection, nil
}

func (l *line) cut() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.isCut = true
	for _, connection := range l.connections {
		_ = connection.Close()
	}
	l.connections = nil
}

func (l *line) mend() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.isCut = false
}

// caseBrokersLost cuts the line to the brokers while the stream goes on, each
// time until the client gives the source an error for it: the client gets over a
// shorter cut in silence. In every second round another member of the group
// appears meanwhile, so the source comes back to a rebalance.
func caseBrokersLost(t *testing.T, c *cluster) {
	topic := c.create("orders")
	s := newSetup(t, c, "    topics: ["+topic+"]", routesOfStream)
	way := &line{}
	s.options = append(slices.Clone(quick), kgo.Dialer(way.dial))
	written := c.startStream(topic)
	r := s.run()
	// alive ends the test as soon as the source ends: nothing would come.
	alive := func() {
		t.Helper()
		select {
		case <-r.done:
			t.Fatalf("the source ended with %v", r.err)
		default:
		}
	}
	progress := func() {
		t.Helper()
		seen := s.handler.count()
		waitFor(t, "records", func() bool { alive(); return s.handler.count() > seen+100 })
	}
	progress()
	for round := range 5 {
		// The log has a line of one kind in every logEvery.
		s.clock.add(logEvery)
		told := len(s.log.lines("reading failed"))
		way.cut()
		waitFor(t, "error of the reading", func() bool { return len(s.log.lines("reading failed")) > told })
		var other *member
		if round%2 == 1 {
			other = c.join(s.config.Sources[0].Group, topic)
		}
		way.mend()
		if other != nil {
			waitFor(t, "partition of another member", func() bool { return other.partitions() > 0 })
			other.leave()
		}
		progress()
	}
	written.end(t)
	s.handler.waitOnce(written.all)
	alive()
	r.stop()
	s.checkStream(topic, written)
	if got := r.source.Counts().OffsetResets; got != 0 {
		t.Errorf("%d resets, want none", got)
	}
}

// caseLatestSessions has a source that starts at the end of a topic while the
// stream goes on. Its sessions close one after another before anybody takes the
// batch with the places: what comes after the first choice is still read.
func caseLatestSessions(t *testing.T, c *cluster) {
	topic := c.create("orders")
	c.produce(topic, 0, 10)
	s := newSetup(t, c, "    start: latest\n    topics: ["+topic+"]", routesOfStream)
	s.options = quick
	written := c.startStream(topic)
	source := s.open()
	random := rand.New(rand.NewPCG(4, 100006))
	first := make(map[partition]int64)
	deadline := time.Now().Add(waitLimit)
	// A session is closed at any moment: some do not come to the choice.
	for sessions := 0; sessions < 8; {
		if time.Now().After(deadline) {
			t.Fatalf("%d sessions have chosen their places in %v", sessions, waitLimit)
		}
		session, err := openSession(source)
		if err != nil {
			t.Fatalf("open a session: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Duration(random.IntN(150))*time.Millisecond)
		err = session.read(ctx, make(chan *Batch))
		cancel()
		session.close()
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		for p, place := range source.chosen {
			if before, ok := first[p]; !ok {
				first[p] = place.next
			} else if before != place.next {
				t.Fatalf("the place of partition %d is %d, want %d, the one chosen first", p.number, place.next, before)
			}
		}
		if len(first) == partitionsOfTopic {
			sessions++
		}
	}
	r := run(t, source, s.handler)
	s.checkLatest(topic, written, r, first)
}

// caseLatestProcesses does the same with processes. One that dies before its
// places are written leaves nothing behind; once they are written, they hold.
func caseLatestProcesses(t *testing.T, c *cluster) {
	topic := c.create("orders")
	c.produce(topic, 0, 10)
	s := newSetup(t, c, "    start: latest\n    topics: ["+topic+"]", routesOfStream)
	s.options = quick
	written := c.startStream(topic)
	for range 5 {
		s.handler.setKill(func(_ *Batch, written bool) bool { return !written })
		if err := s.run().wait(); !errors.Is(err, errKilled) {
			t.Fatalf("the source returned %v, want %v", err, errKilled)
		}
		for number := range int32(partitionsOfTopic) {
			if next := savedPosition(t, s.store, "main", topic, number); next != -1 {
				t.Fatalf("position %d in partition %d before anything is written", next, number)
			}
		}
	}
	s.handler.setKill(func(_ *Batch, written bool) bool { return written })
	first := make(map[partition]int64)
	// The group may give the partitions out in parts.
	for deadline := time.Now().Add(waitLimit); len(first) < partitionsOfTopic; {
		if time.Now().After(deadline) {
			t.Fatalf("%d partitions have got their places in %v, want %d", len(first), waitLimit, partitionsOfTopic)
		}
		if err := s.run().wait(); !errors.Is(err, errKilled) {
			t.Fatalf("the source returned %v, want %v", err, errKilled)
		}
		for _, start := range s.handler.lastBatch().Starts {
			first[partition{start.Topic, start.Partition}] = start.Next
		}
	}
	s.handler.setKill(nil)
	s.checkLatest(topic, written, s.run(), first)
}

// checkLatest lets the source read the stream to its end: it has written every
// record from the first places on, each once, and none before them.
func (s *setup) checkLatest(topic string, written *stream, r *running, first map[partition]int64) {
	s.t.Helper()
	seen := s.handler.count()
	waitFor(s.t, "records", func() bool { return s.handler.count() > seen+100 })
	written.end(s.t)
	var want []string
	for number, end := range written.ends {
		place, ok := first[partition{topic, int32(number)}]
		if !ok || place < 10 {
			s.t.Fatalf("the first place of partition %d is %d, %t, want one after the records that were there", number, place, ok)
		}
		for offset := place; offset < end; offset++ {
			want = append(want, coordinates(topic, int32(number), offset))
		}
	}
	s.handler.waitOnce(want)
	r.stop()
	s.handler.once(want)
	if got := r.source.Counts().OffsetResets; got != 0 {
		s.t.Errorf("%d resets, want none", got)
	}
}
