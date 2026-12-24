package output

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/store"
)

// TestRelay_failures has a receiver that fails twenty times in a row in every
// way there is. The message stays at the head of its queue, the delays double up
// to the largest one, each within its spread, and the first answer that is right
// takes the message and brings the shortest delay back.
func TestRelay_failures(t *testing.T) {
	const inRow = 20
	elsewhere := newSite(t, nil)
	for name, test := range map[string]struct {
		answer  func(w http.ResponseWriter, r *http.Request)
		timeout time.Duration
	}{
		"500": {func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusInternalServerError) }, waitLimit},
		"404": {func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNotFound) }, waitLimit},
		"302": {func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, elsewhere.URL, http.StatusFound)
		}, waitLimit},
		"broken connection": {func(w http.ResponseWriter, _ *http.Request) { broken(t, w) }, waitLimit},
		"silence":           {func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }, 20 * time.Millisecond},
	} {
		t.Run(name, func(t *testing.T) {
			var down atomic.Bool
			down.Store(true)
			receiver := newSite(t, func(_ int, w http.ResponseWriter, r *http.Request) {
				if down.Load() {
					test.answer(w, r)
				}
			})
			p := openPlace(t, newProbe(t, store.Budget{}))
			p.deliver("a", 2)
			described := webhookOf(receiver.URL)
			described.Timeout = test.timeout
			relay, err := p.box.NewRelay(described)
			if err != nil {
				t.Fatal(err)
			}
			hook, random := relay.sender.(*webhook), rand.New(rand.NewPCG(7, 7))
			relay.random = random.Float64
			var delays []time.Duration
			relay.wait = func(_ context.Context, delay time.Duration) bool {
				if delays = append(delays, delay); len(delays) >= inRow {
					// Nothing is dropped and nothing is passed over.
					if len(delays) == inRow {
						p.checkKeys(keysOf("a", 1, 2)...)
					}
					// The answers come now, however busy the machine is.
					hook.timeout = waitLimit
					down.Store(false)
				}
				return true
			}
			work := start(t, relay)
			waitFor(t, "delivery", func() bool { return p.depth("a") == 0 })
			// One more failure, but not a silence: that one would last for
			// waitLimit now.
			want := inRow
			if test.timeout == waitLimit {
				down.Store(true)
				want++
			}
			p.deliver("a", 1)
			waitFor(t, "delivery", func() bool { return p.depth("a") == 0 })
			work.stop()

			base := described.Retry.Min
			for i, delay := range delays {
				if i == inRow {
					base = described.Retry.Min
				}
				if least, most := base*8/10, base*12/10; delay < least || delay > most {
					t.Errorf("delay %d is %v, want one from %v to %v", i+1, delay, least, most)
				}
				base = min(2*base, described.Retry.Max)
			}
			if len(delays) != want {
				t.Errorf("there are %d delays, want %d: %v", len(delays), want, delays)
			}
			// The messages come in their order, whole and with their keys.
			next := 1
			for _, c := range receiver.got() {
				key := c.header.Get("Idempotency-Key")
				if key == idOf(next+1) {
					next++
				}
				if key != idOf(next) || c.body != bodyOf(next) {
					t.Fatalf("after message %d comes %s: %s", next, key, c.body)
				}
			}
			if next != 3 {
				t.Errorf("the receiver has got %d messages, want 3", next)
			}
		})
	}
	if got := elsewhere.got(); len(got) != 0 {
		t.Errorf("a redirect is followed: %v", got)
	}
}

// TestRelay_stopSilent stops the process while an output of every type says
// nothing: the attempt that is under way ends by its timeout and not later, and
// its message stays for the next start.
func TestRelay_stopSilent(t *testing.T) {
	const timeout = 300 * time.Millisecond
	for name, test := range map[string]struct {
		// prepare returns the output and a channel that tells that the attempt has
		// begun.
		prepare func(t *testing.T, p *place) (*config.Output, <-chan struct{})
		want    string
	}{
		"webhook": {func(t *testing.T, _ *place) (*config.Output, <-chan struct{}) {
			entered := make(chan struct{}, 10)
			receiver := newSite(t, func(_ int, _ http.ResponseWriter, r *http.Request) {
				entered <- struct{}{}
				<-r.Context().Done()
			})
			return webhookOf(receiver.URL), entered
		}, "no answer within the timeout"},
		"kafka": {func(t *testing.T, _ *place) (*config.Output, <-chan struct{}) {
			entered, fake := make(chan struct{}, 10), startFake(t)
			c := newCluster(t, fake.ListenAddrs())
			topic := c.create("results", 1, usualLimit)
			fake.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
				fake.KeepControl()
				entered <- struct{}{}
				return nil, nil, true
			})
			return c.kafkaOf(topic), entered
		}, "no acknowledgement within the timeout"},
		"stdout": {func(t *testing.T, p *place) (*config.Output, <-chan struct{}) {
			out := &gateWriter{limit: -1, entered: make(chan struct{}, 10), gate: make(chan struct{})}
			t.Cleanup(func() { close(out.gate) })
			p.withStdout(out)
			return stdoutOf("a"), out.entered
		}, errWrite.Error()},
		"file": {func(t *testing.T, _ *place) (*config.Output, <-chan struct{}) {
			path := filepath.Join(t.TempDir(), "pipe")
			if err := syscall.Mkfifo(path, 0o600); err != nil {
				t.Fatal(err)
			}
			// A reader that comes at the end lets the write go.
			t.Cleanup(func() {
				reader, err := os.OpenFile(path, os.O_RDWR, 0)
				if err != nil {
					t.Error(err)
					return
				}
				defer func() { _ = reader.Close() }()
				waitFor(t, "end of the write", func() bool { return writers() == 0 })
			})
			entered := make(chan struct{})
			go func() {
				for t.Context().Err() == nil && writers() == 0 {
					time.Sleep(time.Millisecond)
				}
				close(entered)
			}()
			return fileOf("a", path), entered
		}, errWrite.Error()},
	} {
		t.Run(name, func(t *testing.T) {
			checkGoroutines(t)
			p := openPlace(t, newProbe(t, store.Budget{}))
			described, entered := test.prepare(t, p)
			described.Timeout = timeout
			p.deliver("a", 2)
			relay, err := p.box.NewRelay(described)
			if err != nil {
				t.Fatal(err)
			}
			work := start(t, relay)
			receive(t, "attempt", entered)
			began := time.Now()
			work.stop()
			// The time to spare is for a machine that is busy.
			if took := time.Since(began); took > timeout+10*time.Second {
				t.Errorf("the relay has ended %v after the stop, the timeout is %v", took, timeout)
			}
			// The line tells that the attempt was not cut off by the stop.
			if got := p.log.lines("messages are not delivered"); len(got) != 1 || !strings.Contains(got[0], test.want) {
				t.Errorf("the log has %v, want one line with %q", got, test.want)
			}
			p.checkKeys(keysOf("a", 1, 2)...)
		})
	}
}

// endless is a storage with a queue that has no end and takes no memory: the
// messages are made when they are read.
type endless struct {
	store.Store
	value []byte
}

func (s *endless) Budget() store.Budget                      { return store.Budget{} }
func (s *endless) Sync(context.Context) error                { return nil }
func (s *endless) Apply(context.Context, *store.Batch) error { return nil }

func (s *endless) Scan(_ context.Context, prefix, after []byte, visit func(key, value []byte) (bool, error)) error {
	if after == nil {
		// The start: nothing is there yet.
		return nil
	}
	number := uint64(0)
	if !bytes.Equal(after, entryKey("dead", 0)) {
		var err error
		if _, number, err = decodeKey(after); err != nil {
			return err
		}
	}
	for more := true; more; {
		number++
		var err error
		if more, err = visit(entryKey("dead", number), s.value); err != nil {
			return err
		}
	}
	return nil
}

// TestOutbox_deadOutputMemory puts many messages into the queue of an output that
// takes nothing. In memory there is one time of the head for the output, however
// long the queue is, and the pack that is tried.
func TestOutbox_deadOutputMemory(t *testing.T) {
	const count, limit = 200_000, 512 << 10
	clock := newClock()
	value, err := encodeEntry(idOf(1), "u-42", clock.Now(), []byte(bodyOf(1)))
	if err != nil {
		t.Fatal(err)
	}
	s := &endless{value: value}
	p := openPlace(t, s)
	outputs := []config.Output{{Name: "dead"}}
	p.box.Follow(outputs)
	relay := p.relay("dead", &receiver{answer: func(int, []Message) (int, error) { return 0, errDown }})
	relay.wait = func(ctx context.Context, _ time.Duration) bool { return pause(ctx, time.Hour) }
	work := start(t, relay)
	put := func(count int) {
		t.Helper()
		targets, body := p.box.Targets(outputs, KindDecision, "p"), []byte(bodyOf(1))
		for done := 0; done < count; done += 1000 {
			batch := store.NewBatch()
			writes := p.box.Writes(batch)
			for range 1000 {
				if err := writes.Put(targets, idOf(1), "u-42", body); err != nil {
					t.Fatal(err)
				}
			}
			if err := s.Apply(context.Background(), batch); err != nil {
				t.Fatal(err)
			}
			writes.Applied()
			p.box.Release()
		}
	}
	held := func() int64 {
		runtime.GC()
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return int64(m.HeapAlloc)
	}
	put(1000)
	before := held()
	p.clock.add(time.Minute)
	put(count)
	grown := held() - before
	if got, want := p.box.Counts()["dead"], (Counts{Depth: count + 1000, OldestAge: time.Minute}); got != want {
		t.Errorf("the counts are %+v, want %+v", got, want)
	}
	if grown > limit {
		t.Errorf("%d messages in the queue have taken %d bytes, want less than %d: nothing is kept for a message", count, grown, limit)
	}
	work.stop()
}

// TestOutbox_filters puts messages of all three kinds from two pipelines through
// the call for a transaction, and looks at the keys: an output that a message
// does not suit has none.
func TestOutbox_filters(t *testing.T) {
	outputs := []config.Output{
		{Name: "all"},
		{Name: "of-a", Pipelines: []string{"a"}},
		{Name: "of-a-cases", Kinds: []string{KindCase}, Pipelines: []string{"a"}},
		{Name: "of-nobody", Pipelines: []string{"c"}},
		{Name: "verdicts", Kinds: []string{KindVerdict}},
	}
	p := openPlace(t, newProbe(t, store.Budget{}))
	p.box.Follow(outputs)
	batch := store.NewBatch()
	writes := p.box.Writes(batch)
	for _, pipeline := range []string{"a", "b"} {
		for _, kind := range []string{KindDecision, KindCase, KindVerdict} {
			id := kind + "-" + pipeline
			if err := writes.Put(p.box.Targets(outputs, kind, pipeline), id, "u-42", []byte("{}")); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := p.store.Apply(context.Background(), batch); err != nil {
		t.Fatal(err)
	}
	writes.Applied()
	got := make(map[string][]string)
	for _, output := range outputs {
		p.box.queue(output.Name).release()
		pack, err := p.box.queue(output.Name).read(context.Background(), 100)
		if err != nil {
			t.Fatal(err)
		}
		for i, m := range pack {
			if m.Number != uint64(i+1) {
				t.Errorf("message %s of %s has the number %d, want %d", m.ID, output.Name, m.Number, i+1)
			}
			got[output.Name] = append(got[output.Name], m.ID)
		}
	}
	want := map[string][]string{
		"all":        {"decision-a", "case-a", "verdict-a", "decision-b", "case-b", "verdict-b"},
		"of-a":       {"decision-a", "case-a", "verdict-a"},
		"of-a-cases": {"case-a"},
		"verdicts":   {"verdict-a", "verdict-b"},
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("the queues have\n%v\nwant\n%v", got, want)
	}
	if entries := p.entries(); len(entries) != 12 {
		t.Errorf("there are %d keys in all queues, want 12", len(entries))
	}
}
