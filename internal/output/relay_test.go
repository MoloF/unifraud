package output

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/store"
)

// poke gives the relay of a queue a signal and waits until the relay has gone
// through its work after it.
func poke(t testing.TB, q *queue) {
	t.Helper()
	// The relay takes a signal only when it has nothing to do: with the second
	// one taken the first is worked off.
	for range 3 {
		select {
		case q.wake <- struct{}{}:
		case <-time.After(waitLimit):
			t.Fatal("the relay does not take a signal")
		}
	}
}

// TestRelay_border puts messages into the storage and does not release them: a
// loss of power could take back what they tell about.
func TestRelay_border(t *testing.T) {
	p := openPlace(t, newProbe(t, store.Budget{}))
	to := &receiver{}
	work := start(t, p.relay("a", to))
	p.put("a", 3)
	poke(t, p.box.queue("a"))
	if got := to.attempts(); len(got) != 0 {
		t.Fatalf("before the release there are attempts with %v messages", got)
	}
	p.box.Release()
	p.put("a", 2)
	waitFor(t, "delivery", func() bool { return p.depth("a") == 2 })
	poke(t, p.box.queue("a"))
	checkOrder(t, to.received(), 3)
	p.checkKeys(keysOf("a", 4, 5)...)
	p.box.Release()
	waitFor(t, "delivery", func() bool { return p.depth("a") == 0 })
	work.stop()
	checkOrder(t, to.received(), 5)
	p.checkKeys()
}

// TestRelay_borderInPack has messages on both sides of the border in the queue
// when the relay reads it, as after a failure of the output: a pack ends at the
// border, however many messages would still fit into it.
func TestRelay_borderInPack(t *testing.T) {
	p := openPlace(t, newProbe(t, store.Budget{}))
	p.deliver("a", 3)
	p.put("a", 4)
	to := &receiver{}
	work := start(t, p.relay("a", to))
	waitFor(t, "delivery", func() bool { return p.depth("a") == 4 })
	poke(t, p.box.queue("a"))
	if got := to.attempts(); len(got) != 1 || got[0] != 3 {
		t.Errorf("the attempts have %v messages, want one with the 3 before the border", got)
	}
	p.checkKeys(keysOf("a", 4, 5, 6, 7)...)
	p.box.Release()
	waitFor(t, "delivery", func() bool { return p.depth("a") == 0 })
	work.stop()
	checkOrder(t, to.received(), 7)
}

// TestRelay_redelivery breaks the storage between the receiver, who has got the
// messages, and their deletion. After the start they go out once more, and the
// receiver knows them by the ID.
func TestRelay_redelivery(t *testing.T) {
	disk := errors.New("the disk is gone")
	s := newProbe(t, store.Budget{})
	p := openPlace(t, s)
	p.deliver("a", 3)
	s.set(func(s *probe) { s.onApply = func(*store.Batch) error { return disk } })
	first := &receiver{}
	if err := start(t, p.relay("a", first)).wait(); !errors.Is(err, disk) {
		t.Fatalf("the relay returned %v, want the error of the storage", err)
	}
	checkOrder(t, first.received(), 3)

	s.set(func(s *probe) { s.onApply = nil })
	p.reopen()
	second := &receiver{}
	work := start(t, p.relay("a", second))
	waitFor(t, "delivery", func() bool { return p.depth("a") == 0 })
	work.stop()
	same := func(a, b Message) bool {
		return a.ID == b.ID && string(a.Body) == string(b.Body) && a.Entity == b.Entity
	}
	if !slices.EqualFunc(first.received(), second.received(), same) {
		t.Errorf("the second time the receiver has got\n%v\nand the first time\n%v", second.received(), first.received())
	}
	p.checkKeys()
}

// TestRelay_order has a receiver that takes a part of a pack, nothing or all of
// it as the seed says, and a process that starts again in the middle.
func TestRelay_order(t *testing.T) {
	const count = 200
	for seed := range uint64(20) {
		// The receiver works in the goroutine of the relay and has numbers of
		// its own.
		random, ofReceiver := rand.New(rand.NewPCG(seed, 1)), rand.New(rand.NewPCG(seed, 2))
		p := openPlace(t, newProbe(t, store.Budget{Ops: 1 + random.Int64N(5)}))
		p.deliver("a", 1+random.IntN(count/2))
		acknowledged := 0
		to := &receiver{answer: func(_ int, pack []Message) (int, error) {
			// Whatever stands from the first message without an acknowledgement
			// on is in the storage.
			first := pack[0].Number
			if int(first) != acknowledged+1 {
				t.Errorf("seed %d: the attempt begins with message %d after %d are acknowledged", seed, first, acknowledged)
			}
			p.checkFrom(first)
			delivered := ofReceiver.IntN(len(pack) + 1)
			acknowledged += delivered
			if delivered == len(pack) {
				return delivered, nil
			}
			if delivered > 0 && ofReceiver.IntN(2) == 0 {
				return delivered, nil
			}
			return delivered, errDown
		}}
		for p.sent < count {
			relay := p.relay("a", to)
			relay.batch = 1 + random.IntN(20)
			work := start(t, relay)
			for range 5 {
				p.deliver("a", random.IntN(count-p.sent+1))
			}
			work.stop()
			// The numbers of a new process go on from the last one there. When
			// nothing is there, they begin again.
			p.reopen()
			if p.depth("a") == 0 {
				acknowledged = 0
			}
			if random.IntN(3) == 0 {
				p.deliver("a", random.IntN(count-p.sent+1))
			}
		}
		work := start(t, p.relay("a", to))
		waitFor(t, "delivery", func() bool { return p.depth("a") == 0 })
		work.stop()
		checkOrder(t, to.received(), count)
		p.checkKeys()
	}
}

// checkFrom checks that a queue has every message from a number on.
func (p *place) checkFrom(first uint64) {
	p.t.Helper()
	next := first
	err := p.store.Scan(context.Background(), store.KeyPrefix(store.PrefixOutbox), nil, func(key, _ []byte) (bool, error) {
		_, number, err := decodeKey(key)
		if err == nil && number != next {
			err = fmt.Errorf("the queue has message %d where %d must be", number, next)
		}
		next++
		return err == nil, err
	})
	if err != nil {
		p.t.Error(err)
	}
	if next == first {
		p.t.Errorf("message %d is not in the queue", first)
	}
}

// waits collects the delays of a relay instead of sleeping.
type waits struct {
	mu     sync.Mutex
	delays []time.Duration
}

func (w *waits) wait(ctx context.Context, delay time.Duration) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.delays = append(w.delays, delay)
	return ctx.Err() == nil
}

// TestRelay_backoff counts the delays after failures in a row.
func TestRelay_backoff(t *testing.T) {
	inRow := []time.Duration{
		1 * time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 32 * time.Second,
		64 * time.Second, 128 * time.Second, 256 * time.Second, 5 * time.Minute, 5 * time.Minute, 5 * time.Minute,
	}
	for len(inRow) < 20 {
		inRow = append(inRow, 5*time.Minute)
	}
	p := openPlace(t, newProbe(t, store.Budget{}))
	p.deliver("a", 5)
	to := &receiver{answer: func(attempt int, pack []Message) (int, error) {
		switch {
		case attempt <= 20:
			return 0, errDown
		case attempt == 21:
			// One message is delivered, and the output has failed after it.
			return 1, errDown
		case attempt <= 24:
			return 0, errDown
		case attempt == 25:
			return len(pack), nil
		case attempt == 26:
			return 0, errDown
		}
		return len(pack), nil
	}}
	relay, waited := p.relay("a", to), &waits{}
	relay.wait = waited.wait
	work := start(t, relay)
	waitFor(t, "delivery", func() bool { return p.depth("a") == 0 })
	p.deliver("a", 1)
	waitFor(t, "delivery", func() bool { return p.depth("a") == 0 })
	work.stop()
	checkOrder(t, to.received(), 6)
	want := slices.Concat(inRow, inRow[:1], inRow[1:4], inRow[:1])
	// The failure of attempt 21 comes after a delivery, so it is the first in a
	// row again, and the ones after it go on from it.
	if !slices.Equal(waited.delays, want) {
		t.Errorf("the delays are\n%v\nwant\n%v", waited.delays, want)
	}
}

// TestRelay_jitter looks at the numbers that spread the delays: the relay takes
// a new one for every delay.
func TestRelay_jitter(t *testing.T) {
	p := openPlace(t, newProbe(t, store.Budget{}))
	p.deliver("a", 1)
	numbers := []float64{0, 0.25, 0.75, 0.5}
	want := []time.Duration{800 * time.Millisecond, 1800 * time.Millisecond, 4400 * time.Millisecond, 8 * time.Second}
	to := &receiver{answer: func(attempt int, pack []Message) (int, error) {
		if attempt <= len(want) {
			return 0, errDown
		}
		return len(pack), nil
	}}
	relay, waited, asked := p.relay("a", to), &waits{}, 0
	relay.wait = waited.wait
	relay.random = func() float64 {
		asked++
		return numbers[(asked-1)%len(numbers)]
	}
	work := start(t, relay)
	waitFor(t, "delivery", func() bool { return p.depth("a") == 0 })
	work.stop()
	same := func(a, b time.Duration) bool { return (a - b).Abs() <= time.Microsecond }
	if !slices.EqualFunc(waited.delays, want, same) {
		t.Errorf("the delays are %v, want %v", waited.delays, want)
	}

	made, err := p.box.NewRelay(&config.Output{Name: "a", Type: config.OutputStdout})
	if err != nil {
		t.Fatal(err)
	}
	if first, second := made.random(), made.random(); first == second {
		t.Errorf("the relay of an output has the number %v twice", first)
	}
}

// TestRelay_age has a pack that is delivered and leaves a younger message in the
// queue: while the output fails after it, the age of the queue is the one of the
// message that waits, not of one that is gone.
func TestRelay_age(t *testing.T) {
	p := openPlace(t, newProbe(t, store.Budget{}))
	p.deliver("a", 2)
	p.clock.add(time.Minute)
	p.deliver("a", 1)
	p.clock.add(time.Hour)
	relay := p.relay("a", &receiver{answer: func(attempt int, pack []Message) (int, error) {
		if attempt == 1 {
			return len(pack), nil
		}
		return 0, errDown
	}})
	relay.batch = 2
	var got Counts
	relay.wait = func(context.Context, time.Duration) bool {
		got, _ = p.box.queue("a").counts(p.clock.Now())
		return false
	}
	if err := relay.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if want := (Counts{Depth: 1, OldestAge: time.Hour}); got != want {
		t.Errorf("the counts are %+v, want %+v", got, want)
	}
}

func TestBackoff(t *testing.T) {
	const largest = time.Duration(1<<63 - 1)
	usual := config.Retry{Min: time.Second, Max: 5 * time.Minute, Jitter: 0.2}
	for _, test := range []struct {
		name     string
		retry    config.Retry
		failures int
		random   float64
		want     time.Duration
	}{
		{"least spread", usual, 0, 0, 800 * time.Millisecond},
		{"most spread", usual, 0, 0.75, 1100 * time.Millisecond},
		{"most spread of the largest", usual, 50, 0.75, 330 * time.Second},
		{"no spread", config.Retry{Min: time.Second, Max: time.Second}, 3, 0.9, time.Second},
		{"a number that does not double into the largest", config.Retry{Min: 3 * time.Second, Max: 10 * time.Second}, 2, 0.5, 10 * time.Second},
		{"failures without end", config.Retry{Min: 1, Max: largest}, 1 << 40, 0.5, largest},
		{"over the largest number", config.Retry{Min: largest, Max: largest, Jitter: 0.9}, 1, 0.99, largest},
	} {
		got := backoff(test.retry, test.failures, test.random)
		if diff := got - test.want; diff < -time.Microsecond || diff > time.Microsecond {
			t.Errorf("%s: the delay is %v, want %v", test.name, got, test.want)
		}
	}
}

// TestRelay_stop stops a relay in every place it may be in.
func TestRelay_stop(t *testing.T) {
	t.Run("in an attempt", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			p := openPlace(t, newProbe(t, store.Budget{}))
			p.deliver("a", 15)
			entered, answer := make(chan struct{}), make(chan struct{})
			to := &receiver{answer: func(_ int, pack []Message) (int, error) {
				close(entered)
				<-answer
				return len(pack), nil
			}}
			work := start(t, p.relay("a", to))
			receive(t, "attempt", entered)
			work.cancel()
			// Everybody has done what there is to do without the answer.
			synctest.Wait()
			select {
			case <-work.done:
				t.Fatal("the relay has left its attempt")
			default:
			}
			close(answer)
			if err := work.wait(); err != nil {
				t.Fatal(err)
			}
			// What the output has is not sent again after the start, and nothing
			// new is begun.
			p.checkKeys(keysOf("a", 11, 12, 13, 14, 15)...)
			if got := to.attempts(); !slices.Equal(got, []int{10}) || to.closed != 1 {
				t.Errorf("the attempts are %v, and the output is closed %d times", got, to.closed)
			}
		})
	})
	t.Run("between attempts", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			p := openPlace(t, newProbe(t, store.Budget{}))
			p.deliver("a", 1)
			to := &receiver{answer: func(int, []Message) (int, error) { return 0, errDown }}
			relay, waiting := p.relay("a", to), make(chan struct{}, 10)
			relay.retry = config.Retry{Min: time.Hour, Max: time.Hour}
			relay.wait = func(ctx context.Context, delay time.Duration) bool {
				waiting <- struct{}{}
				return pause(ctx, delay)
			}
			work := start(t, relay)
			receive(t, "wait", waiting)
			// A message that comes now does not make the wait shorter.
			p.deliver("a", 1)
			synctest.Wait()
			work.stop()
			if got := to.attempts(); !slices.Equal(got, []int{1}) || to.closed != 1 {
				t.Errorf("the attempts are %v, and the output is closed %d times", got, to.closed)
			}
			p.checkKeys(keysOf("a", 1, 2)...)
		})
	})
	t.Run("without messages", func(t *testing.T) {
		p := openPlace(t, newProbe(t, store.Budget{}))
		to := &receiver{}
		work := start(t, p.relay("a", to))
		poke(t, p.box.queue("a"))
		work.stop()
		if to.closed != 1 {
			t.Errorf("the output is closed %d times", to.closed)
		}
	})
	t.Run("before the start", func(t *testing.T) {
		p := openPlace(t, newProbe(t, store.Budget{}))
		p.deliver("a", 1)
		to := &receiver{}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := p.relay("a", to).Run(ctx); err != nil || len(to.attempts()) != 0 || to.closed != 1 {
			t.Errorf("error %v, attempts %v, closed %d times", err, to.attempts(), to.closed)
		}
	})
}

// TestRelay_storageFails breaks the storage under a relay. The error names the
// output and the key, and nothing is sent after it.
func TestRelay_storageFails(t *testing.T) {
	disk := errors.New("the disk is gone")
	for name, test := range map[string]struct {
		breakIt func(p *place, s *probe)
		want    []string
		left    int
	}{
		"read": {func(_ *place, s *probe) {
			s.set(func(s *probe) { s.onScan = func() error { return disk } })
		}, []string{"output a: ", "x/a/", disk.Error()}, 6},
		"delete": {func(_ *place, s *probe) {
			s.set(func(s *probe) { s.onApply = func(*store.Batch) error { return disk } })
		}, []string{"output a: ", "x/a/00000000000000000001", disk.Error()}, 6},
		"delete in the middle of a pack": {func(_ *place, s *probe) {
			applied := 0
			s.set(func(s *probe) {
				s.onApply = func(*store.Batch) error {
					if applied++; applied == 2 {
						return disk
					}
					return nil
				}
			})
		}, []string{"output a: ", "x/a/00000000000000000003", disk.Error()}, 4},
		"a message that does not read": {func(p *place, s *probe) {
			batch := store.NewBatch()
			batch.Put(entryKey("a", 2), []byte("secret"))
			if err := s.Store.Apply(context.Background(), batch); err != nil {
				p.t.Fatal(err)
			}
		}, []string{"output a: ", "x/a/00000000000000000002"}, 6},
	} {
		t.Run(name, func(t *testing.T) {
			s := newProbe(t, store.Budget{Ops: 2})
			p := openPlace(t, s)
			p.deliver("a", 6)
			test.breakIt(p, s)
			to := &receiver{}
			err := start(t, p.relay("a", to)).wait()
			if err == nil {
				t.Fatal("the relay returned no error")
			}
			for _, want := range test.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the error %q does not have %q", err, want)
				}
			}
			if strings.Contains(err.Error(), "secret") {
				t.Errorf("the error cites the value: %v", err)
			}
			if got := p.depth("a"); got != test.left || to.closed != 1 || len(to.attempts()) > 1 {
				t.Errorf("%d messages are left, want %d; %d attempts, closed %d times", got, test.left, len(to.attempts()), to.closed)
			}
		})
	}
}

// TestRelay_deletesWithinBudget has a storage that takes less in a transaction
// than a pack is.
func TestRelay_deletesWithinBudget(t *testing.T) {
	size := func(count int) int64 {
		batch := store.NewBatch()
		for i := range count {
			batch.Delete(entryKey("a", uint64(i+1)))
		}
		return batch.Size()
	}
	for name, test := range map[string]struct {
		budget store.Budget
		want   []int
	}{
		"operations": {store.Budget{Ops: 4}, []int{4, 4, 2}},
		"bytes":      {store.Budget{Bytes: size(3)}, []int{3, 3, 3, 1}},
		"no limit":   {store.Budget{}, []int{10}},
		"one by one": {store.Budget{Bytes: 1}, []int{1, 1, 1, 1, 1, 1, 1, 1, 1, 1}},
	} {
		t.Run(name, func(t *testing.T) {
			s := newProbe(t, test.budget)
			p := openPlace(t, s)
			p.deliver("a", 10)
			var got []int
			s.set(func(s *probe) {
				s.calls = nil
				s.onApply = func(b *store.Batch) error {
					got = append(got, b.Len())
					return nil
				}
			})
			work := start(t, p.relay("a", &receiver{}))
			waitFor(t, "delivery", func() bool { return p.depth("a") == 0 })
			work.stop()
			if !slices.Equal(got, test.want) {
				t.Errorf("the transactions have %v deletions, want %v", got, test.want)
			}
			// A deletion that is lost costs a copy, not a sync.
			if slices.Contains(s.made(), "sync") {
				t.Error("the relay syncs the storage")
			}
			p.checkKeys()
		})
	}
}

// TestRelay_readsBehindDeleted looks at where the relay begins to read. A storage
// keeps the traces of deleted keys for a while, and a walk from the beginning of
// a queue would go over all of them with every pack.
func TestRelay_readsBehindDeleted(t *testing.T) {
	s := newProbe(t, store.Budget{})
	p := openPlace(t, s)
	p.deliver("a", 25)
	s.set(func(s *probe) { s.after = nil })
	work := start(t, p.relay("a", &receiver{}))
	waitFor(t, "delivery", func() bool { return p.depth("a") == 0 })
	work.stop()
	if got, want := s.places(), keysOf("a", 0, 10, 20); !slices.Equal(got, want) {
		t.Errorf("the walks begin after %v, want %v", got, want)
	}
	// So it is after a start too.
	p.deliver("a", 2)
	p.reopen()
	s.set(func(s *probe) { s.after = nil })
	work = start(t, p.relay("a", &receiver{}))
	waitFor(t, "delivery", func() bool { return p.depth("a") == 0 })
	work.stop()
	if got, want := s.places(), keysOf("a", 25); !slices.Equal(got, want) {
		t.Errorf("after the start the walks begin after %v, want %v", got, want)
	}
}

// TestRelay_log has a failure with every attempt: the log gets a line in 10
// seconds, also when the relay is a new one after a reload.
func TestRelay_log(t *testing.T) {
	const text = "messages are not delivered"
	p := openPlace(t, newProbe(t, store.Budget{}))
	p.deliver("a", 1)
	attempts := 0
	run := func(failures int) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		relay := p.relay("a", &receiver{answer: func(int, []Message) (int, error) { return 0, errDown }})
		relay.wait = func(context.Context, time.Duration) bool {
			attempts++
			failures--
			p.clock.add(time.Second)
			return failures > 0
		}
		if err := relay.Run(ctx); err != nil {
			t.Fatal(err)
		}
	}
	run(4)
	run(3)
	if got := p.log.lines(text); len(got) != 1 || !strings.Contains(got[0], `"level":"WARN"`) ||
		!strings.Contains(got[0], `"output":"a"`) || !strings.Contains(got[0], `"count":1`) || !strings.Contains(got[0], `"error":"the receiver is down"`) {
		t.Fatalf("in 7 seconds the log has %v", got)
	}
	run(5)
	if got := p.log.lines(text); len(got) != 2 || !strings.Contains(got[1], `"count":10`) {
		t.Fatalf("in 12 seconds the log has %v", got)
	}
	if attempts != 12 {
		t.Fatalf("%d attempts, want 12", attempts)
	}
}
