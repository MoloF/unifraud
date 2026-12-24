package output

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/store"
)

// The tests of this package run one after another: some of them look at the
// goroutines of the process.

// waitLimit is how long a test waits for what must happen. It is far above
// what any step takes, so that a busy machine does not fail a test.
const waitLimit = 60 * time.Second

// waitFor waits until a condition holds and fails the test when it does not in
// waitLimit.
func waitFor(t testing.TB, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(waitLimit)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatalf("no %s in %v", what, waitLimit)
		}
		time.Sleep(time.Millisecond)
	}
}

// receive waits for a value of a channel or for its closing.
func receive[T any](t testing.TB, what string, from <-chan T) T {
	t.Helper()
	select {
	case value := <-from:
		return value
	case <-time.After(waitLimit):
		t.Fatalf("no %s in %v", what, waitLimit)
		panic("unreachable")
	}
}

// checkGoroutines fails the test when a goroutine of an output or of a client of
// Kafka is alive after everything the test started is closed. It is called
// first, so its check runs last.
func checkGoroutines(t testing.TB) {
	t.Helper()
	t.Cleanup(func() {
		if t.Failed() {
			return
		}
		deadline := time.Now().Add(10 * time.Second)
		for {
			left := goroutines()
			if len(left) == 0 {
				return
			}
			if time.Now().After(deadline) {
				t.Errorf("%d goroutines are left:\n%s", len(left), strings.Join(left, "\n\n"))
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	})
}

func goroutines() []string {
	stacks := make([]byte, 4<<20)
	stacks = stacks[:runtime.Stack(stacks, true)]
	var found []string
	for _, stack := range strings.Split(string(stacks), "\n\n") {
		if strings.Contains(stack, "internal/output.(*") || strings.Contains(stack, "/kgo.(*Client)") {
			found = append(found, stack)
		}
	}
	return found
}

// logBuffer collects the lines of the log.
type logBuffer struct {
	mu   sync.Mutex
	data bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.data.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.data.String()
}

func newLog(to *logBuffer) *slog.Logger { return slog.New(slog.NewJSONHandler(to, nil)) }

// lines returns the lines that hold a text.
func (b *logBuffer) lines(text string) []string {
	var found []string
	for _, line := range strings.Split(b.String(), "\n") {
		if line != "" && strings.Contains(line, text) {
			found = append(found, line)
		}
	}
	return found
}

// clock is a clock that a test moves.
type clock struct {
	mu  sync.Mutex
	now time.Time
}

func newClock() *clock {
	return &clock{now: time.Date(2026, 3, 14, 9, 26, 53, 204_000_000, time.UTC)}
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *clock) add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// probe is a storage whose operations a test looks at and stops: an error of a
// function is returned instead of the operation.
type probe struct {
	store.Store
	budget store.Budget

	mu      sync.Mutex
	onApply func(b *store.Batch) error
	onSync  func() error
	onScan  func() error
	// calls are the names of the operations, in their order.
	calls []string
	// after are the keys behind which the walks have begun.
	after []string
}

func newProbe(t testing.TB, budget store.Budget) *probe {
	t.Helper()
	memory := store.NewMemory(budget, time.Now)
	t.Cleanup(func() {
		if err := memory.Close(); err != nil {
			t.Errorf("close the storage: %v", err)
		}
	})
	return &probe{Store: memory, budget: budget}
}

func (p *probe) Budget() store.Budget { return p.budget }

func (p *probe) set(change func(p *probe)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	change(p)
}

func (p *probe) made() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.calls...)
}

func (p *probe) places() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.after...)
}

func (p *probe) Apply(ctx context.Context, b *store.Batch) error {
	p.mu.Lock()
	p.calls = append(p.calls, "apply")
	onApply := p.onApply
	p.mu.Unlock()
	if onApply != nil {
		if err := onApply(b); err != nil {
			return err
		}
	}
	return p.Store.Apply(ctx, b)
}

func (p *probe) Sync(ctx context.Context) error {
	p.mu.Lock()
	p.calls = append(p.calls, "sync")
	onSync := p.onSync
	p.mu.Unlock()
	if onSync != nil {
		if err := onSync(); err != nil {
			return err
		}
	}
	return p.Store.Sync(ctx)
}

func (p *probe) Scan(ctx context.Context, prefix, after []byte, visit func(key, value []byte) (bool, error)) error {
	p.mu.Lock()
	p.calls, p.after = append(p.calls, "scan"), append(p.after, string(after))
	onScan := p.onScan
	p.mu.Unlock()
	if onScan != nil {
		if err := onScan(); err != nil {
			return err
		}
	}
	return p.Store.Scan(ctx, prefix, after, visit)
}

// place is an outbox on a storage, with its log and its clock.
type place struct {
	t     testing.TB
	box   *Outbox
	store store.Store
	log   *logBuffer
	clock *clock
	// sent is how many messages put has given IDs to.
	sent int
}

func openPlace(t testing.TB, s store.Store) *place {
	t.Helper()
	p := &place{t: t, store: s, log: &logBuffer{}, clock: newClock()}
	p.reopen()
	return p
}

// reopen is a new start of the process over the same storage.
func (p *place) reopen() {
	p.t.Helper()
	box, err := Open(context.Background(), p.options())
	if err != nil {
		p.t.Fatalf("open the outbox: %v", err)
	}
	p.box = box
}

func (p *place) options() Options {
	return Options{Store: p.store, Log: newLog(p.log), Now: p.clock.Now}
}

// put writes count messages into the queue of an output in one transaction and
// does not release them. The body of a message tells its number among all the
// messages of the test, from 1.
func (p *place) put(output string, count int) {
	p.t.Helper()
	if err := p.tryPut(output, count); err != nil {
		p.t.Fatalf("write messages: %v", err)
	}
}

func (p *place) tryPut(output string, count int) error {
	batch := store.NewBatch()
	writes := p.box.Writes(batch)
	for i := range count {
		number := p.sent + i + 1
		if err := writes.Put(Targets{p.box.queue(output)}, idOf(number), "u-42", []byte(bodyOf(number))); err != nil {
			return err
		}
	}
	if err := p.store.Apply(context.Background(), batch); err != nil {
		return err
	}
	writes.Applied()
	p.sent += count
	return nil
}

// deliver writes messages and releases them.
func (p *place) deliver(output string, count int) {
	p.t.Helper()
	p.put(output, count)
	p.box.Release()
}

func idOf(number int) string   { return fmt.Sprintf("id-%d", number) }
func bodyOf(number int) string { return fmt.Sprintf(`{"n":%d,"text":"a <b> & \u00e9"}`, number) }

// entries returns the keys and the values of all the queues.
func (p *place) entries() map[string]string {
	p.t.Helper()
	found := make(map[string]string)
	err := p.store.Scan(context.Background(), store.KeyPrefix(store.PrefixOutbox), nil, func(key, value []byte) (bool, error) {
		found[string(key)] = string(value)
		return true, nil
	})
	if err != nil {
		p.t.Fatalf("scan the queues: %v", err)
	}
	return found
}

// depth returns the counter of a queue.
func (p *place) depth(output string) int {
	counts, _ := p.box.queue(output).counts(p.clock.Now())
	return counts.Depth
}

// receiver is an output of a test: it takes messages or fails as the test says.
type receiver struct {
	mu sync.Mutex
	// answer is asked before every attempt how many messages of the pack are
	// delivered and why the rest is not; nil takes everything.
	answer func(attempt int, pack []Message) (int, error)
	// got are the messages that are delivered, and packs the sizes of all the
	// attempts.
	got    []Message
	packs  []int
	closed int
}

func (r *receiver) send(_ context.Context, pack []Message) (int, error) {
	r.mu.Lock()
	r.packs = append(r.packs, len(pack))
	attempt, answer := len(r.packs), r.answer
	r.mu.Unlock()
	delivered, err := len(pack), error(nil)
	if answer != nil {
		delivered, err = answer(attempt, pack)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.got = append(r.got, pack[:delivered]...)
	return delivered, err
}

func (r *receiver) close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed++
}

func (r *receiver) received() []Message {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Message(nil), r.got...)
}

func (r *receiver) attempts() []int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]int(nil), r.packs...)
}

// relay returns the relay of an output with a receiver of the test. It does not
// wait after a failure.
func (p *place) relay(output string, to sender) *Relay {
	return &Relay{
		name:   output,
		queue:  p.box.queue(output),
		sender: to,
		batch:  10,
		retry:  config.Retry{Min: time.Second, Max: 5 * time.Minute, Jitter: 0.2},
		wait:   func(ctx context.Context, _ time.Duration) bool { return ctx.Err() == nil },
		random: func() float64 { return 0.5 },
	}
}

// working is a relay at work.
type working struct {
	t      testing.TB
	cancel context.CancelFunc
	done   chan struct{}
	err    error
}

func start(t testing.TB, r *Relay) *working {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	w := &working{t: t, cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(w.done)
		w.err = r.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-w.done
	})
	return w
}

func (w *working) wait() error {
	w.t.Helper()
	receive(w.t, "end of the relay", w.done)
	return w.err
}

// stop ends the relay, which must take it as no error.
func (w *working) stop() {
	w.t.Helper()
	w.cancel()
	if err := w.wait(); err != nil {
		w.t.Fatalf("the stopped relay returned %v", err)
	}
}

// checkOrder checks that the first copies of the messages 1 to count come in
// their order, none of them is missing, and every copy has the same bytes.
func checkOrder(t testing.TB, got []Message, count int) {
	t.Helper()
	next := 1
	for i, m := range got {
		var number int
		if _, err := fmt.Sscanf(m.ID, "id-%d", &number); err != nil {
			t.Fatalf("message %d has the ID %q", i, m.ID)
		}
		if number > next {
			t.Fatalf("message %d comes before message %d", number, next)
		}
		if number == next {
			next++
		}
		if want := bodyOf(number); string(m.Body) != want {
			t.Fatalf("the body of message %d is %s, want %s", number, m.Body, want)
		}
	}
	if next != count+1 {
		t.Fatalf("%d messages came, want %d", next-1, count)
	}
}

var errDown = errors.New("the receiver is down")

// discardLog is a log for the servers of the tests.
func discardLog() *log.Logger { return log.New(io.Discard, "", 0) }
