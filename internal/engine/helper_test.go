package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/source"
	"github.com/MoloF/unifraud/internal/store"
)

// The tests of this package run one after another: some of them look at the
// goroutines of the process.

// waitLimit is how long a test waits for what must happen. It is far above
// what any step takes, so that a busy machine does not fail a test.
const waitLimit = 60 * time.Second

// serverTime is the clock of the server in the tests; it stands still, so two
// runs write the same bytes.
var serverTime = time.Date(2026, 3, 14, 12, 0, 0, 0, time.UTC)

// start is the time of the first event of a test.
var start = time.Date(2026, 3, 14, 9, 26, 53, 120_000_000, time.UTC)

func fixedNow() time.Time { return serverTime }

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

// checkGoroutines fails the test when a goroutine of an engine, a source, an
// output, a model or a client of Kafka is alive after everything the test started is
// closed. It is called first, so its check runs last.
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

// goroutines returns the stacks of the goroutines of engines, sources, outputs,
// models and clients of Kafka.
func goroutines() []string {
	stacks := make([]byte, 4<<20)
	stacks = stacks[:runtime.Stack(stacks, true)]
	var found []string
	for _, stack := range strings.Split(string(stacks), "\n\n") {
		for _, owner := range []string{"internal/engine.(*", "internal/engine.newSlot", "internal/source.(*", "internal/output.(*", "internal/model.(*", "/kgo.(*"} {
			if strings.Contains(stack, owner) {
				found = append(found, stack)
				break
			}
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

// lines returns the lines that hold a text.
func (b *logBuffer) lines(text string) []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	var found []string
	for _, line := range strings.Split(b.data.String(), "\n") {
		if line != "" && strings.Contains(line, text) {
			found = append(found, line)
		}
	}
	return found
}

func newLog(out *logBuffer) *slog.Logger {
	return slog.New(slog.NewJSONHandler(out, nil))
}

// loadConfig reads the text of a config through the loader, with its defaults
// and its check.
func loadConfig(t testing.TB, text string) *config.Config {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	loaded, _, err := config.Load(path, func(string) (string, bool) { return "", false })
	if err != nil {
		t.Fatalf("load config: %v\n%s", err, text)
	}
	return loaded
}

func newMemory(t testing.TB, budget store.Budget) *store.Memory {
	t.Helper()
	memory := store.NewMemory(budget, fixedNow)
	t.Cleanup(func() {
		if err := memory.Close(); err != nil {
			t.Errorf("close the storage: %v", err)
		}
	})
	return memory
}

func newDisk(t testing.TB) *store.Badger {
	t.Helper()
	disk, err := store.OpenBadger(store.BadgerOptions{Path: t.TempDir(), MemtableMB: 8, BlockCacheMB: 8, Log: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatalf("open the storage: %v", err)
	}
	t.Cleanup(func() {
		if err := disk.Close(); err != nil {
			t.Errorf("close the storage: %v", err)
		}
	})
	return disk
}

// probe is a storage whose operations a test counts and stops.
type probe struct {
	store.Store
	budget store.Budget

	mu sync.Mutex
	// before is called in front of an Apply with its number, from 1; an
	// error is returned instead of the Apply.
	before func(number int, b *store.Batch) error
	// after is called behind an Apply that is done; its error is returned.
	after func(number int) error
	// onSync is called in front of a Sync.
	onSync func() error

	applies int
	syncs   int
}

func newProbe(under store.Store) *probe {
	return &probe{Store: under, budget: under.Budget()}
}

func (p *probe) Budget() store.Budget { return p.budget }

func (p *probe) Apply(ctx context.Context, b *store.Batch) error {
	p.mu.Lock()
	p.applies++
	number, before, after := p.applies, p.before, p.after
	p.mu.Unlock()
	if before != nil {
		if err := before(number, b); err != nil {
			return err
		}
	}
	if err := p.Store.Apply(ctx, b); err != nil {
		return err
	}
	if after != nil {
		return after(number)
	}
	return nil
}

func (p *probe) Sync(ctx context.Context) error {
	p.mu.Lock()
	p.syncs++
	onSync := p.onSync
	p.mu.Unlock()
	if onSync != nil {
		if err := onSync(); err != nil {
			return err
		}
	}
	return p.Store.Sync(ctx)
}

// counts returns the numbers of the calls of Apply and Sync.
func (p *probe) counts() (applies, syncs int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.applies, p.syncs
}

// gate holds every Apply of a storage until the test lets it go.
type gate struct {
	// held gives a value when an Apply is held, and a value of release lets
	// it go.
	held, release chan struct{}
	open          chan struct{}
}

// newGate puts a gate into a storage. The test defers lift.
func newGate(p *probe) *gate {
	g := &gate{held: make(chan struct{}), release: make(chan struct{}), open: make(chan struct{})}
	p.before = func(int, *store.Batch) error {
		select {
		case g.held <- struct{}{}:
		case <-g.open:
			return nil
		}
		select {
		case <-g.release:
		case <-g.open:
		}
		return nil
	}
	return g
}

// lift lets everything through from now on.
func (g *gate) lift() { close(g.open) }

// skipStart keeps the Sync of the start of an engine, which is there whatever
// the config says, out of the count and out of the reach of onSync. The function
// it returns brings both back.
func (p *probe) skipStart() (end func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	syncs, onSync := p.syncs, p.onSync
	p.onSync = nil
	return func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.syncs, p.onSync = syncs, onSync
	}
}

// newEngine prepares an engine on a storage whose sources are streams of the
// logs by the names of the sources; a source without a log reads nothing. A probe
// counts and stops what comes after the start.
func newEngine(t testing.TB, cfg *config.Config, s store.Store, logs map[string]*recordLog) *Engine {
	t.Helper()
	if p, ok := s.(*probe); ok {
		defer p.skipStart()()
	}
	e, err := New(context.Background(), options(cfg, s, logs, &logBuffer{}))
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	return e
}

func options(cfg *config.Config, s store.Store, logs map[string]*recordLog, log *logBuffer) Options {
	return Options{
		Config: cfg, Store: s, Log: newLog(log), Now: fixedNow,
		NewSource: func(described *config.Source, _ []string, options source.Options) (source.Source, error) {
			records := logs[described.Name]
			if records == nil {
				records = newRecordLog(described.Name, "t")
			}
			return &stream{name: described.Name, store: options.Store, records: records, size: options.MaxBatch}, nil
		},
	}
}

// running is an engine at work.
type running struct {
	t      testing.TB
	engine *Engine
	cancel context.CancelFunc
	done   chan struct{}
	err    error
}

// run starts an engine. The test ends it with stop or waits for its end with
// wait; what is left is stopped after the test.
func run(t testing.TB, e *Engine) *running {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	r := &running{t: t, engine: e, cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(r.done)
		r.err = e.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-r.done
	})
	return r
}

func (r *running) wait() error {
	r.t.Helper()
	receive(r.t, "end of the engine", r.done)
	return r.err
}

// stop ends the engine, which must take it as no error.
func (r *running) stop() {
	r.t.Helper()
	r.cancel()
	if err := r.wait(); err != nil {
		r.t.Fatalf("the stopped engine returned %v", err)
	}
}

// recordLog is a partition of a topic: its records stay, and more of them come.
type recordLog struct {
	source string
	topic  string

	mu      sync.Mutex
	records []event.Record
	// grown is closed when a record comes, and another one takes its place.
	grown chan struct{}
}

func newRecordLog(source, topic string, bodies ...string) *recordLog {
	l := &recordLog{source: source, topic: topic, grown: make(chan struct{})}
	l.add(bodies...)
	return l
}

func (l *recordLog) add(bodies ...string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, body := range bodies {
		l.records = append(l.records, event.Record{
			Source: l.source, Topic: l.topic, Offset: int64(len(l.records)), Value: []byte(body), Time: start,
		})
	}
	close(l.grown)
	l.grown = make(chan struct{})
}

// from returns up to size records from an offset on, and a channel to wait on
// when there are none.
func (l *recordLog) from(offset int64, size int) ([]event.Record, <-chan struct{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	rest := l.records[min(int(offset), len(l.records)):]
	return slices.Clone(rest[:min(size, len(rest))]), l.grown
}

// stream is a source over a recordLog. Like the source of Kafka it goes on from
// the position in the storage.
type stream struct {
	name    string
	store   store.Store
	records *recordLog
	size    int
}

func (s *stream) Name() string          { return s.name }
func (s *stream) Counts() source.Counts { return source.Counts{} }

func (s *stream) Run(ctx context.Context, out chan<- *source.Batch) error {
	next, _, err := source.ReadPosition(ctx, s.store, s.name, s.records.topic, 0)
	if ctx.Err() != nil {
		return nil
	}
	if err != nil {
		return err
	}
	for {
		records, grown := s.records.from(next, s.size)
		if len(records) == 0 {
			select {
			case <-grown:
				continue
			case <-ctx.Done():
				return nil
			}
		}
		_, err := source.NewBatch(s.name, nil, records).Deliver(ctx, out)
		if errors.Is(err, source.ErrNotTaken) {
			return nil
		}
		if err != nil {
			return err
		}
		next += int64(len(records))
	}
}

// feedAll gives the loop the records of a log from the saved position to the
// end, in batches of size records, with no goroutine in between.
func feedAll(e *Engine, s store.Store, l *recordLog, size int) error {
	ctx := context.Background()
	for {
		next, _, err := source.ReadPosition(ctx, s, l.source, l.topic, 0)
		if err != nil {
			return err
		}
		records, _ := l.from(next, size)
		if len(records) == 0 {
			return nil
		}
		if err := e.process(ctx, source.NewBatch(l.source, nil, records)); err != nil {
			return err
		}
	}
}

// waitPosition waits until the position after the last record of a log is in
// the storage.
func waitPosition(t testing.TB, s store.Store, l *recordLog) {
	t.Helper()
	l.mu.Lock()
	want := int64(len(l.records))
	l.mu.Unlock()
	waitFor(t, fmt.Sprintf("position %d of source %s", want, l.source), func() bool { return position(t, s, l) == want })
}

// position returns the position of a log in the storage, or -1.
func position(t testing.TB, s store.Store, l *recordLog) int64 {
	t.Helper()
	next, found, err := positionOf(s, l)
	if err != nil {
		t.Fatalf("read position: %v", err)
	}
	if !found {
		return -1
	}
	return next
}

func positionOf(s store.Store, l *recordLog) (next int64, found bool, err error) {
	return source.ReadPosition(context.Background(), s, l.source, l.topic, 0)
}

// scan returns the values under a prefix by their keys.
func scan(t testing.TB, s store.Store, prefix []byte) map[string]string {
	t.Helper()
	found := make(map[string]string)
	err := s.Scan(context.Background(), prefix, nil, func(key, value []byte) (bool, error) {
		found[string(key)] = string(value)
		return true, nil
	})
	if err != nil {
		t.Fatalf("scan %s: %v", prefix, err)
	}
	return found
}

// dump returns everything a storage holds.
func dump(t testing.TB, s store.Store) map[string]string {
	t.Helper()
	return scan(t, s, nil)
}

// checkDump compares two dumps byte by byte.
func checkDump(t testing.TB, got, want map[string]string) {
	t.Helper()
	differ := 0
	report := func(format string, args ...any) {
		if differ++; differ <= 5 {
			t.Errorf(format, args...)
		}
	}
	for key, value := range want {
		if other, ok := got[key]; !ok {
			report("the storage has no key %s", key)
		} else if other != value {
			report("key %s:\n%q, want\n%q", key, other, value)
		}
	}
	for key := range got {
		if _, ok := want[key]; !ok {
			report("the storage has key %s, and must not", key)
		}
	}
	if differ > 5 {
		t.Errorf("%d keys differ in all", differ)
	}
}

// ordersConfig is a config with everything a batch may give: two routes over
// one topic, foreach, labels, records for the DLQ and records of no route, and
// two pipelines with different keys. The engine section comes first.
func ordersConfig(workers, maxBatch int) string {
	return fmt.Sprintf(`engine: {workers: %d, max_batch: %d}
sources:
  - {name: main, type: kafka, brokers: ["127.0.0.1:1"], topics: [t]}
routes:
  - name: orders
    topics: [t]
    when: body.kind == "order"
    event:
      id: =body.id
      time: =body.at
      type: ="orders." + body.state
      entity: {type: user, id: =body.user}
      attrs: {amount: =body.amount, shop: =body.shop}
      links: {shop: =body.shop}
  - name: lines
    topics: [t]
    when: body.lines != nil
    foreach: body.lines
    event:
      id: =item.id
      time: =body.at
      type: orders.line
      entity: {type: user, id: =body.user}
      attrs: {amount: =item.amount}
  - name: marks
    topics: [t]
    when: body.kind == "mark"
    label:
      name: marked
      entity: {type: user, id: =body.user}
      value: 1
pipelines:
  - name: user-orders
    entity_type: user
    model: {train: {every: 0}}
    score_on: [orders.created, orders.line]
    history: 5
    dedup: 16
    features:
      - {name: orders_1h, agg: count, on: [orders.created], window: 1h}
      - {name: amount_24h, agg: sum, value: e.amount, window: 24h}
      - {name: shops_24h, agg: distinct, value: e.shop, on: [orders.created], window: 24h}
    rules:
      - {name: many-orders, when: f.orders_1h >= 3, reason: 3 or more orders in an hour}
      - {name: big-line, when: 'type == "orders.line" && e.amount > 80', level: act, action: hold}
    policy: {mode: active}
  - name: shop-orders
    key: links.shop
    model: {train: {every: 0}}
    on: ["orders.*"]
    when: e.amount > 5
    features:
      - {name: amount_1h, agg: sum, value: e.amount, window: 1h}
    rules:
      - {name: rich-hour, when: f.amount_1h > 200, score: 0.995}
`, workers, maxBatch)
}

// randomBodies gives the bodies of random records for ordersConfig: orders of
// many users and shops, late ones and repeated ones among them, lines, marks,
// records that do not map and records of no route.
func randomBodies(random *rand.Rand, count int) []string {
	bodies := make([]string, 0, count)
	for i := range count {
		user := fmt.Sprintf("u/%d", random.IntN(12))
		shop := fmt.Sprintf("s%d", random.IntN(5))
		at := start.Add(time.Duration(i)*20*time.Second - time.Duration(random.IntN(90))*time.Minute).Format(time.RFC3339)
		amount := random.IntN(100)
		var body string
		switch kind := random.IntN(20); {
		case kind < 11:
			state := []string{"created", "created", "paid"}[random.IntN(3)]
			body = fmt.Sprintf(`{"kind": "order", "id": "o%d", "at": %q, "state": %q, "user": %q, "amount": %d, "shop": %q}`, i, at, state, user, amount, shop)
		case kind < 12:
			// No shop and no amount: the second pipeline has no key.
			body = fmt.Sprintf(`{"kind": "order", "id": "o%d", "at": %q, "state": "created", "user": %q}`, i, at, user)
		case kind < 13:
			// The condition of the second pipeline does not evaluate.
			body = fmt.Sprintf(`{"kind": "order", "id": "o%d", "at": %q, "state": "created", "user": %q, "amount": "much", "shop": %q}`, i, at, user, shop)
		case kind < 15:
			lines := make([]string, random.IntN(6))
			for n := range lines {
				lines[n] = fmt.Sprintf(`{"id": "l%d-%d", "amount": %d}`, i, n, random.IntN(100))
			}
			body = fmt.Sprintf(`{"at": %q, "user": %q, "lines": [%s]}`, at, user, strings.Join(lines, ", "))
		case kind < 16:
			body = fmt.Sprintf(`{"kind": "mark", "user": %q}`, user)
		case kind < 17:
			body = `{"kind": "order", "id": "broken"}`
		case kind < 18:
			body = `{"kind": "other"}`
		default:
			// The same event once more.
			if len(bodies) > 0 {
				body = bodies[max(0, len(bodies)-1-random.IntN(20))]
			} else {
				body = `{}`
			}
		}
		bodies = append(bodies, body)
	}
	return bodies
}
