package engine

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/output"
	"github.com/MoloF/unifraud/internal/source"
	"github.com/MoloF/unifraud/internal/store"
)

// TestLoop_waves gives records that make as many events as a record may. A wave
// holds no more events than its limit, and the storage ends with the same bytes
// as with one wave for the whole batch.
func TestLoop_waves(t *testing.T) {
	const maxBatch, workers, records = 8, 4, 40
	random := rand.New(rand.NewPCG(5, 5))
	bodies := make([]string, records)
	for i := range bodies {
		lines := make([]string, maxBatch)
		for n := range lines {
			lines[n] = fmt.Sprintf(`{"id": "l%d-%d", "amount": %d}`, i, n, random.IntN(100))
		}
		bodies[i] = fmt.Sprintf(`{"at": "2026-03-14T%02d:26:53Z", "user": "u%d", "lines": [%s]}`, i%24, i%5, strings.Join(lines, ","))
	}
	log := newRecordLog("main", "t", bodies...)
	batch, _ := log.from(0, records)

	whole := newMemory(t, store.Budget{})
	if err := newEngine(t, loadConfig(t, ordersConfig(1, 100_000)), whole, nil).process(context.Background(), source.NewBatch("main", nil, batch)); err != nil {
		t.Fatal(err)
	}
	want := dump(t, whole)

	t.Run("limit", func(t *testing.T) {
		e := newEngine(t, loadConfig(t, ordersConfig(workers, maxBatch)), newMemory(t, store.Budget{}), nil)
		b := source.NewBatch("main", nil, batch)
		done := make([]work, len(batch))
		waves := 0
		for from := 0; from < len(batch); waves++ {
			to, err := e.wave(context.Background(), b, from, done)
			if err != nil {
				t.Fatal(err)
			}
			events := 0
			for i := range done {
				if taken := i >= from && i < to; taken != (done[i].mapped.Items != nil) {
					t.Fatalf("the wave from %d to %d: the record %d is mapped: %t", from, to, i, !taken)
				}
				events += len(done[i].mapped.Items)
				done[i] = work{}
			}
			if to == from || events > maxBatch*(1+workers) {
				t.Fatalf("the wave from %d to %d has %d events, the limit is %d", from, to, events, maxBatch*(1+workers))
			}
			from = to
		}
		if waves < records/(1+workers) {
			t.Errorf("%d waves for %d records", waves, records)
		}
	})

	for _, tt := range []struct {
		name   string
		budget store.Budget
		// chunks tells that the batch does not fit into the budget.
		chunks bool
	}{
		{"one chunk", store.Budget{}, false},
		{"budget of operations", store.Budget{Ops: 10}, true},
		{"budget of bytes", store.Budget{Bytes: 4000}, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			storage := newProbe(newMemory(t, tt.budget))
			e := newEngine(t, loadConfig(t, ordersConfig(workers, maxBatch)), storage, nil)
			if err := e.process(context.Background(), source.NewBatch("main", nil, batch)); err != nil {
				t.Fatal(err)
			}
			applies, syncs := storage.counts()
			if tt.chunks != (applies > 1) || syncs != 1 {
				t.Errorf("%d writes and %d syncs of a batch", applies, syncs)
			}
			checkDump(t, dump(t, storage), want)
		})
	}
}

// TestLoop_waveMemory has a wave of records with a long ID, each of a thousand
// events. When the first of them goes to the storage, the memory holds what goes
// there, and not the ID once more for every event of the wave.
func TestLoop_waveMemory(t *testing.T) {
	const lines, idSize, spare = 1000, 20_000, 16 << 20
	body := fmt.Sprintf(`{"user": %q, "lines": [%s1]}`, strings.Repeat("u", idSize), strings.Repeat("1,", lines-1))
	for name, rules := range map[string]string{
		"decisions that are only counted": "",
		"decisions that are stored":       "    rules: [{name: every, when: e.n == 1}]\n",
	} {
		t.Run(name, func(t *testing.T) {
			storage := newProbe(newMemory(t, store.Budget{Ops: 1}))
			var before, during runtime.MemStats
			var chunk int64
			storage.before = func(number int, b *store.Batch) error {
				if number == 1 {
					runtime.GC()
					runtime.ReadMemStats(&during)
					chunk = b.Size()
				}
				return nil
			}
			// Three workers take three records or more at once.
			e := newEngine(t, loadConfig(t, `engine: {workers: 3, max_batch: 1000}
routes:
  - {name: lines, topics: [t], foreach: body.lines, event: {type: orders.line, entity: {type: user, id: =body.user}, attrs: {n: =item}}}
pipelines:
  - name: user-orders
    entity_type: user
    model: {train: {every: 0}}
`+rules), storage, nil)
			records, _ := newRecordLog("main", "t", body, body, body).from(0, 3)
			runtime.GC()
			runtime.ReadMemStats(&before)
			if err := e.process(context.Background(), source.NewBatch("main", nil, records)); err != nil {
				t.Fatal(err)
			}
			// The long keys of a chunk are there twice: it finds its
			// operations by them.
			held, limit := int64(during.HeapAlloc)-int64(before.HeapAlloc), 3*chunk/2+spare
			if held > limit {
				t.Errorf("the memory holds %d MB for a chunk of %d MB, want at most %d MB", held>>20, chunk>>20, limit>>20)
			}
		})
	}
}

// countingGet counts the reads of a storage by the kind of the data.
type countingGet struct {
	store.Store
	reads map[string]int
}

func (c *countingGet) Get(ctx context.Context, key []byte) ([]byte, bool, error) {
	c.reads[string(key[:2])]++
	return c.Store.Get(ctx, key)
}

// TestLoop_committedByWaves has a batch of many waves that is over the budget:
// after each of them the values in memory that stand for uncommitted ones go,
// or a batch of millions of events would hold them all. They are seen to go
// because the next wave reads the storage again.
func TestLoop_committedByWaves(t *testing.T) {
	const waves = 10
	lines := strings.Repeat(`{"amount": 1}, `, 3) + `{"amount": 1}`
	bodies := make([]string, waves)
	for i := range bodies {
		// Two users in turn and a cache for one: each state is out of the
		// cache when its turn comes again.
		bodies[i] = fmt.Sprintf(`{"at": "2026-03-14T09:26:53Z", "user": "u%d", "lines": [%s]}`, i%2, lines)
	}
	for _, tt := range []struct {
		name   string
		budget store.Budget
		// states and hours are the reads of each kind.
		states, hours int
	}{
		{"within the budget", store.Budget{}, 2, 1},
		{"over the budget", store.Budget{Ops: 1}, waves, waves},
	} {
		t.Run(tt.name, func(t *testing.T) {
			counting := &countingGet{Store: newMemory(t, tt.budget), reads: make(map[string]int)}
			cfg := loadConfig(t, "storage: {cache_entities: 1}\n"+ordersConfig(1, 4))
			log := newRecordLog("main", "t", bodies...)
			records, _ := log.from(0, waves)
			if err := newEngine(t, cfg, counting, nil).process(context.Background(), source.NewBatch("main", nil, records)); err != nil {
				t.Fatal(err)
			}
			if counting.reads["s/"] != tt.states || counting.reads["n/"] != tt.hours {
				t.Errorf("%d reads of states and %d of hours, want %d and %d", counting.reads["s/"], counting.reads["n/"], tt.states, tt.hours)
			}
		})
	}
}

// TestEngine_positionDecrease has a partition whose log starts again from a
// lower offset: the loop writes the position as the source gives it, with
// records and without them.
func TestEngine_positionDecrease(t *testing.T) {
	memory := newMemory(t, store.Budget{})
	e := newEngine(t, loadConfig(t, oneConfig("", `{}`)), memory, nil)
	log := newRecordLog("main", "t", orderBody(1, "1"), orderBody(2, "1"), orderBody(3, "1"))
	records, _ := log.from(0, 3)
	for i := range records {
		records[i].Offset += 100
	}
	process := func(starts []source.Position, count int) {
		t.Helper()
		if err := e.process(context.Background(), source.NewBatch("main", starts, records[:count])); err != nil {
			t.Fatal(err)
		}
	}
	process(nil, 3)
	if got := position(t, memory, log); got != 103 {
		t.Fatalf("position %d, want 103", got)
	}
	// A batch without records.
	process([]source.Position{{Topic: "t", Next: 7}, {Topic: "t", Partition: 1, Next: 9}}, 0)
	if got := position(t, memory, log); got != 7 {
		t.Errorf("position %d, want 7", got)
	}
	if got := len(scan(t, memory, []byte("o/"))); got != 2 {
		t.Errorf("%d positions, want 2", got)
	}
	records[0].Offset = 2
	process([]source.Position{{Topic: "t", Next: 2}}, 1)
	if got := position(t, memory, log); got != 3 {
		t.Errorf("position %d, want 3", got)
	}
}

// TestEngine_storageFails has a storage that fails at each kind of call: the
// batch is not acknowledged, and Run returns the error.
func TestEngine_storageFails(t *testing.T) {
	broken := errors.New("disk is full")
	tests := []struct {
		name string
		set  func(p *probe, get *failingGet)
	}{
		{"apply", func(p *probe, _ *failingGet) { p.before = func(int, *store.Batch) error { return broken } }},
		{"sync", func(p *probe, _ *failingGet) { p.onSync = func() error { return broken } }},
		{"state", func(_ *probe, get *failingGet) { get.prefix, get.err = "s/", broken }},
		{"hour", func(_ *probe, get *failingGet) { get.prefix, get.err = "n/", broken }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			checkGoroutines(t)
			reads := &failingGet{Store: newMemory(t, store.Budget{})}
			storage := newProbe(reads)
			tt.set(storage, reads)
			log := newRecordLog("main", "t", orderBody(1, "1"))
			r := run(t, newEngine(t, loadConfig(t, oneConfig("", `{}`)), storage, map[string]*recordLog{"main": log}))
			err := r.wait()
			if !errors.Is(err, broken) || !strings.Contains(err.Error(), "source main") {
				t.Errorf("Run returned %v, want the error of the storage and the source", err)
			}
		})
	}
}

// TestEngine_storageFailsOnce has another batch ready when one is not written,
// and a storage that would take it: the states in memory are ahead of the
// storage, so nothing may be written after the failure.
func TestEngine_storageFailsOnce(t *testing.T) {
	checkGoroutines(t)
	broken := errors.New("disk is full")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	storage := newProbe(newMemory(t, store.Budget{}))
	log := newRecordLog("main", "t", orderBody(1, "1"))
	e := newEngine(t, loadConfig(t, oneConfig("", `{}`)), storage, map[string]*recordLog{"main": log})
	start := []source.Position{{Topic: "t", Next: 7}}
	waiting := make(chan struct{})
	var others sync.WaitGroup
	storage.before = func(number int, _ *store.Batch) error {
		if number > 1 {
			return nil
		}
		for range 10 {
			others.Go(func() {
				waiting <- struct{}{}
				_, _ = source.NewBatch("other", start, nil).Deliver(ctx, e.batches)
			})
			<-waiting
		}
		return broken
	}
	if err := run(t, e).wait(); !errors.Is(err, broken) {
		t.Errorf("Run returned %v, want the error of the storage", err)
	}
	if applies, _ := storage.counts(); applies != 1 {
		t.Errorf("%d batches went to the storage, want the one that failed alone", applies)
	}
	cancel()
	others.Wait()
}

// failingGet is a storage that does not read the keys with a prefix.
type failingGet struct {
	store.Store
	prefix string
	err    error
}

func (f *failingGet) Get(ctx context.Context, key []byte) ([]byte, bool, error) {
	if f.err != nil && strings.HasPrefix(string(key), f.prefix) {
		return nil, false, f.err
	}
	return f.Store.Get(ctx, key)
}

// brokenSource is a source that cannot go on.
type brokenSource struct {
	stream
	err error
}

func (b *brokenSource) Run(context.Context, chan<- *source.Batch) error { return b.err }

func TestEngine_sourceFails(t *testing.T) {
	checkGoroutines(t)
	broken := errors.New("no position")
	o := options(loadConfig(t, oneConfig("", `{}`)), newMemory(t, store.Budget{}), nil, &logBuffer{})
	o.NewSource = func(*config.Source, []string, source.Options) (source.Source, error) {
		return &brokenSource{stream{name: "main"}, broken}, nil
	}
	e, err := New(context.Background(), o)
	if err != nil {
		t.Fatal(err)
	}
	if err := run(t, e).wait(); !errors.Is(err, broken) {
		t.Errorf("Run returned %v, want the error of the source", err)
	}

	o.NewSource = func(*config.Source, []string, source.Options) (source.Source, error) { return nil, broken }
	if _, err := New(context.Background(), o); !errors.Is(err, broken) {
		t.Errorf("New returned %v, want the error of the source", err)
	}
}

// TestEngine_sourceFailsInUnit has a source that fails while the loop is in a
// unit after which it takes nothing more: the log tells of the failure, once. The
// source of a batch that is not written has not failed: Run returns that error,
// and the log does not have it.
func TestEngine_sourceFailsInUnit(t *testing.T) {
	full := errors.New("disk is full")
	for _, tt := range []struct {
		name string
		// written is what becomes of the batch in the loop.
		written error
		// fails tells that the source late fails meanwhile.
		fails bool
		stop  bool
	}{
		{"the engine is told to stop", nil, true, true},
		{"the storage fails too", full, true, false},
		{"only the storage fails", full, false, false},
		{"the storage fails at the stop", full, false, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			checkGoroutines(t)
			storage := newProbe(newMemory(t, store.Budget{}))
			held, release := make(chan struct{}), make(chan struct{})
			storage.before = func(int, *store.Batch) error {
				held <- struct{}{}
				<-release
				return tt.written
			}
			log := &logBuffer{}
			o := options(loadConfig(t, sourcesConfig("name: main, topics: [main]", "name: late, topics: [late]")), storage, nil, log)
			fail := make(chan struct{})
			o.NewSource = func(described *config.Source, _ []string, _ source.Options) (source.Source, error) {
				return &scripted{name: described.Name, run: func(ctx context.Context, _ int, out chan<- *source.Batch) error {
					if described.Name == "late" {
						select {
						case <-fail:
							return errors.New("the topic is gone")
						case <-ctx.Done():
							return nil
						}
					}
					_, err := source.NewBatch("main", nil, []event.Record{recordOf("main", 0)}).Deliver(ctx, out)
					return err
				}}, nil
			}
			e, err := New(context.Background(), o)
			if err != nil {
				t.Fatal(err)
			}
			r := run(t, e)
			receive(t, "batch in the storage", held)
			if tt.fails {
				close(fail)
				waitFor(t, "failure of the source", func() bool { return len(e.failures) == 1 })
			}
			if tt.stop {
				r.cancel()
			}
			close(release)
			if err := r.wait(); !errors.Is(err, tt.written) {
				t.Errorf("Run returned %v, want %v", err, tt.written)
			}
			lines := log.lines("a source ended with an error")
			if !tt.fails {
				if len(lines) != 0 {
					t.Errorf("the log has %q, and no source has failed", lines)
				}
				return
			}
			if len(lines) != 1 || !strings.Contains(lines[0], `"source":"late"`) || !strings.Contains(lines[0], "the topic is gone") {
				t.Errorf("the log has %q, want one line about the source late", lines)
			}
		})
	}
}

// TestEngine_fsyncOff has a config that chose speed over a loss of power:
// neither a batch nor a control task flushes the storage.
func TestEngine_fsyncOff(t *testing.T) {
	storage := newProbe(newMemory(t, store.Budget{}))
	log := newRecordLog("main", "t", orderBody(1, "1"))
	r := run(t, newEngine(t, loadConfig(t, "storage: {fsync: false}\n"+oneConfig("", `{}`)), storage, map[string]*recordLog{"main": log}))
	waitPosition(t, storage, log)
	if err := r.engine.SetOverride(context.Background(), "user-orders", Override{ActAt: pointer(1.0)}); err != nil {
		t.Fatal(err)
	}
	r.stop()
	if applies, syncs := storage.counts(); applies != 2 || syncs != 0 {
		t.Errorf("%d writes and %d syncs, want 2 and 0", applies, syncs)
	}
}

// TestEngine_counts goes through everything that is counted.
func TestEngine_counts(t *testing.T) {
	memory := newMemory(t, store.Budget{})
	e := newEngine(t, loadConfig(t, `engine: {workers: 2}
sources:
  - {name: main, type: kafka, brokers: ["127.0.0.1:1"], topics: [t]}
routes:
  - name: orders
    topics: [t]
    when: body.type != nil
    event: {id: =body.id, time: =body.at, type: =body.type, entity: {type: =body.of, id: u1}, attrs: {amount: =body.amount}, links: {shop: =body.shop}}
  - {name: marks, topics: [t], when: body.mark, label: {name: marked, entity: {type: user, id: u1}, value: 1}}
pipelines:
  - name: by-user
    entity_type: user
    model: {train: {every: 0}}
    on: ["orders.*"]
    features:
      - {name: amount_1h, agg: sum, value: e.amount, window: 1h}
      - {name: huge, expr: f.amount_1h / 0}
    rules:
      - {name: broken, when: e.amount.deep}
    policy: {mode: active}
  - {name: by-shop, model: {train: {every: 0}}, key: links.shop, when: e.amount > 1}
`), memory, nil)
	order := func(id, more string) string {
		return fmt.Sprintf(`{"id": %q, "at": "2026-03-14T09:26:53Z", "type": "orders.created", "of": "user", %s}`, id, more)
	}
	log := newRecordLog("main", "t",
		order("1", `"amount": 5, "shop": "north"`),
		order("1", `"amount": 5, "shop": "north"`),
		order("2", `"amount": 5`),
		order("3", `"amount": "much", "shop": "north"`),
		`{"id": "4", "at": "2026-03-14T07:00:00Z", "type": "orders.created", "of": "user", "amount": 5, "shop": "north"}`,
		`{"id": "5", "at": "2026-03-14T09:26:53Z", "type": "visits", "of": "shop", "amount": 0, "shop": "north"}`,
		`{"mark": true}`, `{"mark": true}`, `{}`, `{"type": "orders.created"}`,
	)
	if err := feedAll(e, memory, log, 4); err != nil {
		t.Fatal(err)
	}
	want := Counts{
		// The rest of the counters of a source it keeps by itself.
		Sources: map[string]SourceCounts{"http": {}, "main": {Records: 10}},
		Routes:  map[string]RouteCounts{"orders": {Events: 6}, "marks": {Labels: 2}},
		Pipelines: map[string]PipelineCounts{
			"by-user": {
				Duplicates: 1,
				Features:   map[string]FeatureCounts{"amount_1h": {Late: 1, Skips: 1}, "huge": {NonFinite: 4}},
				RuleErrors: map[string]uint64{"broken": 4},
				Decisions:  map[event.Level]uint64{"none": 4, "flag": 0, "act": 0},
			},
			"by-shop": {
				WhenErrors: 1, Keyless: 1, Duplicates: 1,
				Features: map[string]FeatureCounts{}, RuleErrors: map[string]uint64{},
				Decisions: map[event.Level]uint64{"none": 2, "flag": 0, "act": 0},
			},
		},
		Outputs:      map[string]output.Counts{},
		Unmatched:    1,
		CachedStates: 2,
	}
	got := e.Counts()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("counters\n%+v, want\n%+v", got, want)
	}
	// The copy is the caller's.
	got.Pipelines["by-user"].Decisions["none"] = 100
	got.Sources["main"] = SourceCounts{}
	if again := e.Counts(); !reflect.DeepEqual(again, want) {
		t.Errorf("a change of a copy changes the counters: %+v", again)
	}
}
