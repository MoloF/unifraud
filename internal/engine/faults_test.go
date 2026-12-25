package engine

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/rule"
	"github.com/MoloF/unifraud/internal/source"
	"github.com/MoloF/unifraud/internal/store"
)

// numbered is a storage whose operations are numbered through. The workers read
// it at once.
type numbered struct {
	store.Store
	// kind is the name of the operations that have numbers; the others are
	// left alone. When it is empty, all of them have.
	kind string

	mu    sync.Mutex
	calls int
	// at is called in front of every operation with its number, from 1, and
	// its name; an error is returned instead of the operation.
	at func(number int, operation string) error
}

func (n *numbered) next(operation string) error {
	if n.kind != "" && n.kind != operation {
		return nil
	}
	n.mu.Lock()
	n.calls++
	number, at := n.calls, n.at
	n.mu.Unlock()
	if at == nil {
		return nil
	}
	return at(number, operation)
}

// set changes what happens at the operations and counts them from 1 again.
func (n *numbered) set(at func(number int, operation string) error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.calls, n.at = 0, at
}

func (n *numbered) made() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.calls
}

func (n *numbered) Get(ctx context.Context, key []byte) ([]byte, bool, error) {
	if err := n.next("get"); err != nil {
		return nil, false, err
	}
	return n.Store.Get(ctx, key)
}

func (n *numbered) Apply(ctx context.Context, b *store.Batch) error {
	if err := n.next("apply"); err != nil {
		return err
	}
	return n.Store.Apply(ctx, b)
}

func (n *numbered) Sync(ctx context.Context) error {
	if err := n.next("sync"); err != nil {
		return err
	}
	return n.Store.Sync(ctx)
}

// faultStream is a stream whose batches go in many chunks and whose states
// leave the cache, so that the storage is asked in the middle of batches too.
func faultStream(t *testing.T, workers int) (*config.Config, store.Budget, *recordLog) {
	t.Helper()
	cfg := loadConfig(t, "storage: {cache_entities: 2}\n"+ordersConfig(workers, 8))
	return cfg, store.Budget{Ops: 12}, newRecordLog("main", "t", randomBodies(rand.New(rand.NewPCG(7, 7)), 24)...)
}

// cleanRun gives what the storage holds after a stream without a fault, and
// how many operations of a kind are to be tried. Where a wave ends depends on
// the workers, and so does the number of operations: a few more are tried than
// one run has.
func cleanRun(t *testing.T, cfg *config.Config, budget store.Budget, log *recordLog, kind string) (want map[string]string, tries int) {
	t.Helper()
	storage := &numbered{Store: newMemory(t, budget), kind: kind}
	r := run(t, newEngine(t, cfg, storage, map[string]*recordLog{"main": log}))
	waitPosition(t, storage.Store, log)
	r.stop()
	return dump(t, storage), storage.made() + 5
}

// TestEngine_storageFailsAnywhere fails one operation of the storage after
// another, reads and writes alike, from the start of the engine to the last
// record. The storage takes everything after the failure, and still the engine
// ends with the error, and the next one comes to the same bytes as a run
// without a failure.
func TestEngine_storageFailsAnywhere(t *testing.T) {
	checkGoroutines(t)
	// With several workers the reads and the writes change places from run to
	// run, so every kind has numbers of its own: none of its operations is
	// passed over then.
	for _, tt := range []struct {
		kind string
		// least is how many failures there are at the least in any run.
		least int
	}{
		{"get", 10}, {"apply", 4}, {"sync", 3},
	} {
		for _, workers := range []int{1, 3} {
			t.Run(fmt.Sprintf("%s_%d_workers", tt.kind, workers), func(t *testing.T) {
				if failures := failAnywhere(t, tt.kind, workers); failures < tt.least {
					t.Errorf("%d failures; the test checks too little", failures)
				}
			})
		}
	}
}

// failAnywhere fails the operations of a kind and returns how many failed.
func failAnywhere(t *testing.T, kind string, workers int) int {
	broken := errors.New("disk is full")
	cfg, budget, log := faultStream(t, workers)
	logs := map[string]*recordLog{"main": log}
	want, tries := cleanRun(t, cfg, budget, log, kind)
	failures := 0
	for number := 1; number <= tries; number++ {
		storage := &numbered{Store: newMemory(t, budget), kind: kind}
		storage.set(func(at int, _ string) error {
			if at == number {
				return broken
			}
			return nil
		})
		e, err := New(context.Background(), options(cfg, storage, logs, &logBuffer{}))
		if err == nil {
			r := run(t, e)
			waitFor(t, "end of the stream or of the engine", func() bool {
				select {
				case <-r.done:
					return true
				default:
					// The reads of the test are not the engine's.
					return position(t, storage.Store, log) == int64(len(log.records)) && storage.made() < number
				}
			})
			r.cancel()
			err = r.wait()
		}
		if storage.made() < number {
			if err != nil {
				t.Fatalf("a run without a failure returned %v", err)
			}
			continue
		}
		failures++
		if !errors.Is(err, broken) {
			t.Fatalf("operation %d: the engine returned %v, want the error of the storage", number, err)
		}
		storage.set(nil)
		r := run(t, newEngine(t, cfg, storage, logs))
		waitPosition(t, storage.Store, log)
		r.stop()
		checkDump(t, dump(t, storage), want)
		if t.Failed() {
			t.Fatalf("operation %d: the next engine comes to another end", number)
		}
	}
	return failures
}

// TestEngine_stopAnywhere stops the engine inside of one operation of the
// storage after another: it always ends without an error and without a
// goroutine, and the next one goes on to the same bytes as a run in one piece.
func TestEngine_stopAnywhere(t *testing.T) {
	checkGoroutines(t)
	cfg, budget, log := faultStream(t, 2)
	logs := map[string]*recordLog{"main": log}
	want, tries := cleanRun(t, cfg, budget, log, "")
	stops := 0
	for number := 1; number <= tries; number++ {
		storage := &numbered{Store: newMemory(t, budget)}
		e := newEngine(t, cfg, storage, logs)
		ctx, cancel := context.WithCancel(context.Background())
		storage.set(func(at int, _ string) error {
			if at == number {
				cancel()
			}
			return nil
		})
		done := make(chan error, 1)
		go func() { done <- e.Run(ctx) }()
		waitFor(t, "end of the stream or a stop", func() bool {
			return ctx.Err() != nil || position(t, storage.Store, log) == int64(len(log.records)) && storage.made() < number
		})
		stopped := ctx.Err() != nil
		cancel()
		if err := receive(t, "end of the engine", done); err != nil {
			t.Fatalf("a stop in the operation %d: the engine returned %v", number, err)
		}
		if !stopped {
			continue
		}
		stops++
		storage.set(nil)
		r := run(t, newEngine(t, cfg, storage, logs))
		waitPosition(t, storage.Store, log)
		r.stop()
		checkDump(t, dump(t, storage), want)
		if t.Failed() {
			t.Fatalf("a stop in the operation %d: the next engine comes to another end", number)
		}
	}
	if stops < 20 {
		t.Errorf("%d stops; the test checks too little", stops)
	}
}

// TestEngine_ackAfterSync has a storage that takes the records and cannot make
// them last: neither a source nor a client of HTTP may hear that they are
// written.
func TestEngine_ackAfterSync(t *testing.T) {
	checkGoroutines(t)
	broken := errors.New("no sync")
	setUp := func(t *testing.T) (*running, *probe) {
		storage := newProbe(newMemory(t, store.Budget{}))
		storage.onSync = func() error { return broken }
		return run(t, newEngine(t, loadConfig(t, oneConfig("", `{}`)), storage, nil)), storage
	}
	t.Run("source", func(t *testing.T) {
		r, _ := setUp(t)
		records, _ := newRecordLog("other", "t", orderBody(1, "1")).from(0, 1)
		if _, err := source.NewBatch("other", nil, records).Deliver(context.Background(), r.engine.batches); err == nil || !strings.Contains(err.Error(), broken.Error()) {
			t.Errorf("the source got the error %v, want the one of the storage", err)
		}
		if err := r.wait(); !errors.Is(err, broken) {
			t.Errorf("Run returned %v, want the error of the storage", err)
		}
	})
	t.Run("client", func(t *testing.T) {
		r, storage := setUp(t)
		status, body, err := post(serve(t, r.engine), "t?sync=1", orderBody(1, "1"))
		if err != nil || status != http.StatusServiceUnavailable {
			t.Errorf("answer %d %s, error %v; want 503", status, body, err)
		}
		if err := r.wait(); !errors.Is(err, broken) {
			t.Errorf("Run returned %v, want the error of the storage", err)
		}
		if applies, _ := storage.counts(); applies != 1 {
			t.Errorf("%d writes, want 1: the test checks nothing", applies)
		}
	})
}

// TestEngine_taskFailsAnywhere fails one operation of the storage after another
// under every control task, reads and writes alike: the one who asked always
// gets an answer, the engine ends with the error, and the storage is right for
// the next one.
func TestEngine_taskFailsAnywhere(t *testing.T) {
	checkGoroutines(t)
	broken := errors.New("disk is full")
	first := loadConfig(t, sourcesConfig())
	second := loadConfig(t, sourcesConfig()+"  - {name: others, model: {train: {every: 0}}, entity_type: user}\n")
	tasks := []struct {
		name string
		run  func(e *Engine) error
	}{
		{"overlay", func(e *Engine) error {
			_, err := e.SetOverlay(context.Background(), "user-orders", rule.Overlay{Added: []rule.Rule{{Name: "a", When: "true"}}})
			return err
		}},
		{"override", func(e *Engine) error {
			return e.SetOverride(context.Background(), "user-orders", Override{ActAt: pointer(1.0)})
		}},
		{"reload with a new pipeline", func(e *Engine) error { return e.Reload(context.Background(), second) }},
	}
	for _, tt := range tasks {
		t.Run(tt.name, func(t *testing.T) {
			failures := 0
			for number := 1; !t.Failed(); number++ {
				storage := &numbered{Store: newMemory(t, store.Budget{})}
				e := newEngine(t, first, storage, nil)
				r := run(t, e)
				storage.set(func(at int, _ string) error {
					if at == number {
						return broken
					}
					return nil
				})
				err := tt.run(e)
				made := storage.made()
				storage.set(nil)
				if made < number {
					if err != nil {
						t.Fatalf("a task without a failure returned %v", err)
					}
					r.stop()
					break
				}
				failures++
				if err == nil || !strings.Contains(err.Error(), broken.Error()) {
					t.Fatalf("operation %d: the task returned %v, want the error of the storage", number, err)
				}
				// A read that fails ends the engine as a write does: the
				// loop works with a storage it can trust, or not at all.
				if err := r.wait(); !errors.Is(err, broken) {
					t.Fatalf("operation %d: Run returned %v, want the error of the storage", number, err)
				}
				next := run(t, newEngine(t, second, storage, nil))
				if err := tt.run(next.engine); err != nil {
					t.Fatalf("operation %d: the task at the next engine: %v", number, err)
				}
				next.stop()
			}
			if failures == 0 {
				t.Error("the task has no operation of the storage")
			}
		})
	}
}
