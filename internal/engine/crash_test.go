package engine

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/MoloF/unifraud/internal/store"
)

// errKilled stands for the death of the process.
var errKilled = errors.New("killed")

// TestLoop_crash kills the loop at every write of a stream, in front of the
// write, between the chunks of a batch and behind a write whose batch is not
// acknowledged, and starts another one on the same storage. Whatever the place,
// the storage ends with the same bytes as without a death. The pipelines score by
// two models each, and the slots of their samples are taken many times over.
func TestLoop_crash(t *testing.T) {
	const size = 12
	log := newRecordLog("main", "t", randomBodies(rand.New(rand.NewPCG(1, 1)), 60)...)
	models := ordersModels(t)
	storages := []struct {
		name string
		open func(t *testing.T) store.Store
	}{
		{"memory", func(t *testing.T) store.Store { return withModels(t, newMemory(t, store.Budget{}), models) }},
		{"disk", func(t *testing.T) store.Store { return withModels(t, newDisk(t), models) }},
	}
	budgets := []struct {
		name    string
		workers int
		budget  store.Budget
	}{
		{"one chunk", 4, store.Budget{}},
		// A chunk of a few records.
		{"chunks", 4, store.Budget{Ops: 12}},
		{"chunks, 1 worker", 1, store.Budget{Ops: 12}},
		{"chunks, 8 workers", 8, store.Budget{Ops: 12}},
	}
	var first map[string]string
	for _, storage := range storages {
		for _, limit := range budgets {
			t.Run(storage.name+"/"+limit.name, func(t *testing.T) {
				cfg := loadConfig(t, sampledConfig(limit.workers, size))
				whole := newProbe(storage.open(t))
				whole.budget = limit.budget
				if err := feedAll(newEngine(t, cfg, whole, nil), whole, log, size); err != nil {
					t.Fatalf("the loop without a death: %v", err)
				}
				want := dump(t, whole)
				if first == nil {
					first = want
					checkModelsAtWork(t, want)
				}
				checkDump(t, want, first)
				applies, syncs := whole.counts()
				batches := (len(log.records) + size - 1) / size
				if syncs != batches {
					t.Errorf("%d syncs for %d batches", syncs, batches)
				}
				if limit.budget.Ops > 0 && applies < 2*batches {
					t.Fatalf("%d writes for %d batches: no batch is in chunks", applies, batches)
				}
				// Where a wave ends depends on the workers, and so does the
				// number of writes: the deaths go on until a stream ends
				// before its turn comes.
				for number, died := 1, true; died && !t.Failed(); number++ {
					for _, written := range []bool{false, true} {
						t.Run(fmt.Sprintf("write %d, done %t", number, written), func(t *testing.T) {
							killed := newProbe(storage.open(t))
							killed.budget = limit.budget
							kill := func(at int) error {
								if at == number {
									return errKilled
								}
								return nil
							}
							if written {
								killed.after = kill
							} else {
								killed.before = func(at int, _ *store.Batch) error { return kill(at) }
							}
							err := feedAll(newEngine(t, cfg, killed, nil), killed, log, size)
							if made, _ := killed.counts(); err == nil && made < number {
								died = false
							} else if !errors.Is(err, errKilled) {
								t.Fatalf("the loop returned %v, want its death", err)
							}
							killed.before, killed.after = nil, nil
							if err := feedAll(newEngine(t, cfg, killed, nil), killed, log, size); err != nil {
								t.Fatalf("the loop after the death: %v", err)
							}
							checkDump(t, dump(t, killed), want)
						})
					}
				}
			})
		}
	}
}
