package engine

import (
	"math/rand/v2"
	"testing"

	"github.com/MoloF/unifraud/internal/store"
)

// TestLoop_workers runs random streams with one worker and with eight, in one
// chunk and in many: the storage ends with the same bytes.
func TestLoop_workers(t *testing.T) {
	seed := rand.Uint64()
	t.Logf("seed %d", seed)
	random := rand.New(rand.NewPCG(seed, 0))
	for range 3 {
		log := newRecordLog("main", "t", randomBodies(random, 400)...)
		var want map[string]string
		for _, tt := range []struct {
			workers, size int
			budget        store.Budget
		}{
			{1, 400, store.Budget{}},
			{8, 400, store.Budget{}},
			{8, 150, store.Budget{Ops: 40}},
			{1, 7, store.Budget{Bytes: 5000}},
		} {
			memory := newMemory(t, tt.budget)
			if err := feedAll(newEngine(t, loadConfig(t, ordersConfig(tt.workers, tt.size)), memory, nil), memory, log, tt.size); err != nil {
				t.Fatalf("%d workers: %v", tt.workers, err)
			}
			got := dump(t, memory)
			if want == nil {
				want = got
				// The stream must give something of every kind the
				// loop writes.
				for _, prefix := range []string{store.PrefixState, store.PrefixOffset, store.PrefixDLQ, store.PrefixDecision, store.PrefixDecisionIndex, store.PrefixHours} {
					if len(scan(t, memory, store.KeyPrefix(prefix))) == 0 {
						t.Fatalf("the stream gives nothing under %s/", prefix)
					}
				}
				continue
			}
			checkDump(t, got, want)
			if t.Failed() {
				t.Fatalf("%d workers, batches of %d records differ from one worker", tt.workers, tt.size)
			}
		}
	}
}
