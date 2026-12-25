package engine

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/model"
	"github.com/MoloF/unifraud/internal/store"
)

// The tests here end the engine, by a stop or by a storage that fails, while its models
// change. Everything has a limit of time: the end of Run, and the answer to everybody who
// has asked for something and would wait for ever.

// checkEnd waits for the end of Run and makes sure that nobody uses the storage after it.
func checkEnd(t testing.TB, r *running, storage *tap) error {
	t.Helper()
	err := r.wait()
	storage.set(func(operation, key string) error {
		t.Errorf("%s %s after the end of Run", operation, key)
		return nil
	})
	return err
}

// TestEngine_stopAnywhereInChange stops the engine at one operation of the storage after
// another under a change that reads bundles, of external models too. The change is made as
// a whole and the one who asked hears of that, or nothing is made and he hears of the stop.
func TestEngine_stopAnywhereInChange(t *testing.T) {
	const noSource = "sources:\n  - {name: main, type: kafka, brokers: [\"127.0.0.1:1\"], topics: [t]}\n"
	more := loadConfig(t, strings.Replace(modelConfig(`{max_challengers: 2, train: {every: 0}}`), noSource, "", 1))
	other := loadConfig(t, strings.Replace(strings.Replace(modelConfig(`{max_challengers: 2, train: {every: 0}}`), noSource, "", 1),
		"orders_1h, agg: count, window: 1h", "orders_2h, agg: count, window: 2h", 1))
	type change struct {
		name string
		run  func(ctx context.Context, e *Engine, address string) error
		// next is the config after the change, nil for the one before it.
		next *config.Config
		want []string
	}
	changes := []change{
		{"upload", func(ctx context.Context, e *Engine, address string) error {
			_, err := e.RegisterModel(ctx, "user-orders", remoteFile(t, described(e), "v4", address, 1))
			return err
		}, nil, []string{"v1 champion", "v4 challenger"}},
		{"more challengers", func(ctx context.Context, e *Engine, _ string) error { return e.Reload(ctx, more) },
			more, []string{"v1 champion", "v2 challenger", "v3 challenger"}},
		{"other features", func(ctx context.Context, e *Engine, _ string) error { return e.Reload(ctx, other) },
			other, []string{"v1 champion schema_mismatch", "v2 challenger schema_mismatch", "v3 challenger schema_mismatch"}},
	}
	for _, tt := range leaving {
		changes = append(changes, change{tt.name, func(ctx context.Context, e *Engine, _ string) error { return tt.run(ctx, e) }, nil, tt.want})
	}
	for _, tt := range changes {
		t.Run(tt.name, func(t *testing.T) {
			checkGoroutines(t)
			service, seen := newScoring(t, answerOf(1))
			whole, nothing := 0, 0
			everyOperation(t, 2, func(number int) (going bool) {
				storage := &tap{Store: newMemory(t, store.Budget{})}
				r, cfg := lowered(t, storage, service.URL)
				before := dump(t, storage.Store)
				var made atomic.Int64
				storage.set(func(operation, _ string) error {
					if made.Add(1) == int64(number) {
						r.cancel()
						if operation == "get" {
							// Beside the loop the reading goes on after its end. The loop itself
							// reads too, and then its end must wait.
							select {
							case <-r.engine.stopped:
							case <-time.After(20 * time.Millisecond):
							}
						}
					}
					return nil
				})
				answer := make(chan error, 1)
				go func() { answer <- tt.run(context.Background(), r.engine, service.URL) }()
				err := receive(t, "answer", answer)
				going = made.Load() >= int64(number)
				if !going {
					r.cancel()
				}
				if err := checkEnd(t, r, storage); err != nil {
					t.Errorf("operation %d: Run returned %v", number, err)
				}
				switch {
				case err == nil:
					whole++
					if tt.next != nil {
						cfg = tt.next
					}
					checkSet(t, newEngine(t, cfg, storage.Store, nil), tt.want...)
				case errors.Is(err, errStopped):
					nothing++
					checkDump(t, dump(t, storage.Store), before)
					checkSet(t, newEngine(t, cfg, storage.Store, nil), "v1 champion", "v3 challenger")
				default:
					t.Errorf("operation %d: the change returned %v", number, err)
				}
				return going
			})
			if whole == 0 || nothing == 0 {
				t.Errorf("%d changes are made and %d are not, want both", whole, nothing)
			}
			waitFor(t, "end of the connections", func() bool { open, _ := seen.now(); return open == 0 })
		})
	}
}

// endsUnderLoad is how many times TestEngine_endsUnderLoad ends an engine.
const endsUnderLoad = 45

// TestEngine_endsUnderLoad has everything at once, events, uploads, new roles, new configs
// and passes, and ends the engine at an operation of the storage nobody has chosen: by a
// stop, by one operation that fails, or by a storage that is gone for good. Run ends in
// time, everybody has an answer, nothing is left in memory, and the next engine goes on
// with whole versions, counters that agree with the decisions, and every event once.
func TestEngine_endsUnderLoad(t *testing.T) {
	broken := errors.New("disk is full")
	service, seen := newScoring(t, answerOf(1))
	configOf := func(challengers int, replace ...string) *config.Config {
		section := strings.Replace(tiny, "{", fmt.Sprintf("{max_challengers: %d, max_archived: 2, ", challengers), 1)
		return loadConfig(t, strings.NewReplacer(replace...).Replace(modelConfig(section, everyOrder)))
	}
	configs := []*config.Config{
		configOf(3), configOf(1), configOf(2), configOf(1), configOf(0),
		configOf(2, "orders_1h, agg: count, window: 1h", "orders_2h, agg: count, window: 2h"),
		configOf(2, "{max_challengers", "{algo: none, max_challengers"),
	}
	ended, ends := map[string]int{}, []string{"a stop", "a failure", "a broken storage"}
	for round := range endsUnderLoad {
		how := ends[round%len(ends)]
		t.Run(fmt.Sprintf("%d, %s", round, how), func(t *testing.T) {
			checkGoroutines(t)
			random := rand.New(rand.NewPCG(uint64(round), 1))
			storage := &tap{Store: newMemory(t, store.Budget{})}
			log := newRecordLog("main", "t", manyEvents(0, 60)...)
			logs := map[string]*recordLog{"main": log}
			now := ticking()
			r := run(t, newTicking(t, configs[0], storage, logs, now))
			e, p := r.engine, described(r.engine)
			waitPosition(t, storage.Store, log)

			var made atomic.Int64
			came, at := make(chan struct{}), int64(1+random.IntN(400))
			var where atomic.Value
			storage.set(func(operation, key string) error {
				number := made.Add(1)
				if number == at {
					where.Store(operation + " " + key)
					defer close(came)
				}
				switch {
				case number == at && how == "a stop":
					r.cancel()
				case number == at && how == "a failure", number >= at && how == "a broken storage":
					return fmt.Errorf("%s: %w", operation, broken)
				}
				return nil
			})
			// Nobody of them has a limit of time: the engine must answer.
			var works sync.WaitGroup
			var last atomic.Int64
			for who, work := range []func(random *rand.Rand, i int) error{
				func(_ *rand.Rand, i int) error {
					_, err := e.RegisterModel(context.Background(), "user-orders", remoteFile(t, p, fmt.Sprintf("r%d", i), service.URL, 1))
					last.Store(int64(i))
					return err
				},
				func(_ *rand.Rand, i int) error {
					_, err := e.RegisterModel(context.Background(), "user-orders", fileOf(fmt.Sprintf("v%d", i)).bundle(t, p))
					return err
				},
				func(random *rand.Rand, _ int) error {
					return e.PromoteModel(context.Background(), "user-orders", fmt.Sprintf("%c%d", "rv"[random.IntN(2)], max(0, int(last.Load())-random.IntN(3))))
				},
				func(random *rand.Rand, _ int) error {
					return e.ArchiveModel(context.Background(), "user-orders", fmt.Sprintf("%c%d", "rv"[random.IntN(2)], max(0, int(last.Load())-random.IntN(3))))
				},
				func(*rand.Rand, int) error { return e.RollbackModel(context.Background(), "user-orders") },
				func(random *rand.Rand, _ int) error {
					return e.Reload(context.Background(), configs[random.IntN(len(configs))])
				},
				func(*rand.Rand, int) error { return e.TrainModel("user-orders") },
				func(_ *rand.Rand, i int) error { log.add(manyEvents(60+i*3, 3)...); return nil },
			} {
				own := rand.New(rand.NewPCG(uint64(round), uint64(who+2)))
				works.Go(func() {
					for i := 0; ; i++ {
						err := work(own, i)
						if errors.Is(err, errStopped) || errors.Is(err, broken) {
							return
						}
						// The last two have no answer that tells of the end.
						select {
						case <-e.stopped:
							if who >= 6 {
								return
							}
						default:
						}
						if who >= 6 {
							time.Sleep(200 * time.Microsecond)
						}
					}
				})
			}
			receive(t, "operation of the storage to end at", came)
			if how == "a failure" {
				// A pass whose reading fails ends as failed, and the engine works on.
				select {
				case <-r.done:
				case <-time.After(100 * time.Millisecond):
					r.cancel()
				}
			}
			err := checkEnd(t, r, storage)
			if err != nil && (how == "a stop" || !errors.Is(err, broken)) {
				t.Errorf("Run returned %v", err)
			}
			// Whoever is late asks an engine that is over.
			answered := make(chan struct{})
			go func() { works.Wait(); close(answered) }()
			receive(t, "answer to everybody", answered)
			waitFor(t, "end of the connections", func() bool { open, _ := seen.now(); return open == 0 })
			ended[fmt.Sprintf("%s, error %t", how, err != nil)]++

			storage.set(nil)
			next := run(t, newTicking(t, configs[0], storage, logs, now))
			waitPosition(t, storage.Store, log)
			next.stop()
			decisions := decisionsBy(t, storage.Store)
			if len(decisions) != len(log.records) {
				t.Errorf("%d events are decided, want %d", len(decisions), len(log.records))
			}
			scores := map[string]int64{}
			for _, d := range decisions {
				for _, m := range d.Models {
					if m.Score != nil {
						scores[m.Version]++
					}
				}
			}
			var roles []string
			for _, v := range registryIn(t, storage.Store).Versions {
				roles = append(roles, v.Version+" "+v.Role)
				if v.Scored != scores[v.Version] {
					t.Errorf("%s has scored %d, and the decisions have %d scores of it", v.Version, v.Scored, scores[v.Version])
				}
			}
			checkVersions(t, storage.Store, roles...)
			if got := setOf(next.engine); slices.ContainsFunc(got.Members, func(m model.Member) bool { return m.LoadError != "" }) {
				t.Errorf("the set of the next engine is %+v", got.Members)
			}
			if t.Failed() {
				t.Logf("ended at %d: %v", at, where.Load())
			}
		})
	}
	t.Logf("%v", ended)
	if ended["a stop, error false"] == 0 || ended["a failure, error true"] == 0 || ended["a broken storage, error true"] == 0 {
		t.Errorf("the engines ended by %v; the test checks too little", ended)
	}
}

// TestEngine_manyRequests has many clients who ask for a pass again and again while passes
// begin and end. When they are gone the engine makes the pass that is still asked for and
// no other one, and then a request makes one pass.
func TestEngine_manyRequests(t *testing.T) {
	checkGoroutines(t)
	storage := newMemory(t, store.Budget{})
	log := newRecordLog("main", "t", manyEvents(0, 60)...)
	r := run(t, newTicking(t, loadConfig(t, modelConfig(tiny)), storage, map[string]*recordLog{"main": log}, ticking()))
	waitPosition(t, storage, log)
	passes := func() uint64 {
		c := r.engine.Counts().Pipelines["user-orders"].Trainings
		return c.Done + c.Failed + c.Skipped
	}
	var clients sync.WaitGroup
	for range 8 {
		clients.Go(func() {
			for passes() < 40 {
				if err := r.engine.TrainModel("user-orders"); err != nil {
					t.Error(err)
				}
			}
		})
	}
	clients.Wait()
	// One pass may be under way, and another one in the queue.
	asked, settled := passes(), uint64(0)
	waitFor(t, "end of the passes", func() bool {
		waitIdle(t)
		before := passes()
		time.Sleep(50 * time.Millisecond)
		waitIdle(t)
		settled = passes()
		return settled == before
	})
	if settled > asked+2 {
		t.Errorf("%d passes are made after the last request, want 2 at most", settled-asked)
	}
	time.Sleep(50 * time.Millisecond)
	if now := passes(); now != settled {
		t.Errorf("%d passes are made that nobody has asked for", now-settled)
	}
	before := setOf(r.engine).LastTrain
	if err := r.engine.TrainModel("user-orders"); err != nil {
		t.Fatal(err)
	}
	waitTrained(t, r.engine, before)
	if now := passes(); now != settled+1 {
		t.Errorf("one request made %d passes", now-settled)
	}
	checkWhole(t, r.engine, storage)
	r.stop()
}
