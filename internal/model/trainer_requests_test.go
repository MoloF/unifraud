package model

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/store"
)

// slow is a storage whose operations take some time.
type slow struct {
	store.Store
	wait func()
}

func (s slow) Get(ctx context.Context, key []byte) ([]byte, bool, error) {
	s.wait()
	return s.Store.Get(ctx, key)
}

func (s slow) Scan(ctx context.Context, prefix, after []byte, visit func(key, value []byte) (bool, error)) error {
	s.wait()
	return s.Store.Scan(ctx, prefix, after, visit)
}

// attempt is one pass as the trainer made it: it was taken from the queue at begun, had
// what it had to write at made, and was over at ended. made is ended when there was
// nothing to write.
type attempt struct {
	pipeline           string
	begun, made, ended time.Time
}

// TestTrainer_everyRequestIsAnswered sends requests at any time to a trainer whose passes
// take some time in every part of them, with and without a schedule, and with passes that
// end without a result. One pass is under way at a time. A request that found neither its
// pipeline in the queue nor its pass at the reading of the sample gets a pass, and the
// others get none: every pass has a request or a time of its own.
func TestTrainer_everyRequestIsAnswered(t *testing.T) {
	dropped, atTheEnd, scheduled, failed := 0, 0, 0, 0
	for seed := range uint64(200) {
		synctest.Test(t, func(t *testing.T) {
			random := rand.New(rand.NewPCG(seed, 7))
			var mu sync.Mutex
			// Two things never happen at one moment: every wait has its own nanoseconds.
			wait := func(limit time.Duration) time.Duration {
				mu.Lock()
				defer mu.Unlock()
				return time.Duration(random.Int64N(int64(limit))) + 1
			}
			var attempts []attempt
			under := 0
			over := func(at *attempt) {
				under--
				at.ended = time.Now()
			}
			options := Options{
				Store: slow{store.NewMemory(store.Budget{}, time.Now), func() { time.Sleep(wait(3 * time.Second)) }},
				Log:   slog.New(slog.DiscardHandler), Now: time.Now, MaxBundle: MaxBundle,
			}
			trainer := NewTrainer(TrainerOptions{
				Options: options,
				Begin: func(_ context.Context, pipeline string) (Job, error) {
					if under++; under > 1 {
						t.Errorf("seed %d: %d passes are under way", seed, under)
					}
					attempts = append(attempts, attempt{pipeline: pipeline, begun: time.Now()})
					time.Sleep(wait(2 * time.Second))
					if wait(100) <= 10 {
						over(&attempts[len(attempts)-1])
						return Job{}, errors.New("no such luck")
					}
					return Job{Pipeline: Pipeline{Name: pipeline, Features: []string{"orders_1h"}, SchemaHash: hashA,
						Model: config.Model{Algo: config.AlgoAuto, Train: config.Train{MinSamples: 1, Reservoir: 10}}}}, nil
				},
				Finish: func(_ context.Context, _ string, pass Pass) (*LastTrain, error) {
					at := &attempts[len(attempts)-1]
					at.made = time.Now()
					time.Sleep(wait(4 * time.Second))
					over(at)
					if wait(100) <= 10 {
						return nil, errors.New("no such luck")
					}
					return &LastTrain{Status: pass.Status, Reason: pass.Reason, At: time.Now()}, nil
				},
			})
			names := []string{"a", "b", "c"}
			every := map[string]time.Duration{"b": 40 * time.Second}
			trainer.Follow([]Plan{plan("a", 0, time.Time{}), plan("b", every["b"], time.Now()), plan("c", 0, time.Time{})})
			began := time.Now()
			ctx, stop := context.WithCancel(t.Context())
			ends := make(chan struct{})
			go func() { defer close(ends); trainer.Run(ctx) }()

			requests := map[string][]time.Time{}
			for range 60 {
				time.Sleep(wait(4 * time.Second))
				name := names[wait(3)-1]
				requests[name] = append(requests[name], time.Now())
				if err := trainer.Request(name); err != nil {
					t.Error(err)
				}
			}
			// The queue has three pipelines at most, so all of it is over by then. After that
			// only the schedule makes passes.
			lastRequest := time.Now()
			time.Sleep(10 * time.Minute)
			synctest.Wait()
			stop()
			<-ends
			for i := range attempts {
				if attempts[i].made.IsZero() {
					attempts[i].made = attempts[i].ended
				}
			}
			for _, name := range names {
				var own []attempt
				for _, at := range attempts {
					if at.pipeline == name && !at.ended.IsZero() {
						own = append(own, at)
					}
				}
				// due is when the schedule asks for the next pass.
				due := began.Add(every[name])
				asked := requests[name]
				// Behind the model of a pass the requests are for the next one.
				from := began
				for _, at := range own {
					first := slices.IndexFunc(asked, func(r time.Time) bool { return !r.Before(from) && !r.After(at.begun) })
					switch {
					case first >= 0:
						if from != began && asked[first].Before(due.Add(-every[name])) {
							atTheEnd++
						}
					case every[name] > 0 && !due.After(at.begun):
						scheduled++
					default:
						t.Errorf("seed %d: nobody has asked for the pass of %s at %v", seed, name, at.begun.Sub(began))
					}
					from = at.made
					due = at.ended.Add(every[name])
				}
				for _, r := range asked {
					i, _ := slices.BinarySearchFunc(own, r, func(at attempt, r time.Time) int { return cmp.Compare(at.begun.UnixNano(), r.UnixNano()) })
					// own[i] is the first pass that has begun after the request.
					switch {
					case i > 0 && r.Before(own[i-1].made):
						dropped++
					case i == len(own):
						t.Errorf("seed %d: the request for %s at %v got no pass", seed, name, r.Sub(began))
					case own[i].begun.Sub(r) > time.Minute:
						t.Errorf("seed %d: the request for %s at %v waited %v", seed, name, r.Sub(began), own[i].begun.Sub(r))
					}
				}
				if last := own[len(own)-1]; every[name] == 0 && last.begun.Sub(lastRequest) > time.Minute {
					t.Errorf("seed %d: %s is trained at %v, and the last request was at %v", seed, name, last.begun.Sub(began), lastRequest.Sub(began))
				}
			}
			for _, at := range attempts {
				if at.made == at.ended {
					failed++
				}
			}
		})
	}
	t.Logf("%d requests during a pass, %d passes asked for at the end of another, %d by the schedule, %d without a result", dropped, atTheEnd, scheduled, failed)
	if dropped < 100 || atTheEnd < 100 || scheduled < 100 || failed < 100 {
		t.Error("the test checks too little")
	}
}
