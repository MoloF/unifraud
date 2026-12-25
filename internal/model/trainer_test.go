package model

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/store"
)

// yard is a trainer whose passes the test sees and holds. The pipelines have no samples,
// so a pass is over as soon as it is let go.
type yard struct {
	// features are the ones of the pipelines.
	features []string
	t        *testing.T
	trainer  *Trainer
	log      *logBuffer
	// held is what a pass waits for at its beginning, nil for no wait.
	held chan struct{}
	// refuse is the error of Begin and drop the one of Finish.
	refuse, drop error
	// ending is called by Finish, when it is not nil.
	ending func()

	mu sync.Mutex
	// begun are the passes with the time since the start of the test.
	begun    []string
	finished int

	stop context.CancelFunc
	over chan struct{}
}

func newYard(t *testing.T) *yard {
	y := &yard{t: t, log: &logBuffer{}, over: make(chan struct{})}
	began := time.Now()
	y.trainer = NewTrainer(TrainerOptions{
		Options: Options{
			Store: store.NewMemory(store.Budget{}, time.Now), Log: slog.New(slog.NewJSONHandler(y.log, nil)), Now: time.Now, MaxBundle: MaxBundle,
		},
		Begin: func(ctx context.Context, pipeline string) (Job, error) {
			y.mu.Lock()
			y.begun = append(y.begun, fmt.Sprintf("%s at %v", pipeline, time.Since(began)))
			y.mu.Unlock()
			if y.held != nil {
				select {
				case <-y.held:
				case <-ctx.Done():
					return Job{}, ctx.Err()
				}
			}
			return Job{Pipeline: Pipeline{Name: pipeline, Features: y.features, Model: config.Model{Algo: config.AlgoAuto, Train: config.Train{MinSamples: 1, Reservoir: 1}}}}, y.refuse
		},
		Finish: func(_ context.Context, _ string, pass Pass) (*LastTrain, error) {
			if y.ending != nil {
				y.ending()
			}
			y.mu.Lock()
			defer y.mu.Unlock()
			y.finished++
			return &LastTrain{Status: pass.Status, Reason: pass.Reason, At: time.Now()}, y.drop
		},
	})
	return y
}

// run starts the trainer. The caller defers end.
func (y *yard) run() {
	ctx, stop := context.WithCancel(y.t.Context())
	y.stop = stop
	go func() {
		defer close(y.over)
		y.trainer.Run(ctx)
	}()
}

func (y *yard) end() {
	y.stop()
	<-y.over
}

// after lets so much time pass and compares the passes that have begun.
func (y *yard) after(wait time.Duration, want ...string) {
	y.t.Helper()
	time.Sleep(wait)
	synctest.Wait()
	if begun, _ := y.counts(); !slices.Equal(begun, want) {
		y.t.Errorf("the passes are %v, want %v", begun, want)
	}
}

func (y *yard) counts() (begun []string, finished int) {
	y.mu.Lock()
	defer y.mu.Unlock()
	return slices.Clone(y.begun), y.finished
}

func plan(pipeline string, every time.Duration, last time.Time) Plan {
	return Plan{Pipeline: pipeline, Algo: config.AlgoAuto, Every: every, Last: last}
}

func TestTrainer_schedule(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		y := newYard(t)
		now := time.Now()
		y.trainer.Follow([]Plan{
			// The first one has never been trained, the second was, before the start of the
			// process, and the third is long overdue.
			plan("a", time.Hour, time.Time{}),
			plan("b", time.Hour, now.Add(-20*time.Minute)),
			plan("c", 24*time.Hour, now.Add(-1000*time.Hour)),
			plan("d", 0, time.Time{}),
			{Pipeline: "e", Algo: config.AlgoRemote, Every: time.Hour},
			{Pipeline: "f", Algo: config.AlgoNone, Every: time.Hour},
		})
		y.run()
		defer y.end()
		y.after(0, "a at 0s", "c at 0s")
		y.after(39*time.Minute, "a at 0s", "c at 0s")
		y.after(2*time.Minute, "a at 0s", "c at 0s", "b at 40m0s")
		y.after(2*time.Hour, "a at 0s", "c at 0s", "b at 40m0s", "a at 1h0m0s", "b at 1h40m0s", "a at 2h0m0s", "b at 2h40m0s")
		begun, finished := y.counts()
		if lines := strings.Count(y.log.text(), "a training pass is over"); finished != len(begun) || lines != len(begun) {
			t.Errorf("%d passes are finished and %d told in the log of %d", finished, lines, len(begun))
		}
	})
}

// The next pass is due from the end of the one before, and never two of one pipeline at
// once.
func TestTrainer_longPass(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		y := newYard(t)
		y.held = make(chan struct{})
		y.trainer.Follow([]Plan{plan("a", time.Hour, time.Time{}), plan("b", 0, time.Time{})})
		y.run()
		defer y.end()
		y.after(3*time.Hour, "a at 0s")
		y.held <- struct{}{}
		y.after(59*time.Minute, "a at 0s")
		y.after(time.Minute, "a at 0s", "a at 4h0m0s")
	})
}

func TestTrainerRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		y := newYard(t)
		y.held = make(chan struct{})
		y.trainer.Follow([]Plan{
			plan("a", 0, time.Time{}), plan("b", 0, time.Time{}), plan("c", 0, time.Time{}),
			{Pipeline: "remote", Algo: config.AlgoRemote}, {Pipeline: "none", Algo: config.AlgoNone},
		})
		y.run()
		defer y.end()
		request := func(pipelines ...string) {
			t.Helper()
			for _, pipeline := range pipelines {
				if err := y.trainer.Request(pipeline); err != nil {
					t.Errorf("the request for %s: %v", pipeline, err)
				}
			}
		}
		y.after(time.Hour)
		request("b")
		y.after(0, "b at 1h0m0s")
		// b is being trained, the others wait: none of the repeated requests adds a pass.
		request("b", "c", "a", "b", "c", "a")
		y.after(time.Minute, "b at 1h0m0s")
		for range 3 {
			y.held <- struct{}{}
			synctest.Wait()
		}
		y.after(time.Hour, "b at 1h0m0s", "c at 1h1m0s", "a at 1h1m0s")
		// A pass that is over does not stand in the way of another one.
		request("b")
		y.after(0, "b at 1h0m0s", "c at 1h1m0s", "a at 1h1m0s", "b at 2h1m0s")

		for pipeline, want := range map[string]string{"remote": "is remote", "none": "is none", "stranger": `no pipeline "stranger"`} {
			if err := y.trainer.Request(pipeline); err == nil || !strings.Contains(err.Error(), want) {
				t.Errorf("the request for %s gives %v, want a refusal with %q", pipeline, err, want)
			}
		}
	})
}

// A pass has read its sample long before its end is written. A request that comes then is
// for what the sample has got since, and nobody else will ask for it.
func TestTrainerRequest_atTheEnd(t *testing.T) {
	for _, every := range []time.Duration{0, time.Hour} {
		t.Run(fmt.Sprintf("every %v", every), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				y := newYard(t)
				y.trainer.Follow([]Plan{plan("a", every, time.Now()), plan("b", 0, time.Time{})})
				request := func(pipeline string) {
					if err := y.trainer.Request(pipeline); err != nil {
						t.Errorf("the request for %s: %v", pipeline, err)
					}
				}
				ends := 0
				y.ending = func() {
					// Two requests at the end of the first pass are for one more.
					if ends++; ends == 1 {
						request("a")
						request("b")
						request("a")
					}
				}
				y.run()
				defer y.end()
				request("a")
				y.after(time.Minute, "a at 0s", "a at 0s", "b at 0s")
				y.after(58*time.Minute, "a at 0s", "a at 0s", "b at 0s")
				if every > 0 {
					y.after(time.Minute, "a at 0s", "a at 0s", "b at 0s", "a at 1h0m0s")
				}
			})
		})
	}
}

// A pass that leaves no result waits a whole period, or the trainer would do nothing else.
func TestTrainer_attemptsWithoutAResult(t *testing.T) {
	for _, tt := range []struct {
		name string
		fail func(y *yard)
	}{
		{"at the beginning", func(y *yard) { y.refuse = errors.New("no such luck") }},
		{"at the end", func(y *yard) { y.drop = errors.New("no such luck") }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				y := newYard(t)
				tt.fail(y)
				y.trainer.Follow([]Plan{plan("a", time.Hour, time.Time{})})
				y.run()
				defer y.end()
				y.after(90*time.Minute, "a at 0s", "a at 1h0m0s")
				if text := y.log.text(); strings.Count(text, "left no result") != 2 || !strings.Contains(text, "no such luck") {
					t.Errorf("the log is %s", text)
				}
			})
		})
	}
}

func TestTrainerFollow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		y := newYard(t)
		y.held = make(chan struct{})
		y.trainer.Follow([]Plan{plan("a", time.Hour, time.Time{}), plan("b", 0, time.Time{}), plan("c", 0, time.Time{}), plan("d", 0, time.Time{})})
		y.run()
		defer y.end()
		y.after(0, "a at 0s")
		for _, pipeline := range []string{"b", "c", "d"} {
			if err := y.trainer.Request(pipeline); err != nil {
				t.Fatal(err)
			}
		}
		// b is gone and c is not trained any more: they leave the queue. a is gone and back
		// with a shorter period, which counts from the end of its pass.
		y.trainer.Follow([]Plan{{Pipeline: "c", Algo: config.AlgoNone}, plan("d", 0, time.Time{})})
		y.trainer.Follow([]Plan{plan("a", 10*time.Minute, time.Time{}), {Pipeline: "c", Algo: config.AlgoNone}, plan("d", 0, time.Time{})})
		close(y.held)
		y.after(time.Minute, "a at 0s", "d at 0s")
		y.after(9*time.Minute, "a at 0s", "d at 0s", "a at 10m0s")
		// A longer period puts the next pass off, the time of the last one stays.
		y.trainer.Follow([]Plan{plan("a", time.Hour, time.Now().Add(-time.Hour))})
		y.after(59*time.Minute, "a at 0s", "d at 0s", "a at 10m0s")
		y.after(time.Minute, "a at 0s", "d at 0s", "a at 10m0s", "a at 1h10m0s")
	})
}

// stuck is a storage whose reads last until the reader goes.
type stuck struct{ store.Store }

func (stuck) Get(ctx context.Context, _ []byte) ([]byte, bool, error) {
	<-ctx.Done()
	return nil, false, ctx.Err()
}

// A pass that is interrupted at its reading has not failed: nobody hears how it ended, and
// after a new start it is due again.
func TestTrainerRun_stopsAtAReading(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		y := newYard(t)
		y.features = []string{"orders_1h"}
		y.trainer.options.Store = stuck{y.trainer.options.Store}
		y.trainer.Follow([]Plan{plan("a", time.Hour, time.Time{})})
		y.run()
		y.after(time.Minute, "a at 0s")
		y.end()
		if _, finished := y.counts(); finished != 0 {
			t.Error("the pass that was interrupted has an end")
		}
		if text := y.log.text(); text != "" {
			t.Errorf("a stop is told: %s", text)
		}
	})
}

func TestTrainerRun_stops(t *testing.T) {
	for _, tt := range []struct {
		name string
		held bool
	}{{"while it waits for the time", false}, {"in the middle of a pass", true}} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				y := newYard(t)
				if tt.held {
					y.held = make(chan struct{})
				}
				y.trainer.Follow([]Plan{plan("a", time.Hour, time.Time{})})
				y.run()
				y.after(time.Minute, "a at 0s")
				_, before := y.counts()
				y.end()
				if _, finished := y.counts(); finished != before || tt.held != (before == 0) {
					t.Errorf("%d passes are finished, %d of them after the stop", finished, finished-before)
				}
				if text := y.log.text(); strings.Contains(text, "no result") {
					t.Errorf("a stop is told as a failure: %s", text)
				}
			})
		})
	}
}
