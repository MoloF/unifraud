package model

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"
)

// Plan is when a pipeline is trained.
type Plan struct {
	Pipeline string
	// Algo is model.algo of the config: with remote and none there is no training.
	Algo string
	// Every is the time between two passes; 0 leaves only the requests.
	Every time.Duration
	// Last is when the last pass ended, zero when there was none. It counts only for
	// a pipeline the trainer does not know yet.
	Last time.Time
}

// TrainerOptions are what a trainer works with.
type TrainerOptions struct {
	Options
	// Begin returns what a pipeline is at the beginning of its pass.
	Begin func(ctx context.Context, pipeline string) (Job, error)
	// Finish checks what a pass has made, writes how it ended and returns that. A
	// pass that was interrupted never comes here.
	Finish func(ctx context.Context, pipeline string, pass Pass) (*LastTrain, error)
}

// Trainer makes the passes of training of all the pipelines one after another: the
// memory holds one training set at a time, and the training takes one core.
type Trainer struct {
	options TrainerOptions
	// changed wakes Run up when there may be something new to do. It has a place for
	// one signal, and a second one would say nothing more.
	changed chan struct{}

	mu sync.Mutex
	// plans are in the order of the config.
	plans []Plan
	// queue has a pipeline once at most, and never the one that is being trained.
	queue    []string
	training string
}

// NewTrainer returns a trainer without pipelines.
func NewTrainer(options TrainerOptions) *Trainer {
	return &Trainer{options: options, changed: make(chan struct{}, 1)}
}

// Follow gives the trainer the pipelines of a config. A pipeline that stays keeps the
// time of its last pass. One that is gone, or is not trained any more, leaves the
// queue; its pass that is under way goes on to its end.
func (t *Trainer) Follow(plans []Plan) {
	t.mu.Lock()
	defer t.mu.Unlock()
	next := slices.Clone(plans)
	for i := range next {
		if known := t.plan(next[i].Pipeline); known != nil {
			next[i].Last = known.Last
		}
	}
	t.plans = next
	t.queue = slices.DeleteFunc(t.queue, func(name string) bool {
		plan := t.plan(name)
		return plan == nil || !trains(plan.Algo)
	})
	t.wake()
}

// plan returns the plan of a pipeline, or nil. The caller holds mu.
func (t *Trainer) plan(pipeline string) *Plan {
	for i := range t.plans {
		if t.plans[i].Pipeline == pipeline {
			return &t.plans[i]
		}
	}
	return nil
}

func (t *Trainer) wake() {
	select {
	case t.changed <- struct{}{}:
	default:
	}
}

// Request puts a pipeline into the queue. One that is there already, or is being
// trained, gets no second pass, and that is not an error. A pipeline whose model is made
// and only waits for its place is not being trained any more.
func (t *Trainer) Request(pipeline string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	plan := t.plan(pipeline)
	if plan == nil {
		return fmt.Errorf("the config has no pipeline %q", pipeline)
	}
	if !trains(plan.Algo) {
		return fmt.Errorf("pipeline %s is not trained: its model.algo is %s", pipeline, plan.Algo)
	}
	t.enqueue(pipeline)
	t.wake()
	return nil
}

func (t *Trainer) enqueue(pipeline string) {
	if pipeline != t.training && !slices.Contains(t.queue, pipeline) {
		t.queue = append(t.queue, pipeline)
	}
}

// Run makes the passes until ctx is done, and then the one under way is given up at
// its next tree or page of rows. Run is called once.
func (t *Trainer) Run(ctx context.Context) {
	for ctx.Err() == nil {
		pipeline, wait := t.next()
		if pipeline != "" {
			t.pass(ctx, pipeline)
			t.trained(pipeline)
			continue
		}
		t.sleep(ctx, wait)
	}
}

// sleep waits for a time, for a change or for the end; a wait of 0 has no limit.
func (t *Trainer) sleep(ctx context.Context, wait time.Duration) {
	var due <-chan time.Time
	if wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		due = timer.C
	}
	select {
	case <-ctx.Done():
	case <-t.changed:
	case <-due:
	}
}

// next queues the pipelines whose time has come and takes the first one of the queue.
// Without one it returns the time until the next pipeline is due, or 0 when none will
// be.
func (t *Trainer) next() (pipeline string, wait time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.options.Now()
	for i := range t.plans {
		plan := &t.plans[i]
		if plan.Every == 0 || !trains(plan.Algo) {
			continue
		}
		left := time.Duration(0)
		if !plan.Last.IsZero() {
			left = plan.Last.Add(plan.Every).Sub(now)
		}
		switch {
		case left <= 0:
			t.enqueue(plan.Pipeline)
		case wait == 0 || left < wait:
			wait = left
		}
	}
	if len(t.queue) == 0 {
		return "", wait
	}
	t.training = t.queue[0]
	t.queue = t.queue[1:]
	return t.training, 0
}

// made tells that the pass under way has its model, or has found that there will be none.
// It has read the sample, so whoever asks from now on means another pass: also the one who
// has just seen how this pass ended, before trained is called.
func (t *Trainer) made() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.training = ""
}

// trained tells that the pass of a pipeline is over. The next one is due a whole period
// later, however this one ended: a pass that cannot be finished must not begin again at
// once.
func (t *Trainer) trained(pipeline string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.training = ""
	if plan := t.plan(pipeline); plan != nil {
		plan.Last = t.options.Now()
	}
}

// pass trains one pipeline and hands over how it ended.
func (t *Trainer) pass(ctx context.Context, pipeline string) {
	began := t.options.Now()
	last, err := t.train(ctx, pipeline)
	if ctx.Err() != nil && last == nil {
		return
	}
	if err != nil {
		t.options.Log.LogAttrs(ctx, slog.LevelWarn, "a training pass left no result",
			slog.String("pipeline", pipeline), slog.String("error", err.Error()))
		return
	}
	level := slog.LevelInfo
	if last.Status == StatusFailed {
		level = slog.LevelWarn
	}
	t.options.Log.LogAttrs(ctx, level, "a training pass is over",
		slog.String("pipeline", pipeline), slog.String("status", last.Status), slog.String("version", last.Version),
		slog.String("reason", last.Reason), slog.Duration("took", t.options.Now().Sub(began)))
}

func (t *Trainer) train(ctx context.Context, pipeline string) (*LastTrain, error) {
	job, err := t.options.Begin(ctx, pipeline)
	if err != nil {
		return nil, err
	}
	pass, err := runPass(ctx, &t.options.Options, &job)
	if err != nil {
		return nil, err
	}
	t.made()
	return t.options.Finish(ctx, pipeline, pass)
}
