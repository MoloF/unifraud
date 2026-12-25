package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"runtime"
	"sync"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/model"
	"github.com/MoloF/unifraud/internal/output"
	"github.com/MoloF/unifraud/internal/source"
	"github.com/MoloF/unifraud/internal/store"
)

// Options are what an engine works with.
type Options struct {
	// Config is a config that config.Load accepted.
	Config *config.Config
	// Store holds everything the engine remembers. The engine is its only
	// writer and does not close it.
	Store store.Store
	// Stdout takes the messages of the outputs of the type stdout; nil means
	// os.Stdout.
	Stdout io.Writer
	Log    *slog.Logger
	// Now is the clock of the server.
	Now func() time.Time
	// NewSource prepares a source of the config that reads topics; nil means
	// source.NewKafka.
	NewSource func(source *config.Source, topics []string, options source.Options) (source.Source, error)
}

// Engine is the processing loop with its sources, the relays of its outputs and the
// training of its models. What the loop works by, its rules, thresholds, models, sources
// and outputs, changes only in the loop, between two units of work.
type Engine struct {
	store     store.Store
	log       *slog.Logger
	now       func() time.Time
	newSource func(*config.Source, []string, source.Options) (source.Source, error)

	// fixed is the first config. Its sections server, storage and engine
	// hold until the end of the process.
	fixed   *config.Config
	workers int

	// batches and tasks have no buffer: a unit waits at the one who sends
	// it, and the sender knows whether it is taken.
	batches chan *source.Batch
	tasks   chan *task
	// failures takes the first source that cannot go on.
	failures chan failure
	// broken takes the first error of the storage a relay has met.
	broken chan error
	// stopped is closed when the loop takes no more units.
	stopped chan struct{}

	ingest   *source.Ingest
	watchdog *watchdog
	counters *counters
	outbox   *output.Outbox
	trainer  *model.Trainer

	// reloading holds a token while a config is being reloaded or the models of a
	// pipeline are being changed. feeds, what the sources in force read, outputs,
	// the outputs in force, and models, the models of the pipelines in force,
	// belong to the one who has the token.
	reloading chan struct{}
	feeds     map[string]feed
	outputs   []config.Output
	models    map[string]*model.Models

	// setup, slots and relays belong to the loop. slots are the sources at work,
	// relays the relays.
	setup  *setup
	slots  map[string]*slot
	relays map[string]*slot
	// firstSources and firstRelays are what Run starts.
	firstSources []source.Source
	firstRelays  []*output.Relay
}

// New prepares an engine: it compiles the config, reads the overlays of rules
// and the overrides of policies, puts them together with the file and loads the
// models. An error means the engine must not start: rules or thresholds of the
// administrator do not fit the file, an output is not to be prepared, or the storage
// has failed. A model that does not load is no error: the pipeline decides by its rules.
func New(ctx context.Context, options Options) (*Engine, error) {
	e := &Engine{
		store:     options.Store,
		log:       options.Log,
		now:       options.Now,
		newSource: options.NewSource,
		fixed:     options.Config,
		workers:   options.Config.Engine.Workers,
		batches:   make(chan *source.Batch),
		tasks:     make(chan *task),
		failures:  make(chan failure, 1),
		broken:    make(chan error, 1),
		stopped:   make(chan struct{}),
		counters:  newCounters(),
		reloading: make(chan struct{}, 1),
		slots:     make(map[string]*slot),
		relays:    make(map[string]*slot),
	}
	if e.newSource == nil {
		e.newSource = newKafka
	}
	if e.workers == 0 {
		e.workers = runtime.GOMAXPROCS(0)
	}
	e.watchdog = newWatchdog(options.Config.Engine.Watchdog, options.Log, options.Now, e.counters)
	e.ingest = source.NewIngest(options.Config.Engine.Linger, e.sourceOptions())
	e.trainer = model.NewTrainer(model.TrainerOptions{Options: e.modelOptions(), Begin: e.beginPass, Finish: e.finishPass})

	next, err := newSetup(options.Config)
	if err != nil {
		return nil, err
	}
	if err := e.join(ctx, next); err != nil {
		return nil, err
	}
	if e.models, _, err = e.prepareModels(ctx, next); err != nil {
		return nil, err
	}
	stdout := options.Stdout
	if stdout == nil {
		stdout = os.Stdout
	}
	e.outbox, err = output.Open(ctx, output.Options{Store: e.store, Stdout: stdout, Log: e.log, Now: e.now})
	if err != nil {
		return nil, err
	}
	if e.feeds, e.firstSources, err = e.prepareSources(options.Config, nil); err != nil {
		return nil, err
	}
	if e.firstRelays, err = e.prepareRelays(options.Config.Outputs, nil); err != nil {
		return nil, err
	}
	e.outputs = options.Config.Outputs
	e.install(next)
	return e, nil
}

func newKafka(described *config.Source, topics []string, options source.Options) (source.Source, error) {
	return source.NewKafka(described, topics, options)
}

func (e *Engine) sourceOptions() source.Options {
	return source.Options{Store: e.store, MaxBatch: e.fixed.Engine.MaxBatch, Log: e.log, Now: e.now}
}

// Ingest is the handler of the HTTP intake. The topic is the value {topic} of
// the path. The requests wait until Run takes them.
func (e *Engine) Ingest() http.Handler {
	return e.ingest
}

// Counts returns a copy of the counters. It does not wait for the loop.
func (e *Engine) Counts() Counts {
	counts := e.counters.snapshot()
	counts.Outputs = e.outbox.Counts()
	return counts
}

// Run reads the sources, delivers to the outputs, trains the models and works until
// ctx is done; then it finishes the unit it is in, takes no more of them, waits for the
// sources, the relays and the training to end and returns nil. A pass of training is
// given up, and nothing is left of it. Nothing touches the storage after Run. An
// error means the process must end: a batch or a task was not written, a source
// cannot go on, or a relay has met an error of the storage. After a new start the
// sources read on from the saved positions, and the outputs get what is left. Run
// is called once.
func (e *Engine) Run(ctx context.Context) error {
	reading, stopReading := context.WithCancel(ctx)
	defer stopReading()
	for _, first := range e.firstSources {
		e.slots[first.Name()] = e.startSource(reading, first, nil)
	}
	ingest := e.startSource(reading, e.ingest, nil)
	for _, first := range e.firstRelays {
		e.relays[first.Name()] = e.startRelay(reading, first, nil)
	}

	// The watchdog looks at the loop until the loop is over, after ctx is
	// done too: that is when a unit that hangs holds the stop.
	watching, stopWatching := context.WithCancel(context.WithoutCancel(ctx))
	var watch sync.WaitGroup
	watch.Go(func() { e.watchdog.run(watching) })

	learning, stopLearning := context.WithCancel(ctx)
	defer stopLearning()
	var training sync.WaitGroup
	training.Go(func() { e.trainer.Run(learning) })

	err := e.loop(ctx, reading)
	// The trainer comes first: a pass that waits for the loop must see its own end, or
	// it reports the stop as a failure of the training.
	stopLearning()
	close(e.stopped)
	stopWatching()
	watch.Wait()

	stopReading()
	for _, last := range e.slots {
		<-last.done
	}
	<-ingest.done
	for _, last := range e.relays {
		<-last.done
	}
	training.Wait()
	// A change that is prepared outside of the loop reads the storage. The token is
	// never given back, so no other one begins.
	e.reloading <- struct{}{}
	for _, models := range e.models {
		models.Close()
	}
	// A source may have failed while the loop was in its last unit. No source is
	// left to send another failure.
	select {
	case failed := <-e.failures:
		e.logFailure(ctx, failed)
	default:
	}
	// A relay may have met an error of the storage after the loop. The first error
	// is the one to return.
	select {
	case broken := <-e.broken:
		if err == nil {
			return broken
		}
		e.log.LogAttrs(ctx, slog.LevelWarn, "a relay ended with an error", slog.Any("error", broken))
	default:
	}
	return err
}

// loop takes the units one by one. reading is the context of the sources and the
// relays a task may start.
func (e *Engine) loop(ctx, reading context.Context) error {
	// A unit that is taken is brought to its end.
	unit := context.WithoutCancel(ctx)
	for {
		// With several cases ready select would take any of them.
		if ctx.Err() != nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case failed := <-e.failures:
			return failed.err
		case err := <-e.broken:
			return err
		case b := <-e.batches:
			e.watchdog.begin()
			err := e.process(unit, b)
			e.watchdog.end()
			if err != nil {
				return err
			}
		case t := <-e.tasks:
			e.watchdog.begin()
			err := t.perform(unit, reading)
			e.watchdog.end()
			if err != nil {
				return err
			}
		}
	}
}

// errStopped is returned to the one who asks a loop that is over.
var errStopped = errors.New("the engine has stopped")

// commit writes the operations of a control task for good. Operations over the
// limit of a transaction are refused: the storage works, nothing of them is
// written, and what is wrong is what the administrator has given.
func (e *Engine) commit(ctx context.Context, writes *store.Batch) (refused, fatal error) {
	if err := e.store.Apply(ctx, writes); err != nil {
		err = fmt.Errorf("write to the storage: %w", err)
		if errors.Is(err, store.ErrBatchTooBig) {
			return err, nil
		}
		return nil, err
	}
	return nil, e.sync(ctx)
}

// sync makes what is written last through a loss of power, unless the config
// has chosen speed over that.
func (e *Engine) sync(ctx context.Context) error {
	if !e.fixed.Storage.Fsync {
		return nil
	}
	if err := e.store.Sync(ctx); err != nil {
		return fmt.Errorf("sync the storage: %w", err)
	}
	return nil
}
