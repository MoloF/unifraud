package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"runtime"
	"sync"
	"time"

	"github.com/MoloF/unifraud/internal/config"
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
	Log   *slog.Logger
	// Now is the clock of the server.
	Now func() time.Time
	// NewSource prepares a source of the config that reads topics; nil means
	// source.NewKafka.
	NewSource func(source *config.Source, topics []string, options source.Options) (source.Source, error)
}

// Engine is the processing loop with its sources. What the loop works by, its
// rules, thresholds and sources, changes only in the loop, between two units
// of work.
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
	// stopped is closed when the loop takes no more units.
	stopped chan struct{}

	ingest   *source.Ingest
	watchdog *watchdog
	counters *counters

	// reloading holds a token while a config is being reloaded. feeds, what
	// the sources in force read, belong to the one who has the token.
	reloading chan struct{}
	feeds     map[string]feed

	// setup and slots belong to the loop.
	setup *setup
	slots map[string]*slot
}

// New prepares an engine: it compiles the config, reads the overlays of rules
// and the overrides of policies and puts them together with the file. An error
// means the engine must not start: rules or thresholds of the administrator do
// not fit the file, or the storage does not read.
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
		stopped:   make(chan struct{}),
		counters:  newCounters(),
		reloading: make(chan struct{}, 1),
		slots:     make(map[string]*slot),
	}
	if e.newSource == nil {
		e.newSource = newKafka
	}
	if e.workers == 0 {
		e.workers = runtime.GOMAXPROCS(0)
	}
	e.watchdog = newWatchdog(options.Config.Engine.Watchdog, options.Log, options.Now, e.counters)
	e.ingest = source.NewIngest(options.Config.Engine.Linger, e.sourceOptions())

	next, err := newSetup(options.Config)
	if err != nil {
		return nil, err
	}
	if err := e.join(ctx, next); err != nil {
		return nil, err
	}
	feeds, sources, err := e.prepareSources(options.Config, nil)
	if err != nil {
		return nil, err
	}
	e.feeds = feeds
	e.install(next)
	for _, prepared := range sources {
		e.slots[prepared.Name()] = &slot{source: prepared}
	}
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
	return e.counters.snapshot()
}

// Run reads the sources and works until ctx is done; then it finishes the unit
// it is in, takes no more of them, waits for the sources to end and returns
// nil. An error means the process must end: a batch or a task was not written,
// or a source cannot go on. After a new start the sources read on from the
// saved positions. Run is called once.
func (e *Engine) Run(ctx context.Context) error {
	reading, stopReading := context.WithCancel(ctx)
	defer stopReading()
	for name, first := range e.slots {
		e.slots[name] = e.start(reading, first.source, nil)
	}
	ingest := e.start(reading, e.ingest, nil)

	// The watchdog looks at the loop until the loop is over, after ctx is
	// done too: that is when a unit that hangs holds the stop.
	watching, stopWatching := context.WithCancel(context.WithoutCancel(ctx))
	var watch sync.WaitGroup
	watch.Go(func() { e.watchdog.run(watching) })

	err := e.loop(ctx, reading)
	close(e.stopped)
	stopWatching()
	watch.Wait()

	stopReading()
	for _, last := range e.slots {
		<-last.done
	}
	<-ingest.done
	// A source may have failed while the loop was in its last unit. No source is
	// left to send another failure.
	select {
	case failed := <-e.failures:
		e.logFailure(ctx, failed)
	default:
	}
	return err
}

// loop takes the units one by one. reading is the context of the sources a
// task may start.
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
