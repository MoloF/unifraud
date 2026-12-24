package source

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/route"
	"github.com/MoloF/unifraud/internal/store"
)

// Source gives the records of a stream in batches.
type Source interface {
	// Name is the name of the source in the config, or NameHTTP.
	Name() string
	// Run sends batches to out until ctx is done and returns nil then. Each
	// next batch goes out after the previous one is acknowledged. An error
	// means the source cannot go on: a batch failed, or the storage did not
	// give a position. Run is called once.
	Run(ctx context.Context, out chan<- *Batch) error
	// Counts returns the counters of the source since its start.
	Counts() Counts
}

// Counts are the counters of a source.
type Counts struct {
	// Skipped is the number of records no route was concerned with.
	Skipped uint64
	// DLQ is the number of records that went to the DLQ.
	DLQ uint64
	// DLQCopyErrors is the number of copies that did not reach the topic for
	// copies.
	DLQCopyErrors uint64
	// OffsetResets is the number of times a partition was read from another
	// place than its saved position, because the log no longer had it.
	OffsetResets uint64
}

// Options are what a source needs beside its own config.
type Options struct {
	// Store holds the positions. A source only reads it.
	Store store.Store
	// MaxBatch is engine.max_batch: how many records a batch may hold.
	MaxBatch int
	Log      *slog.Logger
	// Now is the clock of the server.
	Now func() time.Time
}

const (
	// logEvery is how often a source writes a line of one kind.
	logEvery = 10 * time.Second
	// answerTimeout is how long a stopping source waits for the answer to a
	// batch the handler has taken.
	answerTimeout = 10 * time.Second
)

// base is what both kinds of sources share.
type base struct {
	name     string
	store    store.Store
	maxBatch int
	log      *sparseLog
	now      func() time.Time

	skipped    atomic.Uint64
	dlq        atomic.Uint64
	copyErrors atomic.Uint64
	resets     atomic.Uint64
}

func (b *base) init(name string, options Options) {
	b.name = name
	b.store = options.Store
	b.maxBatch = options.MaxBatch
	b.log = newSparseLog(options.Log.With(slog.String("source", name)), options.Now)
	b.now = options.Now
}

// Name returns the name of the source.
func (b *base) Name() string {
	return b.name
}

// Counts returns the counters of the source.
func (b *base) Counts() Counts {
	return Counts{
		Skipped:       b.skipped.Load(),
		DLQ:           b.dlq.Load(),
		DLQCopyErrors: b.copyErrors.Load(),
		OffsetResets:  b.resets.Load(),
	}
}

// count adds the outcomes of an acknowledged batch to the counters and tells
// the log of the records that went to the DLQ: where the first of them is and
// on which route and field it failed. The text of the error may cite the
// record, so it stays in the storage.
func (b *base) count(records []event.Record, results []route.Result) {
	failed, first := 0, 0
	for i := range results {
		switch results[i].Outcome {
		case route.Skipped:
			b.skipped.Add(1)
		case route.Failed:
			if failed == 0 {
				first = i
			}
			failed++
		}
	}
	if failed == 0 {
		return
	}
	b.dlq.Add(uint64(failed))
	record := &records[first]
	b.log.write(slog.LevelWarn, "records went to the DLQ", failed,
		slog.Any("first", results[first].Err),
		slog.String("topic", record.Topic),
		slog.Int("partition", int(record.Partition)),
		slog.Int64("offset", record.Offset),
	)
}
