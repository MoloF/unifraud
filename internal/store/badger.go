package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/dgraph-io/badger/v4"
)

// The share of the limits of a transaction a writer is given as its budget. A
// batch is closed after the record that crossed the budget, so what is left
// has to hold what that last record gave.
const budgetShare = 4

// gcDiscardRatio is the share of garbage from which a file of the value log
// is rewritten.
const gcDiscardRatio = 0.5

// maxMemtableMB is the largest memtable Badger can hold: its log is mapped at
// twice the size of the memtable, and Badger keeps offsets in it as 32-bit
// numbers.
const maxMemtableMB = 2047

// maxBlockCacheMB is a terabyte. Badger makes the counters of the cache at once
// and by its size: far above this it takes all the memory of the machine or
// panics.
const maxBlockCacheMB = 1 << 20

// maxInlineValue is the size from which Badger moves a value to the value
// log. Badger does not open when it is above the limit of a transaction,
// which a small memtable makes smaller than this.
const maxInlineValue = 1 << 20

// finalEntrySize is more than the entry Badger adds to a transaction to mark
// its end: a key of 19 bytes, a number of up to 20 digits and 2 bytes of
// flags. The limits of the operations leave a place for it.
const finalEntrySize = 64

// valuePointerSize is what Badger counts for a value that goes to the value
// log: the pointer that stays in its place in the memtable.
const valuePointerSize = 12

// BadgerOptions are the parameters of the storage on disk: the keys of the
// storage section of the config.
type BadgerOptions struct {
	// Path is the data directory. It is created when it does not exist.
	Path string
	// MemtableMB is the size of the memtable. The limits of a transaction
	// follow from it.
	MemtableMB int
	// BlockCacheMB is the size of the cache of blocks.
	BlockCacheMB int
	// GCEvery is the period of the garbage collection of the value log; 0
	// turns it off.
	GCEvery time.Duration
	// Log takes the warnings and errors of the storage.
	Log *slog.Logger
}

// Badger is the storage on disk. One process opens a data directory: Badger
// holds a lock on it.
type Badger struct {
	db    *badger.DB
	limit Budget
	// logged is the length from which a value goes to the value log.
	logged   int64
	log      *slog.Logger
	sealed   *sealedLogs
	stopGC   context.CancelFunc
	gcIsDone chan struct{}

	// mu guards closed and the start of an operation. Badger panics when it
	// is used while it closes, so Close first turns new operations away and
	// waits for the running ones.
	mu      sync.Mutex
	closed  bool
	running sync.WaitGroup
}

// tickerFunc starts a timer that ticks once in a period, and returns the
// ticks and what stops them. Tests give their own.
type tickerFunc func(period time.Duration) (ticks <-chan time.Time, stop func())

func newTicker(period time.Duration) (<-chan time.Time, func()) {
	ticker := time.NewTicker(period)
	return ticker.C, ticker.Stop
}

// OpenBadger opens the storage in a data directory and starts its garbage
// collection. Every error names the directory.
func OpenBadger(options BadgerOptions) (*Badger, error) {
	return openBadger(options, maxInlineValue, newTicker)
}

func openBadger(options BadgerOptions, inlineValue int64, ticker tickerFunc) (*Badger, error) {
	if options.MemtableMB < 1 || options.MemtableMB > maxMemtableMB {
		return nil, fmt.Errorf("open storage in %q: storage.memtable_mb is %d: expected from 1 to %d", options.Path, options.MemtableMB, maxMemtableMB)
	}
	if options.BlockCacheMB < 1 || options.BlockCacheMB > maxBlockCacheMB {
		return nil, fmt.Errorf("open storage in %q: storage.block_cache_mb is %d: expected from 1 to %d", options.Path, options.BlockCacheMB, maxBlockCacheMB)
	}
	memtable := int64(options.MemtableMB) << 20
	// A tenth of the memtable is below the limit of a transaction, which
	// Badger puts at 15 percent of it.
	logged := min(inlineValue, memtable/10)
	config := badger.DefaultOptions(options.Path).
		WithMemTableSize(memtable).
		WithBlockCacheSize(int64(options.BlockCacheMB) << 20).
		WithValueThreshold(logged).
		// A transaction here only writes, so it has nothing to conflict with.
		WithDetectConflicts(false).
		WithLogger(badgerLog{options.Log})
	db, err := badger.Open(config)
	if err != nil {
		return nil, fmt.Errorf("open storage in %q: %w", options.Path, err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	b := &Badger{
		db:       db,
		limit:    Budget{Bytes: db.MaxBatchSize(), Ops: db.MaxBatchCount()},
		logged:   logged,
		log:      options.Log,
		sealed:   &sealedLogs{directory: options.Path},
		stopGC:   cancel,
		gcIsDone: make(chan struct{}),
	}
	if options.GCEvery <= 0 {
		close(b.gcIsDone)
		return b, nil
	}
	ticks, stopTicks := ticker(options.GCEvery)
	go func() {
		defer close(b.gcIsDone)
		defer stopTicks()
		b.collectGarbage(ctx, ticks)
	}()
	return b, nil
}

// start lets an operation begin, or returns ErrClosed. The caller calls
// b.running.Done when the operation is over.
func (b *Badger) start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrClosed
	}
	b.running.Add(1)
	return nil
}

// Get implements Store.
func (b *Badger) Get(ctx context.Context, key []byte) ([]byte, bool, error) {
	if err := b.start(ctx); err != nil {
		return nil, false, fmt.Errorf("get: %w", err)
	}
	defer b.running.Done()
	if len(key) == 0 {
		return nil, false, fmt.Errorf("get: %w: it is empty", ErrInvalidKey)
	}
	txn := b.db.NewTransaction(false)
	defer txn.Discard()
	item, err := txn.Get(key)
	if errors.Is(err, badger.ErrKeyNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("get: %w", err)
	}
	value, err := item.ValueCopy([]byte{})
	if err != nil {
		return nil, false, fmt.Errorf("get: %w", err)
	}
	return value, true, nil
}

// Scan implements Store.
func (b *Badger) Scan(ctx context.Context, prefix, after []byte, visit func(key, value []byte) (bool, error)) error {
	if err := b.start(ctx); err != nil {
		return fmt.Errorf("scan: %w", err)
	}
	defer b.running.Done()
	txn := b.db.NewTransaction(false)
	defer txn.Discard()
	options := badger.DefaultIteratorOptions
	options.Prefix = prefix
	iterator := txn.NewIterator(options)
	defer iterator.Close()

	from := prefix
	if bytes.Compare(after, prefix) > 0 {
		from = after
	}
	for iterator.Seek(from); iterator.ValidForPrefix(prefix); iterator.Next() {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("scan: %w", err)
		}
		item := iterator.Item()
		if after != nil && bytes.Equal(item.Key(), after) {
			continue
		}
		var value []byte
		if err := item.Value(func(stored []byte) error {
			value = stored
			return nil
		}); err != nil {
			return fmt.Errorf("scan: %w", err)
		}
		more, err := visit(item.Key(), value)
		if err != nil || !more {
			return err
		}
	}
	return nil
}

// Apply implements Store.
func (b *Badger) Apply(ctx context.Context, batch *Batch) error {
	if err := b.start(ctx); err != nil {
		return fmt.Errorf("apply: %w", err)
	}
	defer b.running.Done()
	if err := batch.check(); err != nil {
		return fmt.Errorf("apply: %w", err)
	}
	// Badger turns down a transaction that reaches its limit, not only one
	// that is over it. The check stands before the transaction, so that the
	// error tells the size of the whole batch and what to do.
	if size := b.transactionSize(batch); size+finalEntrySize >= b.limit.Bytes || int64(batch.Len())+1 >= b.limit.Ops {
		return fmt.Errorf("apply: %w: the batch takes %d bytes in %d operations, the limit is %d bytes and %d operations; raise storage.memtable_mb",
			ErrBatchTooBig, size, batch.Len(), b.limit.Bytes, b.limit.Ops)
	}

	txn := b.db.NewTransaction(true)
	defer txn.Discard()
	for i := range batch.ops {
		op := &batch.ops[i]
		var err error
		if op.delete {
			err = txn.Delete(op.key)
		} else {
			entry := badger.NewEntry(op.key, op.value)
			if op.hasTTL {
				entry = entry.WithTTL(op.ttl)
			}
			err = txn.SetEntry(entry)
		}
		if err != nil {
			return fmt.Errorf("apply: %w", err)
		}
	}
	if err := txn.Commit(); err != nil {
		return fmt.Errorf("apply: %w", err)
	}
	return nil
}

// transactionSize is what a batch takes in a transaction, the way Badger
// counts it: a value that goes to the value log takes its pointer only. So
// one large value, a record of many megabytes that is kept as it arrived,
// fits whatever the memtable is. Counted in full, it would be turned down on
// every attempt, and the source would never get past that record.
func (b *Badger) transactionSize(batch *Batch) int64 {
	size := batch.Size()
	for i := range batch.ops {
		if length := int64(len(batch.ops[i].value)); length >= b.logged {
			size += valuePointerSize - length
		}
	}
	return size
}

// Sync implements Store.
func (b *Badger) Sync(ctx context.Context) error {
	if err := b.start(ctx); err != nil {
		return fmt.Errorf("sync: %w", err)
	}
	defer b.running.Done()
	if err := b.flush(); err != nil {
		return fmt.Errorf("sync: %w", err)
	}
	return nil
}

func (b *Badger) flush() error {
	if err := b.db.Sync(); err != nil {
		return err
	}
	return b.sealed.sync()
}

// Close implements Store.
func (b *Badger) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return fmt.Errorf("close: %w", ErrClosed)
	}
	b.closed = true
	b.mu.Unlock()

	b.running.Wait()
	b.stopGC()
	<-b.gcIsDone
	// The directory is let go even when the flush fails.
	if err := errors.Join(b.flush(), b.db.Close()); err != nil {
		return fmt.Errorf("close: %w", err)
	}
	return nil
}

// Budget implements Store: a quarter of each limit of a transaction.
func (b *Badger) Budget() Budget {
	return Budget{Bytes: b.limit.Bytes / budgetShare, Ops: b.limit.Ops / budgetShare}
}

// collectGarbage rewrites the files of the value log on every tick, while
// there is a file with enough garbage. An error is written to the log and the
// next tick tries again: the garbage takes space and breaks nothing.
func (b *Badger) collectGarbage(ctx context.Context, ticks <-chan time.Time) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticks:
		}
		for ctx.Err() == nil {
			err := b.rewriteLog()
			if errors.Is(err, badger.ErrNoRewrite) {
				break
			}
			if err != nil {
				b.log.Error("garbage collection of the value log failed", "error", err)
				break
			}
		}
	}
}

// rewriteLog rewrites one file of the value log, or returns ErrNoRewrite when
// no file has enough garbage. Badger writes the live values of the file again
// and deletes the file without a flush in between, and a power failure right
// after would lose them. It does not delete a file while an iterator is open,
// so one stays open until the values are on the disk.
func (b *Badger) rewriteLog() error {
	txn := b.db.NewTransaction(false)
	defer txn.Discard()
	options := badger.DefaultIteratorOptions
	options.PrefetchValues = false
	guard := txn.NewIterator(options)
	defer guard.Close()
	if err := b.db.RunValueLogGC(gcDiscardRatio); err != nil {
		return err
	}
	return b.flush()
}

// badgerLog passes what Badger reports to the log of the engine. The reports
// of its everyday work are left out.
type badgerLog struct {
	log *slog.Logger
}

func (l badgerLog) Errorf(format string, args ...any) {
	l.log.Error("badger reports an error", "text", fmt.Sprintf(format, args...))
}

func (l badgerLog) Warningf(format string, args ...any) {
	l.log.Warn("badger reports a warning", "text", fmt.Sprintf(format, args...))
}

func (l badgerLog) Infof(string, ...any)  {}
func (l badgerLog) Debugf(string, ...any) {}
