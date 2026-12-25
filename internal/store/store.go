package store

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Store is the storage of the engine: five operations and the budget it tells
// its writers. Get and Scan may run in parallel with Apply, and Apply may run
// in several goroutines: every batch is atomic.
//
// A context that is done stops an operation before it starts and a Scan
// between two keys. A batch that is being applied is not interrupted.
type Store interface {
	// Get returns the value of a key, and false when there is no such key.
	// The value belongs to the caller.
	Get(ctx context.Context, key []byte) (value []byte, found bool, err error)
	// Scan walks the keys with a prefix in the ascending order of their
	// bytes and calls visit for each. The walk starts after the key "after",
	// or from the beginning of the prefix when it is nil, and stops when
	// visit returns false or an error; the error is returned as it is. The
	// walk sees one state of the storage: a batch applied meanwhile is not
	// in it. The key and the value are valid only until visit returns, and
	// visit does not change them.
	Scan(ctx context.Context, prefix, after []byte, visit func(key, value []byte) (bool, error)) error
	// Apply writes a batch: all of its operations or none. An empty batch
	// does nothing.
	Apply(ctx context.Context, batch *Batch) error
	// Sync flushes to the disk everything applied before the call.
	Sync(ctx context.Context) error
	// Close flushes the data to the disk and closes the storage. It waits
	// for the operations that are running, so visit of a Scan must not call
	// it. Every operation after it returns ErrClosed.
	Close() error

	// Budget is the size at which a writer closes a batch and starts
	// another one. The storage itself never splits a batch.
	Budget() Budget
}

// Budget is the size of a batch a writer aims at. A zero field sets no
// budget.
type Budget struct {
	// Bytes is compared with Batch.Size.
	Bytes int64
	// Ops is compared with Batch.Len.
	Ops int64
}

// MaxKeyLen is the longest key, in bytes. Badger takes no longer one, and the
// storage in memory follows it, so that a key that passes in a test passes on
// the disk too.
const MaxKeyLen = 65000

var (
	// ErrClosed is returned by every operation after Close.
	ErrClosed = errors.New("the storage is closed")
	// ErrBatchTooBig is returned by Apply for a batch over the limit of a
	// transaction. Nothing of the batch is written.
	ErrBatchTooBig = errors.New("the batch is over the limit of a transaction")
	// ErrGet marks an error of Get in the error of a function that reads a
	// value and decodes it: the storage has failed. Without the mark it is the
	// value that is wrong.
	ErrGet = errors.New("the storage has failed")
	// ErrInvalidKey is returned for an empty key and by Apply for a key
	// longer than MaxKeyLen.
	ErrInvalidKey = errors.New("invalid key")
)

// opOverhead is what an operation costs in a transaction beside its key and
// value: Badger counts 2 bytes of flags and 10 bytes for the version of the
// key. A value that goes to the value log Badger counts as a short pointer;
// in the size of a batch every value counts in full, so that a writer closes
// a batch by the data it holds. The limit of a transaction is looked at with
// the count of Badger, see Badger.transactionSize.
const opOverhead = 12

// operation is one line of a batch: a value to write or a key to delete.
type operation struct {
	key    []byte
	value  []byte
	hasTTL bool
	ttl    time.Duration
	delete bool
}

func (o *operation) size() int64 {
	return int64(len(o.key)+len(o.value)) + opOverhead
}

// Batch is a list of writes and deletions that Apply takes as one. When a key
// is in it several times, the last operation holds and the batch keeps only
// that one. A Batch keeps the slices it is given: the caller does not change
// them until the batch is applied. It is not safe for concurrent use.
type Batch struct {
	ops []operation
	// places tells where the operation of a key stands in ops.
	places map[string]int
	size   int64
}

// NewBatch returns an empty batch.
func NewBatch() *Batch {
	return &Batch{places: make(map[string]int)}
}

// Put writes a value that stays until it is overwritten or deleted.
func (b *Batch) Put(key, value []byte) {
	b.add(operation{key: key, value: value})
}

// PutTTL writes a value that disappears when ttl passes after the batch is
// applied, by the clock of the server. Badger keeps the moment in whole
// seconds and drops the fraction, so there a value may disappear up to a
// second early.
func (b *Batch) PutTTL(key, value []byte, ttl time.Duration) {
	b.add(operation{key: key, value: value, hasTTL: true, ttl: ttl})
}

// Delete deletes a key. A key that is not in the storage is not an error.
func (b *Batch) Delete(key []byte) {
	b.add(operation{key: key, delete: true})
}

func (b *Batch) add(op operation) {
	if place, ok := b.places[string(op.key)]; ok {
		b.size += op.size() - b.ops[place].size()
		b.ops[place] = op
		return
	}
	b.places[string(op.key)] = len(b.ops)
	b.ops = append(b.ops, op)
	b.size += op.size()
}

// Len is the number of operations, one for each key of the batch.
func (b *Batch) Len() int {
	return len(b.ops)
}

// Size is what a writer compares with its budget: the bytes of the keys and
// values and a constant for each operation. It is never below what the batch
// takes in a transaction.
func (b *Batch) Size() int64 {
	return b.size
}

// check finds the keys no implementation takes, before anything is written.
func (b *Batch) check() error {
	for i := range b.ops {
		switch length := len(b.ops[i].key); {
		case length == 0:
			return fmt.Errorf("%w: it is empty", ErrInvalidKey)
		case length > MaxKeyLen:
			return fmt.Errorf("%w: it has %d bytes, the limit is %d", ErrInvalidKey, length, MaxKeyLen)
		}
	}
	return nil
}
