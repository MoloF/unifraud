package output

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/MoloF/unifraud/internal/source"
	"github.com/MoloF/unifraud/internal/store"
)

// queue is the messages of one output. The loop adds them at the end, and the
// relay deletes them from the head; the numbers go without a gap.
type queue struct {
	name  string
	store store.Store
	// log is here and not in the relay, so that a new relay does not write its
	// lines more often.
	log *source.SparseLog

	// last is the number of the last message in the storage. It belongs to the
	// loop.
	last uint64
	// deleted is the number of the last message that is delivered and deleted.
	// It belongs to the relay at work. Reading starts after it: the storage keeps
	// the traces of deleted keys for a while, and a walk from the beginning would
	// go over all of them.
	deleted uint64
	// wake has a signal for the relay: the border has moved. One is enough, the
	// relay reads everything up to the border.
	wake chan struct{}

	mu sync.Mutex
	// border is the number of the last message the relay may send.
	border uint64
	depth  int
	// head is when the first message of the queue came into it.
	head time.Time
	// listed tells that the config has the output, and told that the log has
	// heard what is left in the queue without one.
	listed, told bool
}

func newQueue(name string, s store.Store, log *slog.Logger, now func() time.Time) *queue {
	return &queue{
		name:  name,
		store: s,
		log:   source.NewSparseLog(log.With(slog.String("output", name)), now),
		wake:  make(chan struct{}, 1),
	}
}

// grow adds the messages of a transaction that has passed.
func (q *queue) grow(count int, first time.Time) {
	q.last += uint64(count)
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.depth == 0 {
		q.head = first
	}
	q.depth += count
}

// release moves the border to the last message and wakes the relay. It waits
// for nobody.
func (q *queue) release() {
	q.mu.Lock()
	moved := q.border != q.last
	q.border = q.last
	q.mu.Unlock()
	if !moved {
		return
	}
	select {
	case q.wake <- struct{}{}:
	default:
		// The relay has not come for the last signal yet.
	}
}

// read returns the head of the queue: at most limit messages, and none after
// the border.
func (q *queue) read(ctx context.Context, limit int) ([]Message, error) {
	q.mu.Lock()
	border := q.border
	q.mu.Unlock()
	if q.deleted >= border {
		return nil, nil
	}
	var messages []Message
	prefix := store.KeyPrefix(store.PrefixOutbox, q.name)
	err := q.store.Scan(ctx, prefix, entryKey(q.name, q.deleted), func(key, value []byte) (bool, error) {
		message, err := decodeEntry(key, value)
		if err != nil {
			return false, err
		}
		if message.Number > border {
			return false, nil
		}
		messages = append(messages, message)
		return len(messages) < limit, nil
	})
	if err != nil {
		return nil, fmt.Errorf("the queue %s: %w", prefix, err)
	}
	if len(messages) > 0 {
		q.mu.Lock()
		q.head = messages[0].At
		q.mu.Unlock()
	}
	return messages, nil
}

// delete deletes the first messages of a pack that read returned: the ones the
// output has. Several transactions do it when one would be over the budget of
// the storage. Nothing is synced: what a failure brings back is sent again.
func (q *queue) delete(ctx context.Context, pack []Message, delivered int) error {
	budget := q.store.Budget()
	batch, from := store.NewBatch(), 0
	for i := range delivered {
		batch.Delete(entryKey(q.name, pack[i].Number))
		full := budget.Bytes > 0 && batch.Size() >= budget.Bytes || budget.Ops > 0 && int64(batch.Len()) >= budget.Ops
		if !full && i+1 < delivered {
			continue
		}
		if err := q.store.Apply(ctx, batch); err != nil {
			return fmt.Errorf("delete %s and what follows: %w", entryKey(q.name, pack[from].Number), err)
		}
		q.shrink(pack, from, i+1)
		batch, from = store.NewBatch(), i+1
	}
	return nil
}

// shrink takes away the messages of a pack that are deleted, from one place of
// it to another.
func (q *queue) shrink(pack []Message, from, to int) {
	q.deleted = pack[to-1].Number
	q.mu.Lock()
	defer q.mu.Unlock()
	q.depth -= to - from
	// After the whole pack the next message is not known until it is read. It
	// is no older than the last one here.
	q.head = pack[min(to, len(pack)-1)].At
}

// follow notes whether the config has the output. For a queue that has lost its
// output it returns once how many messages are left in it.
func (q *queue) follow(listed bool) (left int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !listed && !q.told {
		left = q.depth
	}
	q.listed, q.told = listed, !listed
	return left
}

func (q *queue) counts(now time.Time) (counts Counts, listed bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.depth == 0 {
		return Counts{}, q.listed
	}
	return Counts{Depth: q.depth, OldestAge: max(now.Sub(q.head), 0)}, q.listed
}
