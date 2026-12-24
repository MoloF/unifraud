package output

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/store"
)

// Options are what the outputs work with.
type Options struct {
	// Store holds the queues.
	Store store.Store
	// Stdout is the standard output of the process, the place of the outputs of
	// this type.
	Stdout io.Writer
	Log    *slog.Logger
	// Now is the clock of the server.
	Now func() time.Time
}

// Outbox is the queues of the messages on their way to the outputs. A message
// is put into the storage by the transaction of what it tells about, and the
// relay of its output takes it out after the output has it.
//
// Writes, Release and Follow belong to the processing loop. The rest is safe for
// concurrent use.
type Outbox struct {
	store store.Store
	log   *slog.Logger
	now   func() time.Time

	// stdout is one for all the outputs of this type.
	stdout *stream

	// mu guards the maps. What is in them stays until the end of the process: an
	// output that leaves the config and comes back goes on with its queue, and a
	// write that hangs is known to the next one who writes to the same place.
	mu     sync.Mutex
	queues map[string]*queue
	files  map[string]*stream
}

// Open reads what waits in the storage: how many messages every queue has, its
// last number and the time of its head. What it has read is then synced: after a
// failure the storage may show what the disk does not have yet, and what goes
// out must not be lost there.
func Open(ctx context.Context, options Options) (*Outbox, error) {
	o := &Outbox{
		store:  options.Store,
		log:    options.Log,
		now:    options.Now,
		stdout: newStream("", options.Stdout),
		queues: make(map[string]*queue),
		files:  make(map[string]*stream),
	}
	err := o.store.Scan(ctx, store.KeyPrefix(store.PrefixOutbox), nil, func(key, value []byte) (bool, error) {
		name, number, err := decodeKey(key)
		if err != nil {
			return false, err
		}
		q := o.queue(name)
		if q.depth == 0 {
			head, err := decodeEntry(key, value)
			if err != nil {
				return false, err
			}
			q.head, q.deleted = head.At, number-1
		}
		q.depth++
		q.last, q.border = number, number
		return true, nil
	})
	if err != nil {
		return nil, fmt.Errorf("the queues of the outputs: %w", err)
	}
	if err := o.store.Sync(ctx); err != nil {
		return nil, fmt.Errorf("the queues of the outputs: sync the storage: %w", err)
	}
	return o, nil
}

// queue returns the queue of an output, a new and empty one for a new name.
func (o *Outbox) queue(name string) *queue {
	o.mu.Lock()
	defer o.mu.Unlock()
	q := o.queues[name]
	if q == nil {
		q = newQueue(name, o.store, o.log, o.now)
		o.queues[name] = q
	}
	return q
}

// file returns the stream of a file.
func (o *Outbox) file(path string) *stream {
	o.mu.Lock()
	defer o.mu.Unlock()
	s := o.files[path]
	if s == nil {
		s = newStream(path, nil)
		o.files[path] = s
	}
	return s
}

// all returns the queues in the order of their names.
func (o *Outbox) all() []*queue {
	o.mu.Lock()
	defer o.mu.Unlock()
	queues := make([]*queue, 0, len(o.queues))
	for _, name := range slices.Sorted(maps.Keys(o.queues)) {
		queues = append(queues, o.queues[name])
	}
	return queues
}

// Follow takes the outputs of the config in force. A queue without an output
// stays in the storage, and the log is told once how much is left in it.
func (o *Outbox) Follow(outputs []config.Output) {
	for i := range outputs {
		o.queue(outputs[i].Name)
	}
	for _, q := range o.all() {
		listed := slices.ContainsFunc(outputs, func(described config.Output) bool { return described.Name == q.name })
		if left := q.follow(listed); left > 0 {
			o.log.LogAttrs(context.Background(), slog.LevelWarn, "messages wait for an output that is not in the config",
				slog.String("output", q.name), slog.Int("messages", left))
		}
	}
}

// Counts are what is known of the queue of an output.
type Counts struct {
	// Depth is how many messages wait.
	Depth int
	// OldestAge is how long the first of them has been waiting, 0 without any.
	OldestAge time.Duration
}

// Counts returns the counts of the outputs of the config. The age is taken now
// and not by the relay, so it grows also when the relay hangs.
func (o *Outbox) Counts() map[string]Counts {
	counts := make(map[string]Counts)
	for _, q := range o.all() {
		if c, listed := q.counts(o.now()); listed {
			counts[q.name] = c
		}
	}
	return counts
}

// Targets are the queues that take the messages of one kind from one pipeline.
type Targets []*queue

// Targets returns where the messages of a kind from a pipeline go. A filter that
// is empty takes everything.
func (o *Outbox) Targets(outputs []config.Output, kind, pipeline string) Targets {
	takes := func(filter []string, value string) bool {
		return len(filter) == 0 || slices.Contains(filter, value)
	}
	var targets Targets
	for i := range outputs {
		if takes(outputs[i].Kinds, kind) && takes(outputs[i].Pipelines, pipeline) {
			targets = append(targets, o.queue(outputs[i].Name))
		}
	}
	return targets
}

// Writes are the messages one transaction puts into the queues. The numbers it
// gives count only when Applied tells that the transaction has passed: after a
// refusal the next one gives the same numbers again.
type Writes struct {
	batch *store.Batch
	now   func() time.Time
	added []added
}

// added is what a transaction adds to a queue.
type added struct {
	queue *queue
	count int
	// first is the time of the first of the messages.
	first time.Time
}

// Writes returns the messages of the transaction that is being gathered in a
// batch. There is one transaction at a time.
func (o *Outbox) Writes(batch *store.Batch) *Writes {
	return &Writes{batch: batch, now: o.now}
}

// Put puts a message into the batch once for every target. id is the stable ID
// of the message, entity the ID of its entity and body its one line of JSON. The
// queues hold the same bytes.
func (w *Writes) Put(targets Targets, id, entity string, body []byte) error {
	if len(targets) == 0 {
		return nil
	}
	at := w.now()
	value, err := encodeEntry(id, entity, at, body)
	if err != nil {
		return err
	}
	for _, q := range targets {
		w.batch.Put(entryKey(q.name, w.next(q, at)), value)
	}
	return nil
}

// next returns the number of the next message of a queue.
func (w *Writes) next(q *queue, at time.Time) uint64 {
	for i := range w.added {
		if w.added[i].queue == q {
			w.added[i].count++
			return q.last + uint64(w.added[i].count)
		}
	}
	w.added = append(w.added, added{queue: q, count: 1, first: at})
	return q.last + 1
}

// Applied tells that the transaction is in the storage.
func (w *Writes) Applied() {
	for _, a := range w.added {
		a.queue.grow(a.count, a.first)
	}
	w.added = nil
}

// Release lets the relays have everything that is applied. It is called when
// the storage will not lose it any more, once for a unit of work: nobody outside
// must hear of a decision that a loss of power could take back.
func (o *Outbox) Release() {
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, q := range o.queues {
		q.release()
	}
}
