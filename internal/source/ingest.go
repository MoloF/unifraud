package source

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/MoloF/unifraud/internal/event"
)

// NameHTTP is the name of the source of the HTTP intake. No source of the
// config may have it.
const NameHTTP = "http"

// partitionHTTP is the partition of all its records. Kafka has no such one.
const partitionHTTP = -1

// Ingest is the source of the records that come over HTTP. ServeHTTP turns a
// request into records and waits; Run gathers the requests into batches. The
// answer goes out when the records of the request are written for good.
//
// A request waits until Run takes it, for as long as its client does: there is
// no queue to lose records from.
type Ingest struct {
	base
	linger time.Duration

	// requests hands a request over to Run.
	requests chan *request
	// stopped is closed at the end of Run: the requests that still wait are
	// refused.
	stopped chan struct{}
	// rest is the request whose records did not all go into the last batch.
	// It belongs to Run.
	rest *request
}

// NewIngest makes the HTTP intake. linger is engine.linger: how long a batch
// waits for more requests after its first one.
func NewIngest(linger time.Duration, options Options) *Ingest {
	i := &Ingest{linger: linger, requests: make(chan *request), stopped: make(chan struct{})}
	i.init(NameHTTP, options)
	return i
}

// Run hands over the records of the requests until ctx is done.
func (i *Ingest) Run(ctx context.Context, out chan<- *Batch) error {
	defer close(i.stopped)
	for {
		records, shares := i.collect(ctx)
		err := i.number(ctx, records)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			return fmt.Errorf("source %s: %w", i.name, err)
		}
		batch := NewBatch(i.name, nil, records)
		batch.prepare(shares)
		results, err := batch.Deliver(ctx, out)
		if errors.Is(err, ErrNotTaken) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("source %s: %w", i.name, err)
		}
		i.count(records, results)
		for n, s := range shares {
			s.request.reply.add(results[:s.records])
			results = results[s.records:]
			if s.request.sync {
				s.request.take(&batch.decided[n])
			}
			if !s.request.records.more() {
				close(s.request.done)
			}
		}
	}
}

// share is how many records of a batch in a row came with one request.
type share struct {
	request *request
	records int
}

// prepare makes the batch ready for the decisions its requests want: shares are
// the requests its records came with, in their order.
func (b *Batch) prepare(shares []share) {
	if !slices.ContainsFunc(shares, func(s share) bool { return s.request.sync }) {
		return
	}
	b.owners = make([]int, 0, len(b.Records))
	b.decided = make([]decided, len(shares))
	for n, s := range shares {
		b.decided[n] = decided{wanted: s.request.sync, room: s.request.room}
		for range s.records {
			b.owners = append(b.owners, n)
		}
	}
}

// collect waits for a request and gathers a batch: the batch is closed when
// linger is over or max_batch records are in it. A request with more records
// goes on in the next batches.
func (i *Ingest) collect(ctx context.Context) ([]event.Record, []share) {
	if i.rest == nil {
		select {
		case i.rest = <-i.requests:
		case <-ctx.Done():
			return nil, nil
		}
	}
	timer := time.NewTimer(i.linger)
	defer timer.Stop()
	var records []event.Record
	var shares []share
	for {
		before := len(records)
		for len(records) < i.maxBatch && i.rest.records.more() {
			records = append(records, i.rest.records.next())
		}
		shares = append(shares, share{i.rest, len(records) - before})
		if len(records) == i.maxBatch {
			if !i.rest.records.more() {
				i.rest = nil
			}
			return records, shares
		}
		i.rest = nil
		select {
		case i.rest = <-i.requests:
		case <-timer.C:
			return records, shares
		case <-ctx.Done():
			return nil, nil
		}
	}
}

// number gives the records their offsets: the numbers of a topic go on from
// its position in the storage. The position is read for every batch, so that
// the memory does not grow with the names of topics.
func (i *Ingest) number(ctx context.Context, records []event.Record) error {
	next := make(map[string]int64)
	for k := range records {
		topic := records[k].Topic
		offset, known := next[topic]
		if !known {
			var err error
			// A topic without a position starts from zero.
			if offset, _, err = ReadPosition(ctx, i.store, i.name, topic, partitionHTTP); err != nil {
				return err
			}
		}
		records[k].Offset = offset
		next[topic] = offset + 1
	}
	return nil
}
