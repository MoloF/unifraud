package source

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/route"
)

// Batch is a part of a stream that the handler writes to the storage.
//
// The handler puts Starts into its store.Batch first, then what the records
// gave and the position after them, see PutPosition: when it splits a batch,
// every part carries the positions after its last records. After Apply and
// Sync it calls Ack, and when it could not write the batch, Fail: exactly one
// of the two and once. Neither of them blocks.
type Batch struct {
	// Source is the name of the source.
	Source string
	// Starts are the positions from which partitions are read and which the
	// storage does not have yet. A batch may hold them alone.
	Starts []Position
	// Records are in the order of the source; there are no more of them
	// than engine.max_batch.
	Records []event.Record

	answers chan answer
}

type answer struct {
	results []route.Result
	err     error
}

var errNotTaken = errors.New("the source stopped before the handler took the batch")

func newBatch(source string, starts []Position, records []event.Record) *Batch {
	// The answer has a place to lie in, so the handler never waits for the
	// source.
	return &Batch{Source: source, Starts: starts, Records: records, answers: make(chan answer, 1)}
}

// Ack tells the source that the batch is written for good. results are what
// the routes gave, one for each record and in their order.
func (b *Batch) Ack(results []route.Result) {
	if len(results) != len(b.Records) {
		b.answer(answer{err: fmt.Errorf("the handler gave %d results for %d records", len(results), len(b.Records))})
		return
	}
	b.answer(answer{results: results})
}

// Fail tells the source that the batch is not written. The source stops with
// this error: its next start reads the records again.
func (b *Batch) Fail(err error) {
	b.answer(answer{err: fmt.Errorf("the batch failed: %w", err)})
}

func (b *Batch) answer(a answer) {
	select {
	case b.answers <- a:
	default:
		// The first answer holds.
	}
}

// deliver hands the batch over and waits for the answer. A batch that is
// taken is brought to its end after ctx is done too, but not for longer than
// answerTimeout; errNotTaken means the handler has not seen the batch.
func (b *Batch) deliver(ctx context.Context, out chan<- *Batch) ([]route.Result, error) {
	// With both cases ready select would take any of them.
	if ctx.Err() != nil {
		return nil, errNotTaken
	}
	select {
	case out <- b:
	case <-ctx.Done():
		return nil, errNotTaken
	}
	select {
	case a := <-b.answers:
		return a.results, a.err
	case <-ctx.Done():
	}
	timer := time.NewTimer(answerTimeout)
	defer timer.Stop()
	select {
	case a := <-b.answers:
		return a.results, a.err
	case <-timer.C:
		return nil, fmt.Errorf("the handler gave no answer to a batch in %v after the stop", answerTimeout)
	}
}
