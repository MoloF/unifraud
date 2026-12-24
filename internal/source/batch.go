package source

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/route"
)

// Batch is a part of a stream that the handler writes to the storage.
//
// The handler first calls Take; when it is false, the batch is left alone. Then
// the handler puts Starts into its store.Batch, then what the records gave and
// the position after them, see PutPosition: when it splits a batch, every part
// carries the positions after its last records. On the way it calls Decided or
// Omitted for the records that Wants names. After Apply and Sync it calls Ack,
// and when it could not write the batch, Fail: exactly one of the two and once.
// None of these calls blocks.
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
	// stopped is closed when the source stops.
	stopped <-chan struct{}

	// owners tells for every record the place in decided of the request it
	// came with; nil when no request of the batch wants decisions.
	owners []int
	// decided gathers the decisions. It belongs to the handler until the
	// answer: a source that has waited for the answer too long goes away and
	// never looks at it.
	decided []decided
}

// Result is what became of a record: the numbers a source counts and answers a
// request with. The events and labels themselves stay with the handler.
type Result struct {
	Outcome route.Outcome
	// Events and Labels are how many of them the record gave.
	Events int
	Labels int
	// Err tells why the record failed; it is nil for other outcomes.
	Err *route.Error
}

// decided are the decisions on the records of one request in a batch.
type decided struct {
	wanted bool
	// room is how many bytes of decisions the reply to the request still
	// takes.
	room    int
	list    []json.RawMessage
	omitted int
}

type answer struct {
	results []Result
	err     error
}

// ErrNotTaken means that the source stopped before the handler took a batch: the
// position is where it was, and the next source reads the same records.
var ErrNotTaken = errors.New("the source stopped before the handler took the batch")

// NewBatch makes a batch of a source.
func NewBatch(source string, starts []Position, records []event.Record) *Batch {
	// The answer has a place to lie in, so the handler never waits for the
	// source.
	return &Batch{Source: source, Starts: starts, Records: records, answers: make(chan answer, 1)}
}

// Take is the first call of the handler. It is false when the source has been
// stopped meanwhile: the batch is not processed then, and nothing else is
// called.
func (b *Batch) Take() bool {
	select {
	case <-b.stopped:
		b.answer(answer{err: ErrNotTaken})
		return false
	default:
		return true
	}
}

// Wants tells whether the request the record came with waits for the decisions
// on it. It is safe for concurrent use.
func (b *Batch) Wants(record int) bool {
	return b.owners != nil && b.decided[b.owners[record]].wanted
}

// Takes tells whether the reply to the request of a record still has room for a
// decision. Once it is false it stays so, and the decisions on the records of
// the request need not be encoded for it.
func (b *Batch) Takes(record int) bool {
	return b.Wants(record) && b.decided[b.owners[record]].room > 0
}

// Omitted counts a decision that Decided is not called for.
func (b *Batch) Omitted(record int) {
	if b.Wants(record) {
		b.decided[b.owners[record]].omitted++
	}
}

// Decided gives the request of a record a decision on it, one object of JSON
// that nobody changes later. The calls go in the order of the records and
// before Ack. Decisions above the limit of a reply are counted and dropped.
func (b *Batch) Decided(record int, decision []byte) {
	if !b.Wants(record) {
		return
	}
	d := &b.decided[b.owners[record]]
	if len(decision) > d.room {
		// The reply holds the first decisions without a gap: a smaller one
		// does not come after one that is dropped.
		d.room = 0
		d.omitted++
		return
	}
	d.room -= len(decision)
	d.list = append(d.list, decision)
}

// Ack tells the source that the batch is written for good. results are what
// the records gave, one for each and in their order.
func (b *Batch) Ack(results []Result) {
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

// Deliver hands the batch over and waits for the answer. A batch that is
// taken is brought to its end after ctx is done too, but not for longer than
// answerTimeout; ErrNotTaken means nothing of the batch is written.
func (b *Batch) Deliver(ctx context.Context, out chan<- *Batch) ([]Result, error) {
	// With both cases ready select would take any of them.
	if ctx.Err() != nil {
		return nil, ErrNotTaken
	}
	b.stopped = ctx.Done()
	select {
	case out <- b:
	case <-ctx.Done():
		return nil, ErrNotTaken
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
