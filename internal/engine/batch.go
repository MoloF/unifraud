package engine

import (
	"context"
	"errors"
	"fmt"

	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/model"
	"github.com/MoloF/unifraud/internal/output"
	"github.com/MoloF/unifraud/internal/route"
	"github.com/MoloF/unifraud/internal/source"
	"github.com/MoloF/unifraud/internal/store"
)

// errNotWritten marks the error a source gets for its batch. The loop ends with
// the same error and returns it: the source has not failed.
var errNotWritten = errors.New("the loop has not written the batch")

// process writes what a batch gives and answers its source. After an error the
// storage holds the effect of the records before some place of the batch and the
// position of that place, and the loop must not go on: the states in memory are
// ahead of the storage.
func (e *Engine) process(ctx context.Context, b *source.Batch) error {
	// A source that is stopped reads the records again from their position,
	// or another source does in its place.
	if !b.Take() {
		return nil
	}
	results, err := e.write(ctx, b)
	if err != nil {
		err = fmt.Errorf("batch of source %s: %w", b.Source, err)
		b.Fail(fmt.Errorf("%w: %w", errNotWritten, err))
		return err
	}
	b.Ack(results)
	return nil
}

// write processes the records of a batch by waves and writes what they give
// for good.
func (e *Engine) write(ctx context.Context, b *source.Batch) ([]source.Result, error) {
	m := &merge{
		engine: e, batch: b, results: make([]source.Result, 0, len(b.Records)),
		hours: newHours(e.store), messages: newMessages(),
	}
	m.open()
	for _, start := range b.Starts {
		source.PutPosition(m.writes, b.Source, start)
	}
	done := make([]work, len(b.Records))
	for from := 0; from < len(b.Records); {
		to, err := e.wave(ctx, b, from, done)
		if err != nil {
			return nil, err
		}
		e.counters.addWork(b.Source, done[from:to])
		for i := from; i < to; i++ {
			if err := m.add(ctx, i, &done[i]); err != nil {
				return nil, err
			}
			// The events of a record go as soon as they are merged.
			done[i] = work{}
		}
		from = to
		// A batch within the budget is one chunk. In a bigger one the
		// values that are not committed must not pile up until its end.
		if m.applied {
			if err := m.commit(ctx); err != nil {
				return nil, err
			}
		}
	}
	if err := m.commit(ctx); err != nil {
		return nil, err
	}
	if err := e.sync(ctx); err != nil {
		return nil, err
	}
	e.outbox.Release()
	e.countStates()
	return m.results, nil
}

// merge puts what the records of a batch gave into chunks, in the order of the
// records. A chunk is one transaction: it holds the whole effect of its records
// and the positions after them, so the storage is right after every chunk.
type merge struct {
	engine  *Engine
	batch   *source.Batch
	results []source.Result
	// writes is the chunk that is being filled, and queued are the messages in it
	// for the outputs.
	writes   *store.Batch
	queued   *output.Writes
	hours    *hours
	messages *messages
	// decision is a buffer: a decision costs no allocation on its way to the
	// models.
	decision model.Decided
	// applied tells that a chunk of the batch is in the storage already.
	applied bool
}

// open starts another chunk.
func (m *merge) open() {
	m.writes = store.NewBatch()
	m.queued = m.engine.outbox.Writes(m.writes)
}

// add puts in what a record gave, and closes the chunk when it reaches the
// budget of the storage.
func (m *merge) add(ctx context.Context, record int, w *work) error {
	from := &m.batch.Records[record]
	result := source.Result{Outcome: w.mapped.Outcome, Err: w.mapped.Err}
	for _, item := range w.mapped.Items {
		if item.Event != nil {
			result.Events++
		} else {
			result.Labels++
		}
	}
	if w.mapped.Outcome == route.Failed {
		source.PutDeadLetter(m.writes, source.DeadLetter{
			Record: *from, Route: w.mapped.Err.Route, Error: w.mapped.Err.Error(), At: m.engine.now(),
		}, m.engine.fixed.Storage.DLQTTL)
	}
	for i := range w.jobs {
		if err := m.addJob(ctx, record, &w.jobs[i]); err != nil {
			return err
		}
	}
	m.results = append(m.results, result)
	// The position goes as it is, below the saved one too: a log that was
	// truncated or created again starts from a lower offset.
	source.PutPosition(m.writes, m.batch.Source, source.Position{Topic: from.Topic, Partition: from.Partition, Next: from.Offset + 1})

	budget := m.engine.store.Budget()
	if budget.Bytes > 0 && m.writes.Size() >= budget.Bytes || budget.Ops > 0 && int64(m.writes.Len()) >= budget.Ops {
		return m.apply(ctx)
	}
	return nil
}

func (m *merge) addJob(ctx context.Context, record int, j *job) error {
	if j.repeated {
		return nil
	}
	m.writes.Put(j.storeKey, j.value)
	pipeline := j.pipeline.file.Name
	if err := m.hours.add(ctx, m.writes, pipeline, j); err != nil {
		return err
	}
	if j.decided {
		m.decision = model.Decided{
			Time: j.event.Time, Key: j.key, EventType: j.event.Type, Vector: j.vector, Scores: j.scores,
			FlagAt: j.pipeline.policy.flagAt, ActAt: j.pipeline.policy.actAt,
		}
		if err := j.pipeline.models.Add(m.writes, &m.decision); err != nil {
			return err
		}
	}
	if !j.hasMessage() {
		return nil
	}
	stored, emitted := j.verdict.rawLevel != event.LevelNone, j.emitted()
	if !stored && !emitted && !m.batch.Takes(record) {
		m.batch.Omitted(record)
		return nil
	}
	id, message, err := m.messages.encode(j)
	if err != nil {
		return err
	}
	if stored {
		ttl := m.engine.fixed.Storage.DecisionTTL
		m.writes.PutTTL(decisionKey(pipeline, id), message, ttl)
		m.writes.PutTTL(decisionIndexKey(pipeline, j.key, id), nil, ttl)
	}
	if emitted {
		if err := m.queued.Put(j.pipeline.decisions, id, j.event.Entity.ID, message); err != nil {
			return err
		}
	}
	m.batch.Decided(record, message)
	return nil
}

// apply writes the chunk and opens another one.
func (m *merge) apply(ctx context.Context) error {
	if err := m.hours.put(m.writes); err != nil {
		return err
	}
	for _, p := range m.engine.setup.pipelines {
		if err := p.models.Put(m.writes); err != nil {
			return err
		}
	}
	if m.writes.Len() == 0 {
		return nil
	}
	if err := m.engine.store.Apply(ctx, m.writes); err != nil {
		return fmt.Errorf("write to the storage: %w", err)
	}
	m.queued.Applied()
	m.open()
	m.applied = true
	return nil
}

// commit writes the chunk at the end of a wave. Everything the shards and the
// counters gave is in the storage after it, and only then the values in memory
// that stand for it may go.
func (m *merge) commit(ctx context.Context) error {
	if err := m.apply(ctx); err != nil {
		return err
	}
	m.hours.committed()
	for _, p := range m.engine.setup.pipelines {
		p.cache.Committed()
	}
	return nil
}
