package engine

import (
	"context"
	"errors"
	"log/slog"

	"github.com/MoloF/unifraud/internal/output"
	"github.com/MoloF/unifraud/internal/source"
)

// slot is a source or a relay at work. Its goroutine always ends after cancel,
// and done is closed then.
type slot struct {
	cancel context.CancelFunc
	done   chan struct{}
}

func (s *slot) ended() bool {
	select {
	case <-s.done:
		return true
	default:
		return false
	}
}

// newSlot runs a source or a relay until ctx is done or the slot is cancelled.
// previous is the last slot of the same name, or nil: the new one runs only after
// the end of the previous one. A slot that is cancelled while it waits ends after
// the previous one too, so whoever waits for the last slot of a name waits for
// them all.
func newSlot(ctx context.Context, previous *slot, run func(ctx context.Context)) *slot {
	ctx, cancel := context.WithCancel(ctx)
	started := &slot{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(started.done)
		defer cancel()
		if previous != nil {
			<-previous.done
			if ctx.Err() != nil {
				return
			}
		}
		run(ctx)
	}()
	return started
}

// retire cancels the slots whose names are gone from the config, and the ones
// that others take the place of. It waits for none of them: a silent broker or
// receiver would hold the whole input.
func retire(slots map[string]*slot, stays, replaced func(name string) bool) {
	for name, last := range slots {
		if !stays(name) || replaced(name) {
			last.cancel()
		}
		// The slot of a name that is gone is kept until it ends: the name may
		// come back meanwhile.
		if !stays(name) && last.ended() {
			delete(slots, name)
		}
	}
}

// failure is why a source cannot go on.
type failure struct {
	source string
	err    error
}

// startSource starts a source. Two sources of one name would share the
// partitions of a group and write the same positions, so previous is its last
// slot.
func (e *Engine) startSource(ctx context.Context, s source.Source, previous *slot) *slot {
	return newSlot(ctx, previous, func(ctx context.Context) {
		e.counters.started(s)
		err := s.Run(ctx, e.batches)
		e.counters.ended(s)
		if err == nil || errors.Is(err, errNotWritten) {
			return
		}
		failed := failure{source: s.Name(), err: err}
		if ctx.Err() == nil {
			select {
			case e.failures <- failed:
				return
			default:
				// Another failure ends the process already.
			}
		}
		e.logFailure(ctx, failed)
	})
}

// logFailure tells of a source whose failure does not end the process: the
// process is ending without it, or nobody waits for the records of the source any
// more. They are read again from their position.
func (e *Engine) logFailure(ctx context.Context, failed failure) {
	e.log.LogAttrs(ctx, slog.LevelWarn, "a source ended with an error", slog.String("source", failed.source), slog.Any("error", failed.err))
}

// startRelay starts a relay. Two relays of one queue would send it twice and out
// of order, so previous is the last slot of the output.
func (e *Engine) startRelay(ctx context.Context, r *output.Relay, previous *slot) *slot {
	return newSlot(ctx, previous, func(ctx context.Context) {
		err := r.Run(ctx)
		if err == nil {
			return
		}
		// Unlike a source, a relay fails with the storage only. That ends the
		// process whoever has met it, also a relay that is not needed any more.
		select {
		case e.broken <- err:
		default:
			// Another error ends the process already.
			e.log.LogAttrs(ctx, slog.LevelWarn, "a relay ended with an error", slog.Any("error", err))
		}
	})
}
