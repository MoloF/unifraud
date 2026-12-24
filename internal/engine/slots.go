package engine

import (
	"context"
	"errors"
	"log/slog"

	"github.com/MoloF/unifraud/internal/source"
)

// slot is a source at work. Its goroutine always ends after cancel, and done is
// closed then.
type slot struct {
	source source.Source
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

// failure is why a source cannot go on.
type failure struct {
	source string
	err    error
}

// start runs a source until ctx is done or the slot is cancelled. previous is
// the last slot of the same name, or nil: two sources of one name would share
// the partitions of a group and write the same positions, so the new one reads
// only after the end of the previous one. A slot that is cancelled while it
// waits ends after the previous one too, so whoever waits for the last slot of
// a name waits for them all.
func (e *Engine) start(ctx context.Context, s source.Source, previous *slot) *slot {
	ctx, cancel := context.WithCancel(ctx)
	started := &slot{source: s, cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(started.done)
		defer cancel()
		if previous != nil {
			<-previous.done
			if ctx.Err() != nil {
				return
			}
		}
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
	}()
	return started
}

// logFailure tells of a source whose failure does not end the process: the
// process is ending without it, or nobody waits for the records of the source any
// more. They are read again from their position.
func (e *Engine) logFailure(ctx context.Context, failed failure) {
	e.log.LogAttrs(ctx, slog.LevelWarn, "a source ended with an error", slog.String("source", failed.source), slog.Any("error", failed.err))
}
