package source

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

// SparseLog writes a line of one kind at most once in logEvery and counts in
// it what it held back, so that a stream of broken records or a broker that is
// down does not fill the log. The message is the kind: messages are constants,
// so there are few of them.
type SparseLog struct {
	log *slog.Logger
	now func() time.Time

	mu    sync.Mutex
	kinds map[string]*kindOfLine
}

type kindOfLine struct {
	written time.Time
	// held is what happened since the line was written.
	held int
}

// NewSparseLog returns a SparseLog over a log and a clock.
func NewSparseLog(log *slog.Logger, now func() time.Time) *SparseLog {
	return &SparseLog{log: log, now: now, kinds: make(map[string]*kindOfLine)}
}

// Write tells that something happened count times. The line has the number of
// times since the previous line of its kind.
func (l *SparseLog) Write(level slog.Level, message string, count int, attrs ...slog.Attr) {
	total, ok := l.take(message, count)
	if !ok {
		return
	}
	attrs = append([]slog.Attr{slog.Int("count", total)}, attrs...)
	l.log.LogAttrs(context.Background(), level, message, attrs...)
}

func (l *SparseLog) take(message string, count int) (total int, ok bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	kind := l.kinds[message]
	if kind == nil {
		kind = &kindOfLine{}
		l.kinds[message] = kind
	}
	kind.held += count
	now := l.now()
	if !kind.written.IsZero() && now.Sub(kind.written) < logEvery {
		return 0, false
	}
	total = kind.held
	kind.written, kind.held = now, 0
	return total, true
}
