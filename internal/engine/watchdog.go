package engine

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"runtime"
	"runtime/pprof"
	"strconv"
	"sync"
	"time"
)

const (
	// leastCheck is the shortest time between two looks at the loop: a
	// quarter of a tiny engine.watchdog would be no time at all.
	leastCheck = time.Millisecond
	// sampleTimeout is how long the tool that samples the process may work.
	sampleTimeout = 10 * time.Second
)

// watchdog looks at the loop from a goroutine of its own. When a unit of work
// takes longer than the limit, it saves the stacks of all goroutines and says so
// in the log, once for a unit. It never stops the process.
//
// The time goes from the start of the unit: while the input is empty, the loop
// waits and does not hang.
type watchdog struct {
	limit    time.Duration
	log      *slog.Logger
	now      func() time.Time
	counters *counters
	// ticker tells when to look; it returns the function that stops it.
	ticker func(period time.Duration) (<-chan time.Time, func())
	// sample writes a sample of the process into a file; nil where the
	// system has no tool for it.
	sample func(ctx context.Context, path string) error

	mu sync.Mutex
	// started is when the unit at work began; zero between units.
	started time.Time
	// tripped tells that the unit at work is reported already.
	tripped bool
}

func newWatchdog(limit time.Duration, log *slog.Logger, now func() time.Time, c *counters) *watchdog {
	w := &watchdog{limit: limit, log: log, now: now, counters: c, ticker: newTicker}
	if runtime.GOOS == "darwin" {
		w.sample = sampleProcess
	}
	return w
}

func newTicker(period time.Duration) (<-chan time.Time, func()) {
	ticker := time.NewTicker(period)
	return ticker.C, ticker.Stop
}

// begin and end tell that the loop has taken a unit and that it is done.
func (w *watchdog) begin() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.started, w.tripped = w.now(), false
}

func (w *watchdog) end() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.started = time.Time{}
}

// run looks at the loop until ctx is done. A limit of zero turns the watchdog
// off.
func (w *watchdog) run(ctx context.Context) {
	if w.limit <= 0 {
		return
	}
	ticks, stop := w.ticker(max(w.limit/4, leastCheck))
	defer stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticks:
			if took, hangs := w.look(); hangs {
				w.report(ctx, took)
			}
		}
	}
}

// look tells whether the unit at work is over the limit and not reported yet.
func (w *watchdog) look() (time.Duration, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.started.IsZero() || w.tripped {
		return 0, false
	}
	took := w.now().Sub(w.started)
	if took <= w.limit {
		return 0, false
	}
	w.tripped = true
	return took, true
}

func (w *watchdog) report(ctx context.Context, took time.Duration) {
	w.counters.tripped()
	attrs := []slog.Attr{slog.Duration("running", took)}
	stacks, err := saveStacks()
	if err != nil {
		attrs = append(attrs, slog.Any("error", err))
	} else {
		attrs = append(attrs, slog.String("stacks", stacks))
	}
	if w.sample != nil {
		sampled, err := w.saveSample(ctx)
		if err != nil {
			attrs = append(attrs, slog.Any("sample_error", err))
		} else {
			attrs = append(attrs, slog.String("sample", sampled))
		}
	}
	w.log.LogAttrs(ctx, slog.LevelWarn, "the processing loop hangs", attrs...)
}

// saveStacks writes the stacks of all goroutines into a new file that only the
// user of the process reads, and returns its path.
func saveStacks() (path string, err error) {
	file, err := os.CreateTemp("", "unifraud-stacks-*.txt")
	if err != nil {
		return "", fmt.Errorf("save the stacks: %w", err)
	}
	err = pprof.Lookup("goroutine").WriteTo(file, 2)
	if closed := file.Close(); err == nil {
		err = closed
	}
	if err != nil {
		return "", fmt.Errorf("save the stacks: %w", err)
	}
	return file.Name(), nil
}

func (w *watchdog) saveSample(ctx context.Context) (string, error) {
	file, err := os.CreateTemp("", "unifraud-sample-*.txt")
	if err != nil {
		return "", fmt.Errorf("sample the process: %w", err)
	}
	if err := file.Close(); err != nil {
		return "", fmt.Errorf("sample the process: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, sampleTimeout)
	defer cancel()
	if err := w.sample(ctx, file.Name()); err != nil {
		// What the tool did not write to the end is of no use.
		_ = os.Remove(file.Name())
		return "", fmt.Errorf("sample the process: %w", err)
	}
	return file.Name(), nil
}

// sampleProcess runs the tool of macOS that shows what the threads of a process
// do, the ones outside of Go too.
func sampleProcess(ctx context.Context, path string) error {
	const seconds = "3"
	command := exec.CommandContext(ctx, "/usr/bin/sample", strconv.Itoa(os.Getpid()), seconds, "-file", path)
	// A child of the tool may keep its output open after it is killed.
	command.WaitDelay = time.Second
	return command.Run()
}
