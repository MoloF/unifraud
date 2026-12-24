package engine

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/store"
)

// clock is a clock the test moves.
type clock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *clock) add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// hanging is an engine whose storage holds every batch until the test lets it
// go, with a clock and ticks of the watchdog that the test gives.
type hanging struct {
	*running
	*gate
	t       *testing.T
	log     *logBuffer
	records *recordLog
	clock   *clock
	ticks   chan time.Time
	period  time.Duration
}

func newHanging(t *testing.T, limit string) *hanging {
	t.Helper()
	// The files of the watchdog go to the directory of the test.
	t.Setenv("TMPDIR", t.TempDir())
	storage := newProbe(newMemory(t, store.Budget{}))
	h := &hanging{
		t: t, log: &logBuffer{}, records: newRecordLog("main", "t"), clock: &clock{now: serverTime},
		ticks: make(chan time.Time), gate: newGate(storage),
	}
	cfg := loadConfig(t, "engine: {watchdog: "+limit+"}\n"+oneConfig("", `{}`))
	o := options(cfg, storage, map[string]*recordLog{"main": h.records}, h.log)
	o.Now = h.clock.Now
	e, err := New(context.Background(), o)
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	e.watchdog.ticker = func(period time.Duration) (<-chan time.Time, func()) {
		h.period = period
		return h.ticks, func() {}
	}
	e.watchdog.sample = func(_ context.Context, path string) error {
		return os.WriteFile(path, []byte("sample"), 0o600)
	}
	h.running = run(t, e)
	return h
}

// look makes the watchdog look at the loop and waits until it has: it takes
// the second tick only when it is done with the first one.
func (h *hanging) look() {
	h.t.Helper()
	for range 2 {
		select {
		case h.ticks <- h.clock.Now():
		case <-time.After(waitLimit):
			h.t.Fatal("the watchdog takes no ticks")
		}
	}
}

// waitIdle waits until the loop has no unit at work.
func (h *hanging) waitIdle() {
	h.t.Helper()
	w := h.engine.watchdog
	waitFor(h.t, "end of the unit", func() bool {
		w.mu.Lock()
		defer w.mu.Unlock()
		return w.started.IsZero()
	})
}

func (h *hanging) trips(want int) {
	h.t.Helper()
	if lines := h.log.lines("the processing loop hangs"); len(lines) != want {
		h.t.Fatalf("%d lines about a loop that hangs, want %d: %v", len(lines), want, lines)
	}
	if got := h.engine.Counts().WatchdogTrips; got != uint64(want) {
		h.t.Errorf("%d trips are counted, want %d", got, want)
	}
}

func TestWatchdog(t *testing.T) {
	checkGoroutines(t)
	h := newHanging(t, "10s")
	defer h.lift()
	h.look()
	if h.period != 2500*time.Millisecond {
		t.Errorf("the loop is looked at every %v, want a quarter of the limit", h.period)
	}
	// The input is empty: the loop waits and does not hang.
	h.clock.add(time.Hour)
	h.look()
	h.trips(0)

	// It does not hang after a unit that was fast either.
	h.records.add(orderBody(1, "1"))
	receive(t, "batch in the storage", h.held)
	h.release <- struct{}{}
	h.waitIdle()
	h.clock.add(time.Hour)
	h.look()
	h.trips(0)

	h.records.add(orderBody(2, "1"))
	receive(t, "batch in the storage", h.held)
	// The time goes from the start of the unit and not from the last one.
	h.look()
	h.clock.add(10 * time.Second)
	h.look()
	h.trips(0)
	h.clock.add(time.Second)
	h.look()
	h.trips(1)
	// One hang is told once, however long it is.
	h.clock.add(time.Hour)
	h.look()
	h.look()
	h.trips(1)

	var line struct {
		Level, Stacks, Sample string
		Running               time.Duration
	}
	if err := json.Unmarshal([]byte(h.log.lines("the processing loop hangs")[0]), &line); err != nil {
		t.Fatal(err)
	}
	if line.Level != "WARN" || line.Running != 11*time.Second {
		t.Errorf("the line has the level %s and the time %v, want WARN and 11s", line.Level, line.Running)
	}
	stacks, err := os.ReadFile(line.Stacks)
	if err != nil {
		t.Fatalf("read the stacks: %v", err)
	}
	if !strings.Contains(string(stacks), "engine.(*merge).apply") {
		t.Errorf("the stacks do not show where the loop is:\n%s", stacks)
	}
	if name := filepath.Base(line.Stacks); !strings.HasPrefix(name, "unifraud-stacks-") || !strings.HasSuffix(name, ".txt") {
		t.Errorf("the stacks are in %s", name)
	}
	if info, err := os.Stat(line.Stacks); err != nil || info.Mode().Perm() != 0o600 {
		t.Errorf("the file of the stacks: %v, error %v; want one only its user reads", info.Mode(), err)
	}
	if sample, err := os.ReadFile(line.Sample); err != nil || string(sample) != "sample" {
		t.Errorf("the sample is %q, error %v", sample, err)
	}

	// After a unit that is done the next one may be told about.
	h.release <- struct{}{}
	h.records.add(orderBody(3, "1"))
	receive(t, "batch in the storage", h.held)
	h.look()
	h.trips(1)
	h.clock.add(time.Minute)
	h.look()
	h.trips(2)
	h.release <- struct{}{}
	h.stop()
}

func TestWatchdog_off(t *testing.T) {
	checkGoroutines(t)
	h := newHanging(t, "0")
	defer h.lift()
	h.records.add(orderBody(1, "1"))
	receive(t, "batch in the storage", h.held)
	h.clock.add(time.Hour)
	select {
	case h.ticks <- h.clock.Now():
		t.Error("a watchdog that is off looks at the loop")
	case <-time.After(20 * time.Millisecond):
	}
	h.trips(0)
	h.release <- struct{}{}
	h.stop()
}

// TestWatchdog_shortLimit has a limit whose quarter is no time: a ticker of the
// library would panic.
func TestWatchdog_shortLimit(t *testing.T) {
	w := newWatchdog(3*time.Nanosecond, newLog(&logBuffer{}), time.Now, newCounters())
	var period time.Duration
	w.ticker = func(d time.Duration) (<-chan time.Time, func()) {
		period = d
		return newTicker(d)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	w.run(ctx)
	if period != time.Millisecond {
		t.Errorf("the loop is looked at every %v, want 1ms", period)
	}
}

// TestWatchdog_sampleFails has a tool that does not work: the stacks are there
// all the same, and no empty file is left.
func TestWatchdog_sampleFails(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)
	log := &logBuffer{}
	w := newWatchdog(time.Second, newLog(log), time.Now, newCounters())
	w.sample = func(context.Context, string) error { return errors.New("no such tool") }
	w.report(context.Background(), time.Minute)
	lines := log.lines("the processing loop hangs")
	if len(lines) != 1 || !strings.Contains(lines[0], "no such tool") || !strings.Contains(lines[0], `"stacks":"`) {
		t.Errorf("lines %v", lines)
	}
	files, err := os.ReadDir(dir)
	if err != nil || len(files) != 1 {
		t.Errorf("%d files are left, error %v; want the stacks alone", len(files), err)
	}
}

// TestSampleProcess runs the tool of the system for real, where it is.
func TestSampleProcess(t *testing.T) {
	if runtime.GOOS != "darwin" || testing.Short() {
		t.Skip("the tool is a part of macOS and takes seconds")
	}
	path := filepath.Join(t.TempDir(), "sample.txt")
	ctx, cancel := context.WithTimeout(context.Background(), sampleTimeout)
	defer cancel()
	if err := sampleProcess(ctx, path); err != nil {
		t.Fatalf("sample: %v", err)
	}
	if text, err := os.ReadFile(path); err != nil || !strings.Contains(string(text), "Call graph") {
		t.Errorf("the sample has %d bytes, error %v", len(text), err)
	}
}
