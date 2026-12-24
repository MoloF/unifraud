package source

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/route"
	"github.com/MoloF/unifraud/internal/store"
)

// The tests of this package run one after another: they look at the goroutines
// of the process.

// waitLimit is how long a test waits for what must happen. It is far above
// what any step takes, so that a busy machine does not fail a test.
const waitLimit = 60 * time.Second

// errKilled stands for the death of the process in the middle of a batch.
var errKilled = errors.New("killed")

// waitFor waits until a condition holds and fails the test when it does not in
// waitLimit.
func waitFor(t testing.TB, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(waitLimit)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatalf("no %s in %v", what, waitLimit)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// checkGoroutines fails the test when a goroutine of a source or of a client of
// Kafka is alive after everything the test started is closed. It is called
// first, so its check runs last.
func checkGoroutines(t testing.TB) {
	t.Helper()
	t.Cleanup(func() {
		if t.Failed() {
			return
		}
		var left []string
		deadline := time.Now().Add(10 * time.Second)
		for {
			left = left[:0]
			stacks := make([]byte, 4<<20)
			stacks = stacks[:runtime.Stack(stacks, true)]
			for _, stack := range strings.Split(string(stacks), "\n\n") {
				if strings.Contains(stack, "/pkg/kgo.") || strings.Contains(stack, "internal/source.(*") {
					left = append(left, stack)
				}
			}
			if len(left) == 0 {
				return
			}
			if time.Now().After(deadline) {
				t.Errorf("%d goroutines are left:\n%s", len(left), strings.Join(left, "\n\n"))
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	})
}

// logBuffer collects the lines of the log.
type logBuffer struct {
	mu   sync.Mutex
	data bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.data.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.data.String()
}

// lines returns the lines that hold a text.
func (b *logBuffer) lines(text string) []string {
	var found []string
	for _, line := range strings.Split(b.String(), "\n") {
		if strings.Contains(line, text) {
			found = append(found, line)
		}
	}
	return found
}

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

// loadConfig reads the text of a config through the loader, with its defaults
// and its check.
func loadConfig(t testing.TB, text string) *config.Config {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	loaded, _, err := config.Load(path, func(string) (string, bool) { return "", false })
	if err != nil {
		t.Fatalf("load config: %v\n%s", err, text)
	}
	return loaded
}

// handler does what the loop of the engine does with a batch: it writes the
// results of the routes, the records of the DLQ and the positions with one
// Apply and acknowledges the batch. It lives through restarts of the source,
// as the storage does.
type handler struct {
	t      testing.TB
	store  store.Store
	routes *route.Set
	ttl    time.Duration
	now    func() time.Time

	mu sync.Mutex
	// kill is called for every batch before it is written and after that:
	// true ends the batch there with errKilled.
	kill func(b *Batch, written bool) bool
	// decide gives the decisions on a record; nil gives none.
	decide func(record event.Record) [][]byte
	// sparing tells that the handler makes no decision a reply has no room
	// for.
	sparing bool
	// batches are the batches that were written, in order.
	batches []*Batch
	// written are the records of those batches, by their coordinates, with
	// the number of times each was written.
	written map[string]int
	// items are the events and labels of those batches, in order.
	items []route.Item
}

func newHandler(t testing.TB, s store.Store, loaded *config.Config, now func() time.Time) *handler {
	t.Helper()
	routes, err := route.New(loaded.Routes, loaded.Engine.MaxBatch)
	if err != nil {
		t.Fatalf("compile routes: %v", err)
	}
	return &handler{t: t, store: s, routes: routes, ttl: loaded.Storage.DLQTTL, now: now, written: make(map[string]int)}
}

func coordinates(topic string, partition int32, offset int64) string {
	return fmt.Sprintf("%s/%d/%d", topic, partition, offset)
}

// handle takes one batch, writes it and answers it.
func (h *handler) handle(b *Batch) {
	if b.Take() {
		h.write(b)
	}
}

// write writes one batch that is taken and answers it.
func (h *handler) write(b *Batch) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.kill != nil && h.kill(b, false) {
		b.Fail(errKilled)
		return
	}
	writes := store.NewBatch()
	for _, start := range b.Starts {
		PutPosition(writes, b.Source, start)
	}
	results := make([]Result, len(b.Records))
	var items []route.Item
	for i, record := range b.Records {
		mapped := h.routes.Map(record)
		results[i] = Result{Outcome: mapped.Outcome, Err: mapped.Err}
		if failure := mapped.Err; failure != nil {
			PutDeadLetter(writes, DeadLetter{Record: record, Route: failure.Route, Error: failure.Error(), At: h.now()}, h.ttl)
		}
		items = append(items, mapped.Items...)
		for _, item := range mapped.Items {
			if item.Event != nil {
				results[i].Events++
			} else {
				results[i].Labels++
			}
		}
		if h.decide != nil && b.Wants(i) {
			for _, decision := range h.decide(record) {
				if h.sparing && !b.Takes(i) {
					b.Omitted(i)
					continue
				}
				b.Decided(i, decision)
			}
		}
		PutPosition(writes, b.Source, Position{Topic: record.Topic, Partition: record.Partition, Next: record.Offset + 1})
	}
	if err := h.store.Apply(context.Background(), writes); err != nil {
		b.Fail(err)
		return
	}
	h.batches = append(h.batches, b)
	h.items = append(h.items, items...)
	for _, record := range b.Records {
		h.written[coordinates(record.Topic, record.Partition, record.Offset)]++
	}
	if h.kill != nil && h.kill(b, true) {
		b.Fail(errKilled)
		return
	}
	b.Ack(results)
}

// setKill changes what kills a batch; nil lets every batch through.
func (h *handler) setKill(kill func(b *Batch, written bool) bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.kill = kill
}

// setStore gives the handler the storage that is opened again.
func (h *handler) setStore(s store.Store) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.store = s
}

// lastBatch returns the batch that was written last.
func (h *handler) lastBatch() *Batch {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.batches[len(h.batches)-1]
}

// count returns how many different records are written.
func (h *handler) count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.written)
}

// once checks that exactly the given records are written, each once.
func (h *handler) once(want []string) {
	h.t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	wanted := make(map[string]bool, len(want))
	for _, name := range want {
		wanted[name] = true
		if h.written[name] != 1 {
			h.t.Errorf("record %s is written %d times, want once", name, h.written[name])
		}
	}
	for name, times := range h.written {
		if !wanted[name] {
			h.t.Errorf("record %s is written %d times, want never", name, times)
		}
	}
}

// entities returns the entity IDs of the written events and labels, in order.
func (h *handler) entities() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	var ids []string
	for _, item := range h.items {
		if item.Event != nil {
			ids = append(ids, item.Event.Entity.ID)
		} else {
			ids = append(ids, "label "+item.Label.Entity.ID)
		}
	}
	return ids
}

// waitOnce waits for as many records as given and checks them.
func (h *handler) waitOnce(want []string) {
	h.t.Helper()
	waitFor(h.t, fmt.Sprintf("%d written records", len(want)), func() bool { return h.count() >= len(want) })
	h.once(want)
}

// running is a source with its handler at work.
type running struct {
	t      testing.TB
	source Source
	cancel context.CancelFunc
	done   chan struct{}
	err    error
}

// run starts a source and gives its batches to the handler. The test ends the
// source with stop or waits for its end with wait; what is left is stopped
// after the test.
func run(t testing.TB, source Source, h *handler) *running {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	r := &running{t: t, source: source, cancel: cancel, done: make(chan struct{})}
	batches := make(chan *Batch)
	handled := make(chan struct{})
	go func() {
		defer close(handled)
		for b := range batches {
			h.handle(b)
		}
	}()
	go func() {
		defer close(r.done)
		r.err = source.Run(ctx, batches)
		close(batches)
		<-handled
	}()
	t.Cleanup(func() {
		cancel()
		<-r.done
	})
	return r
}

// wait waits for the end of the source and returns its error.
func (r *running) wait() error {
	r.t.Helper()
	select {
	case <-r.done:
		return r.err
	case <-time.After(waitLimit):
		r.t.Fatalf("the source did not end in %v", waitLimit)
		return nil
	}
}

// stop ends the source, which must take it as no error.
func (r *running) stop() {
	r.t.Helper()
	r.cancel()
	if err := r.wait(); err != nil {
		r.t.Fatalf("the stopped source returned %v", err)
	}
}

func newLog(out *logBuffer) *slog.Logger {
	return slog.New(slog.NewJSONHandler(out, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

// savedPosition returns the position in the storage, or -1.
func savedPosition(t testing.TB, s store.Store, source, topic string, number int32) int64 {
	t.Helper()
	next, found, err := ReadPosition(context.Background(), s, source, topic, number)
	if err != nil {
		t.Fatalf("read position: %v", err)
	}
	if !found {
		return -1
	}
	return next
}

// deadLetters returns the records of the DLQ in the order of their keys.
func deadLetters(t testing.TB, s store.Store) []DeadLetter {
	t.Helper()
	var letters []DeadLetter
	err := s.Scan(context.Background(), store.KeyPrefix(store.PrefixDLQ), nil, func(_, value []byte) (bool, error) {
		letter, err := ReadDeadLetter(value)
		letters = append(letters, letter)
		return true, err
	})
	if err != nil {
		t.Fatalf("scan the DLQ: %v", err)
	}
	return letters
}
