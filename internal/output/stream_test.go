package output

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/store"
)

func fileOf(name, path string) *config.Output {
	return &config.Output{
		Name: name, Type: config.OutputFile, Path: path,
		Batch: 10, Timeout: waitLimit, Retry: config.Retry{Min: time.Second, Max: 5 * time.Minute, Jitter: 0.2},
	}
}

func stdoutOf(name string) *config.Output {
	described := fileOf(name, "")
	described.Type = config.OutputStdout
	return described
}

// deliverAll writes messages, releases them and runs a relay until the queue is
// empty.
func (p *place) deliverAll(described *config.Output, count int) {
	p.t.Helper()
	p.deliver(described.Name, count)
	relay, err := p.box.NewRelay(described)
	if err != nil {
		p.t.Fatal(err)
	}
	work := start(p.t, relay)
	waitFor(p.t, "delivery", func() bool { return p.depth(described.Name) == 0 })
	work.stop()
}

func linesOf(numbers ...int) string {
	var text strings.Builder
	for _, number := range numbers {
		text.WriteString(bodyOf(number) + "\n")
	}
	return text.String()
}

func contentOf(t testing.TB, path string) string {
	t.Helper()
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(content)
}

// TestFile_append writes in several packs, by several relays and over a restart.
func TestFile_append(t *testing.T) {
	path := filepath.Join(t.TempDir(), "results.jsonl")
	described := fileOf("a", path)
	described.Batch = 2
	p := openPlace(t, newProbe(t, store.Budget{}))
	p.deliverAll(described, 3)
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if mode := info.Mode().Perm(); mode != 0o600 {
		t.Errorf("the mode of the file is %v, want 0600", mode)
	}
	if got := contentOf(t, path); got != linesOf(1, 2, 3) {
		t.Fatalf("the file has\n%s", got)
	}
	p.deliverAll(described, 1)
	p.reopen()
	p.deliverAll(described, 2)
	if got := contentOf(t, path); got != linesOf(1, 2, 3, 4, 5, 6) {
		t.Fatalf("the file has\n%s", got)
	}
	for _, line := range strings.Split(strings.TrimSuffix(contentOf(t, path), "\n"), "\n") {
		var object map[string]any
		if err := json.Unmarshal([]byte(line), &object); err != nil {
			t.Errorf("the line %s: %v", line, err)
		}
	}

	// A file that is moved away is followed by a new one.
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatal(err)
	}
	p.deliverAll(described, 1)
	if got := contentOf(t, path); got != linesOf(7) {
		t.Errorf("the new file has\n%s", got)
	}
}

// TestFile_torn has a file whose last line is not whole: the process was killed
// in the middle of a write, or something else writes there.
func TestFile_torn(t *testing.T) {
	path := filepath.Join(t.TempDir(), "results.jsonl")
	if err := os.WriteFile(path, []byte("{\"n\":0}\n{\"torn"), 0o644); err != nil {
		t.Fatal(err)
	}
	p := openPlace(t, newProbe(t, store.Budget{}))
	p.deliverAll(fileOf("a", path), 2)
	if got, want := contentOf(t, path), "{\"n\":0}\n{\"torn\n"+linesOf(1, 2); got != want {
		t.Errorf("the file has\n%s\nwant\n%s", got, want)
	}
}

// TestFile_missingDir has a path whose directory appears later.
func TestFile_missingDir(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "later")
	path := filepath.Join(directory, "results.jsonl")
	p := openPlace(t, newProbe(t, store.Budget{}))
	p.deliver("a", 2)
	relay, err := p.box.NewRelay(fileOf("a", path))
	if err != nil {
		t.Fatal(err)
	}
	attempts := 0
	relay.wait = func(context.Context, time.Duration) bool {
		if attempts++; attempts == 3 {
			p.checkKeys(keysOf("a", 1, 2)...)
			if err := os.Mkdir(directory, 0o700); err != nil {
				t.Error(err)
			}
		}
		return true
	}
	work := start(t, relay)
	waitFor(t, "delivery", func() bool { return p.depth("a") == 0 })
	work.stop()
	if attempts != 3 {
		t.Errorf("%d attempts have failed, want 3", attempts)
	}
	if got := contentOf(t, path); got != linesOf(1, 2) {
		t.Errorf("the file has\n%s", got)
	}
	if got := p.log.lines("messages are not delivered"); len(got) != 1 || !strings.Contains(got[0], "no such file or directory") {
		t.Errorf("the log has %v", got)
	}
}

// TestFile_blocked has a pipe that nobody reads: the attempts end by their
// timeout, there is one unfinished write, and what it writes at last is not
// written again.
func TestFile_blocked(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pipe")
	if err := syscall.Mkfifo(path, 0o600); err != nil {
		t.Fatal(err)
	}
	checkGoroutines(t)
	s := newStream(path, nil)
	to := &lines{output: "a", timeout: 20 * time.Millisecond, stream: s}
	messages := pack(3)
	if n, err := to.send(context.Background(), messages[:2]); n != 0 || !errors.Is(err, errWrite) {
		t.Fatalf("%d messages are written, error %v", n, err)
	}
	for range 5 {
		if n, err := to.send(context.Background(), messages); n != 0 || !errors.Is(err, errPreviousWrite) {
			t.Fatalf("%d messages are written, error %v", n, err)
		}
	}
	if got := writers(); got != 1 {
		t.Errorf("%d writes are unfinished, want 1", got)
	}
	reader, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reader.Close() }()
	to.timeout = waitLimit
	if n, err := to.send(context.Background(), messages); n != 2 || err != nil {
		t.Fatalf("the late write gives %d messages, error %v, want 2", n, err)
	}
	if n, err := to.send(context.Background(), messages[2:]); n != 1 || err != nil {
		t.Fatalf("%d messages are written, error %v, want 1", n, err)
	}
	want := linesOf(1, 2, 3)
	got := make([]byte, len(want)+100)
	n, err := reader.Read(got)
	if err != nil || string(got[:n]) != want {
		t.Errorf("the pipe has\n%s\nerror %v, want\n%s", got[:n], err, want)
	}
}

// writers counts the goroutines that write to a stream.
func writers() int {
	count := 0
	for _, stack := range goroutines() {
		if strings.Contains(stack, "(*stream).put") {
			count++
		}
	}
	return count
}

// gateWriter is a standard output whose reader may stop reading.
type gateWriter struct {
	mu sync.Mutex
	bytes.Buffer
	// entered gets a signal when a write has begun, and gate lets it go on. Both
	// are nil while the reader reads.
	entered, gate chan struct{}
	// limit is how many bytes the next write takes before it fails, -1 without a
	// failure.
	limit int
}

func (w *gateWriter) Write(text []byte) (int, error) {
	w.mu.Lock()
	entered, gate, limit := w.entered, w.gate, w.limit
	w.limit = -1
	w.mu.Unlock()
	if gate != nil {
		entered <- struct{}{}
		<-gate
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if limit >= 0 {
		n, _ := w.Buffer.Write(text[:limit])
		return n, syscall.ENOSPC
	}
	return w.Buffer.Write(text)
}

func (w *gateWriter) text() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.Buffer.String()
}

func (p *place) withStdout(out *gateWriter) {
	p.t.Helper()
	options := p.options()
	options.Stdout = out
	box, err := Open(context.Background(), options)
	if err != nil {
		p.t.Fatal(err)
	}
	p.box = box
}

// TestStdout_lines has two outputs of this type at once: they share one
// standard output, and their lines do not mix.
func TestStdout_lines(t *testing.T) {
	out := &gateWriter{limit: -1}
	p := openPlace(t, newProbe(t, store.Budget{}))
	p.withStdout(out)
	var running []*working
	for _, name := range []string{"a", "b"} {
		described := stdoutOf(name)
		described.Batch = 3
		relay, err := p.box.NewRelay(described)
		if err != nil {
			t.Fatal(err)
		}
		running = append(running, start(t, relay))
	}
	for range 20 {
		p.deliver("a", 2)
		p.deliver("b", 3)
	}
	waitFor(t, "delivery", func() bool { return p.depth("a")+p.depth("b") == 0 })
	for _, work := range running {
		work.stop()
	}
	got := strings.SplitAfter(strings.TrimSuffix(out.text(), "\n"), "\n")
	if len(got) != 100 {
		t.Fatalf("there are %d lines, want 100", len(got))
	}
	slices.Sort(got)
	want := make([]string, 0, 100)
	for number := range 100 {
		want = append(want, linesOf(number+1))
	}
	slices.Sort(want)
	for i := range want {
		if strings.TrimSuffix(got[i], "\n") != strings.TrimSuffix(want[i], "\n") {
			t.Fatalf("the line is %s, want %s", got[i], want[i])
		}
	}
}

// TestStdout_blocked stops the one who reads the standard output: nobody hangs
// with it, and nothing is written twice when it goes on.
func TestStdout_blocked(t *testing.T) {
	checkGoroutines(t)
	out := &gateWriter{limit: -1, entered: make(chan struct{}, 10), gate: make(chan struct{})}
	p := openPlace(t, newProbe(t, store.Budget{}))
	p.withStdout(out)
	p.deliver("a", 2)
	relayOf := func(name string, timeout time.Duration) *Relay {
		described := stdoutOf(name)
		described.Timeout = timeout
		relay, err := p.box.NewRelay(described)
		if err != nil {
			t.Fatal(err)
		}
		return relay
	}
	failed := make(chan struct{}, 100)
	relay := relayOf("a", 10*time.Millisecond)
	relay.wait = func(ctx context.Context, _ time.Duration) bool {
		failed <- struct{}{}
		return pause(ctx, time.Millisecond)
	}
	work := start(t, relay)
	receive(t, "write", out.entered)
	for range 3 {
		receive(t, "failure", failed)
	}
	// The relay ends though its write does not, and so does another output that
	// waits for the same place.
	work.stop()
	p.deliver("b", 1)
	other := relayOf("b", 10*time.Millisecond)
	other.wait = func(context.Context, time.Duration) bool { return false }
	if err := start(t, other).wait(); err != nil {
		t.Fatal(err)
	}
	if got := writers(); got != 1 {
		t.Errorf("%d writes are unfinished, want 1", got)
	}
	if got := p.log.lines("messages are not delivered"); len(got) != 2 ||
		!strings.Contains(got[0], errWrite.Error()) || !strings.Contains(got[1], errPreviousWrite.Error()) {
		t.Errorf("the log has %v", got)
	}

	// The reader goes on.
	out.mu.Lock()
	gate := out.gate
	out.entered, out.gate = nil, nil
	out.mu.Unlock()
	close(gate)
	p.deliver("a", 1)
	again := start(t, relayOf("a", waitLimit))
	waitFor(t, "delivery", func() bool { return p.depth("a") == 0 })
	again.stop()
	if got, want := out.text(), linesOf(1, 2, 4); got != want {
		t.Errorf("the output has\n%s\nwant\n%s", got, want)
	}
}

// TestStdout_torn breaks a write in the middle: the torn line spoils nothing but
// itself, and all of the pack goes again.
func TestStdout_torn(t *testing.T) {
	for _, limit := range []int{0, 5, len(linesOf(1)), len(linesOf(1)) + 5} {
		out := &gateWriter{limit: limit}
		p := openPlace(t, newProbe(t, store.Budget{}))
		p.withStdout(out)
		p.deliver("a", 2)
		relay, err := p.box.NewRelay(stdoutOf("a"))
		if err != nil {
			t.Fatal(err)
		}
		relay.wait = func(context.Context, time.Duration) bool { return true }
		work := start(t, relay)
		waitFor(t, "delivery", func() bool { return p.depth("a") == 0 })
		work.stop()
		want := linesOf(1, 2)[:limit]
		if want != "" && !strings.HasSuffix(want, "\n") {
			want += "\n"
		}
		want += linesOf(1, 2)
		if got := out.text(); got != want {
			t.Errorf("after %d bytes the output has\n%s\nwant\n%s", limit, got, want)
		}
	}
}
