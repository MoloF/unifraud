package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/store"
)

// learning is the config of a pipeline that trains its model by itself, often and on few
// rows.
func learning(head string) string {
	return head + `routes:
  - name: orders
    topics: [t]
    event: {id: =body.id, time: =body.at, type: orders.created, entity: {type: user, id: =body.user}, attrs: {amount: =body.amount}}
pipelines:
  - name: user-orders
    entity_type: user
    features:
      - {name: orders_1h, agg: count, window: 1h}
      - {name: amount_1h, agg: sum, value: e.amount, window: 1h}
    model: {iforest: {trees: 20, sample: 64}, train: {every: 100ms, min_samples: 200}}
    rules:
      - {name: big, when: e.amount >= 100, score: 0.1}
`
}

// purchases are orders of users of their own, with amounts from 0 to 99.
func purchases(from, count int) string {
	var lines strings.Builder
	for i := from; i < from+count; i++ {
		fmt.Fprintf(&lines, `{"id": "p%d", "at": %q, "user": "u%d", "amount": %d}`+"\n",
			i, time.Date(2026, 3, 14, 9, 0, i%3000, 0, time.UTC).Format(time.RFC3339), i, i*37%100)
	}
	return lines.String()
}

// scoredDecision is what the test looks at in a decision with a score.
type scoredDecision struct {
	Score  float64
	Models []struct {
		Version, Role, Algo, Error string
		Score                      *float64
	}
	Reasons []struct{ Kind, Name string }
}

// TestRun_learns starts the process, gives it events and does nothing else: it gathers the
// sample, trains the first model, and its score, its version and its features come with
// the decisions. The next process on the same data goes on with the same model.
func TestRun_learns(t *testing.T) {
	checkGoroutines(t)
	path := writeConfig(t, learning(disk(t.TempDir())))
	p := startProcess(t, path, settings{})
	if a := p.post("t?sync=1", purchases(0, 1000)); a.err != nil || a.status != http.StatusOK {
		t.Fatalf("answer %d, error %v", a.status, a.err)
	}
	number := 10_000
	ask := func(p *process) scoredDecision {
		t.Helper()
		number++
		a := p.post("t?sync=1", fmt.Sprintf(`{"id": "o%d", "at": "2026-03-14T10:26:53Z", "user": "o%[1]d", "amount": 5000}`, number))
		var reply struct{ Decisions []scoredDecision }
		if a.err != nil || a.status != http.StatusOK || json.Unmarshal([]byte(a.body), &reply) != nil || len(reply.Decisions) != 1 {
			t.Fatalf("answer %d %s, error %v", a.status, a.body, a.err)
		}
		return reply.Decisions[0]
	}
	var got scoredDecision
	waitFor(t, "score of a model", func() bool {
		got = ask(p)
		return len(got.Models) > 0
	})
	first := got.Models[0]
	if first.Role != "champion" || first.Algo != "iforest" || first.Score == nil || *first.Score < 0.9 || got.Score != *first.Score {
		t.Errorf("the decision is %+v", got)
	}
	if len(got.Reasons) != 2 || got.Reasons[0].Name != "big" || got.Reasons[1].Kind != "feature" || got.Reasons[1].Name != "amount_1h" {
		t.Errorf("the reasons are %+v", got.Reasons)
	}
	p.stop()
	if lines := p.log.lines(`"level":"ERROR"`); len(lines) != 0 {
		t.Errorf("the log has errors: %q", lines)
	}
	next := startProcess(t, path, settings{})
	if again := ask(next); len(again.Models) == 0 || again.Models[0].Version != first.Version || again.Models[0].Role != "champion" {
		t.Errorf("the next process decides by %+v, want the champion %s", again.Models, first.Version)
	}
	next.stop()
}

// TestRun_brokenModels has a storage whose registry of models or whose counters of the
// sample are spoiled: the process does not start, and tells the key and not the value.
func TestRun_brokenModels(t *testing.T) {
	for _, tt := range []struct{ key, value string }{
		{"mr/user-orders", `{"v":1,"pipeline":"do-not-show"}`},
		{"vn/user-orders", `{"v":1,"schema_hash":"do-not-show"`},
	} {
		t.Run(tt.key, func(t *testing.T) {
			checkGoroutines(t)
			directory := t.TempDir()
			saved := openDirectory(t, directory)
			writes := store.NewBatch()
			writes.Put([]byte(tt.key), []byte(tt.value))
			if err := errors.Join(saved.Apply(context.Background(), writes), saved.Close()); err != nil {
				t.Fatal(err)
			}
			code, stdout, stderr := runToFail("-c", writeConfig(t, learning(disk(directory)+"server: {listen: '127.0.0.1:0'}\n")))
			if code != exitFailure || stdout != "" || !strings.Contains(stderr, tt.key) || strings.Contains(stderr, "do-not-show") {
				t.Errorf("exit code %d, want %d\nstdout: %s\nstderr: %s", code, exitFailure, stdout, stderr)
			}
			saved = openDirectory(t, directory)
			defer saved.Close()
			if got := dump(t, saved); len(got) != 1 || got[tt.key] != tt.value {
				t.Errorf("the storage has %q", got)
			}
		})
	}
}

// TestRun_reloadReadErrorOfModels has a storage that does not read when a signal brings
// other features to a pipeline, which needs its registry then. The process must not live
// on deaf to the next signals: it ends with the code 1 and the error.
func TestRun_reloadReadErrorOfModels(t *testing.T) {
	checkGoroutines(t)
	broken := errors.New("disk is broken")
	var fails atomic.Bool
	text := strings.Replace(learning("storage: {in_memory: true}\n"), "every: 100ms", "every: 0", 1)
	path := writeConfig(t, text)
	p := startProcess(t, path, settings{beforeGet: func() error {
		if fails.Load() {
			return broken
		}
		return nil
	}})
	fails.Store(true)
	if err := os.WriteFile(path, []byte(strings.Replace(text, "agg: count, window: 1h", "agg: count, window: 2h", 1)), 0o600); err != nil {
		t.Fatal(err)
	}
	p.reloads <- syscall.SIGHUP
	if code := p.wait(); code != exitFailure {
		t.Errorf("exit code %d, want %d", code, exitFailure)
	}
	if lines := p.log.lines(broken.Error()); len(lines) != 1 || !strings.Contains(lines[0], `"level":"ERROR"`) || !strings.Contains(lines[0], "mr/user-orders") {
		t.Errorf("the log tells of the storage in %q, want one error", lines)
	}
}

// guarded is a storage that holds the pass of training at the rows of its sample, and
// notes when it is closed and whether anybody uses it afterwards.
type guarded struct {
	store.Store
	held, release chan struct{}
	arrive        func()
	closed, late  atomic.Bool
}

func (g *guarded) Get(ctx context.Context, key []byte) ([]byte, bool, error) {
	g.note()
	return g.Store.Get(ctx, key)
}

func (g *guarded) Scan(ctx context.Context, prefix, after []byte, visit func(key, value []byte) (bool, error)) error {
	g.note()
	if strings.HasPrefix(string(prefix), "v/user-orders/r/") {
		g.arrive()
		<-g.release
	}
	g.note()
	return g.Store.Scan(ctx, prefix, after, visit)
}

func (g *guarded) note() {
	if g.closed.Load() {
		g.late.Store(true)
	}
}

func (g *guarded) Close() error {
	g.closed.Store(true)
	return g.Store.Close()
}

// TestRun_stopDuringPass stops the process while a pass of training reads the storage: the
// storage closes after the pass, and the code is 0.
func TestRun_stopDuringPass(t *testing.T) {
	checkGoroutines(t)
	g := &guarded{held: make(chan struct{}), release: make(chan struct{})}
	g.arrive = sync.OnceFunc(func() { close(g.held) })
	release := sync.OnceFunc(func() { close(g.release) })
	defer release()
	stops, listening, code := make(chan os.Signal, 1), make(chan string, 1), make(chan int, 1)
	path, log := writeConfig(t, learning(disk(t.TempDir()))), &logBuffer{}
	go func() {
		code <- runEngine([]string{"-c", path}, io.Discard, log, noEnv, system{
			notify: func() (stop, reload <-chan os.Signal, off func()) { return stops, nil, func() {} },
			openStore: func(settings config.Storage, log *slog.Logger) (store.Store, error) {
				under, err := openStore(settings, log)
				g.Store = under
				return g, err
			},
			listen: func(string) (net.Listener, error) {
				listener, err := net.Listen("tcp", "127.0.0.1:0")
				if err == nil {
					listening <- "http://" + listener.Addr().String()
				}
				return listener, err
			},
		})
	}()
	p := &process{t: t, log: log, code: code, url: <-listening}
	if a := p.post("t?sync=1", purchases(0, 1000)); a.err != nil || a.status != http.StatusOK {
		t.Fatalf("answer %d, error %v", a.status, a.err)
	}
	select {
	case <-g.held:
	case <-time.After(waitLimit):
		t.Fatal("no pass has begun")
	}
	stops <- syscall.SIGTERM
	waitFor(t, "end of the loop", func() bool { return len(goroutinesIn("engine.(*Engine).loop")) == 0 })
	time.Sleep(50 * time.Millisecond)
	if g.closed.Load() {
		t.Error("the storage is closed, and the pass still reads it")
	}
	release()
	if got := p.wait(); got != exitOK || !g.closed.Load() || g.late.Load() {
		t.Errorf("exit code %d; the storage is closed: %t, used after that: %t\n%s", got, g.closed.Load(), g.late.Load(), log)
	}
}
