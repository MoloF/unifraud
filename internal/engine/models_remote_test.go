package engine

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/MoloF/unifraud/internal/store"
)

// connections counts the connections a service has open.
type connections struct {
	mu   sync.Mutex
	open map[net.Conn]bool
	// most is the greatest number of them at once, and made is how many there were.
	most, made int
}

func (c *connections) watch(of net.Conn, state http.ConnState) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch state {
	case http.StateNew:
		c.open[of] = true
		c.made++
		c.most = max(c.most, len(c.open))
	case http.StateClosed, http.StateHijacked:
		delete(c.open, of)
	}
}

func (c *connections) now() (open, made int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.open), c.made
}

// newScoring starts a service of an external model.
func newScoring(t testing.TB, handler http.HandlerFunc) (*httptest.Server, *connections) {
	t.Helper()
	seen := &connections{open: make(map[net.Conn]bool)}
	server := httptest.NewUnstartedServer(handler)
	server.Config.ConnState = seen.watch
	server.Start()
	t.Cleanup(server.Close)
	return server, seen
}

// answerOf is a service that gives every vector the same raw score.
func answerOf(raw float64) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		_, _ = fmt.Fprintf(w, `{"model_name":"m","outputs":[{"name":"score","shape":[1,1],"datatype":"FP64","data":[%v]}]}`, raw)
	}
}

// withUsual adds the usual ranges to a bundle.
func withUsual(t testing.TB, bundle []byte) []byte {
	t.Helper()
	var file object
	if err := json.Unmarshal(bundle, &file); err != nil {
		t.Fatal(err)
	}
	stats := object{"p01": 0, "p25": 1, "p50": 2, "p75": 3, "p99": 4}
	file["manifest"].(object)["feature_stats"] = object{"amount_1h": stats, "orders_1h": stats}
	return encoded(t, file)
}

// TestEngine_remoteChampion has a champion behind HTTP that answers in one way or another.
// A good answer goes through the calibration of the bundle into the decision. After any
// other one the rules decide, and the decision and the counters tell what went wrong. The
// service hears of an event once.
func TestEngine_remoteChampion(t *testing.T) {
	const rules = "    rules: [{name: some, when: e.amount > 5, score: 0.3}, {name: scored, when: score > 0, score: 0}]\n"
	for _, tt := range []struct {
		name string
		// answer is nil for a service that does not answer in time.
		answer http.HandlerFunc
		// failure is empty for a good answer.
		failure string
	}{
		{"a score", answerOf(1.5), ""},
		{"late", nil, "timeout"},
		{"code 500", func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "no", http.StatusInternalServerError) }, "error"},
		{"not JSON", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "<html>") }, "error"},
		{"not a number", func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, `{"outputs":[{"datatype":"FP64","data":["NaN"]}]}`)
		}, "error"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			checkGoroutines(t)
			const events = 7
			var mu sync.Mutex
			asked := map[string]int{}
			// The selfcheck of the upload gets its answer.
			good, late := true, make(chan struct{})
			service, seen := newScoring(t, func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				if err != nil {
					return
				}
				mu.Lock()
				first := good
				if !first {
					asked[string(body)]++
				}
				mu.Unlock()
				switch {
				case first:
					answerOf(1.5)(w, r)
				case tt.answer == nil:
					<-late
				default:
					tt.answer(w, r)
				}
			})
			release := sync.OnceFunc(func() { close(late) })
			defer release()
			storage := newMemory(t, store.Budget{})
			timeout := "60s"
			if tt.answer == nil {
				timeout = "20ms"
			}
			// The upload does not wait for the time of a decision.
			section := `{algo: remote, remote: {timeout: %s}}`
			r := run(t, newEngine(t, loadConfig(t, modelConfig(fmt.Sprintf(section, "60s"), rules)), storage, nil))
			r.register("v1", remoteFile(t, described(r.engine), "v1", service.URL+"/secret-path", 1.5))
			if err := r.engine.Reload(t.Context(), loadConfig(t, modelConfig(fmt.Sprintf(section, timeout), rules))); err != nil {
				t.Fatal(err)
			}
			mu.Lock()
			good = false
			mu.Unlock()

			bodies := make([]string, events)
			for i := range bodies {
				bodies[i] = anEvent(i, float64(10+i))
			}
			status, text, err := post(serve(t, r.engine), "t?sync=1", strings.Join(bodies, "\n"))
			if err != nil || status != http.StatusOK {
				t.Fatalf("answer %d %s, error %v", status, text, err)
			}
			want, score, fired := "v1 champion remote 0.75 of 1.5", 0.75, []string{"some", "scored"}
			if tt.failure != "" {
				want, score, fired = "v1 champion remote "+tt.failure, 0.3, []string{"some"}
			}
			stored := decisionsBy(t, storage)
			if len(stored) != events {
				t.Errorf("%d decisions on %d events", len(stored), events)
			}
			for id, d := range stored {
				if got := said(d); !slices.Equal(got, []string{want}) || d.Score != score || !slices.Equal(d.Rules, fired) {
					t.Errorf("decision on %s: the models said %q, the score is %v, the rules are %q; want %q, %v and %q", id, got, d.Score, d.Rules, want, score, fired)
				}
			}
			counts := r.engine.Counts().Pipelines["user-orders"]
			failed := map[string]uint64{"error": counts.ModelErrors, "timeout": counts.ModelTimeouts, "schema_mismatch": counts.SchemaMismatches}
			for kind, count := range failed {
				if want := map[bool]uint64{true: events}[kind == tt.failure]; count != want {
					t.Errorf("%d failures of the kind %s, want %d", count, kind, want)
				}
			}
			release()
			r.stop()
			mu.Lock()
			defer mu.Unlock()
			if len(asked) != events {
				t.Errorf("the service was asked about %d vectors, want %d", len(asked), events)
			}
			for body, times := range asked {
				if times != 1 {
					t.Errorf("the service was asked %d times about %s", times, body)
				}
			}
			scored := registryIn(t, storage).Versions[0].Scored
			if want := map[bool]int64{true: events}[tt.failure == ""]; scored != want {
				t.Errorf("the registry counts %d scores, want %d", scored, want)
			}
			waitFor(t, "end of the connections", func() bool { open, _ := seen.now(); return open == 0 })
		})
	}
}

// TestEngine_connectionsOfTheRefused has the storage turn down the change that brings an
// external model, new or out of the archive. The check has called its service, and nothing
// is left of that while the engine works on.
func TestEngine_connectionsOfTheRefused(t *testing.T) {
	checkGoroutines(t)
	storage := &tap{Store: newMemory(t, store.Budget{})}
	r := run(t, newEngine(t, loadConfig(t, modelConfig(`{max_challengers: 1, train: {every: 0}}`)), storage, nil))
	service, seen := newScoring(t, answerOf(1))
	file := func(version string) []byte { return remoteFile(t, described(r.engine), version, service.URL, 1) }
	r.register("v1", file("v1"))
	r.register("v2", file("v2"))
	if err := r.engine.ArchiveModel(t.Context(), "user-orders", "v2"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "end of the connections of v2", func() bool { open, _ := seen.now(); return open == 1 })
	storage.set(func(operation, _ string) error {
		if operation == "apply" {
			return fmt.Errorf("apply: %w", store.ErrBatchTooBig)
		}
		return nil
	})
	for name, change := range map[string]func() error{
		"registration": func() error {
			_, err := r.engine.RegisterModel(t.Context(), "user-orders", file("v3"))
			return err
		},
		"promotion": func() error { return r.engine.PromoteModel(t.Context(), "user-orders", "v2") },
	} {
		_, before := seen.now()
		if err := change(); !errors.Is(err, store.ErrBatchTooBig) {
			t.Errorf("%s: error %v, want the one of the storage", name, err)
		}
		if _, made := seen.now(); made == before {
			t.Errorf("%s: the service was not called", name)
		}
		// The champion keeps its own.
		waitFor(t, "end of the connections after the "+name, func() bool { open, _ := seen.now(); return open == 1 })
	}
	checkSet(t, r.engine, "v1 champion")
	storage.set(nil)
	r.stop()
	waitFor(t, "end of the connections", func() bool { open, _ := seen.now(); return open == 0 })
}
