package engine

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/model"
	"github.com/MoloF/unifraud/internal/store"
)

// ticking is a clock that goes a second further with every look at it.
func ticking() func() time.Time {
	var mu sync.Mutex
	now := serverTime
	return func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		now = now.Add(time.Second)
		return now
	}
}

func fileOf(version string) modelFile {
	return modelFile{version: version, border: 50, low: 0.25, high: 0.75}
}

// TestEngine_registry goes through the life of the versions of a pipeline. The scores of a
// decision are of the versions that have a role by then.
func TestEngine_registry(t *testing.T) {
	checkGoroutines(t)
	storage := newMemory(t, store.Budget{})
	log := newRecordLog("main", "t")
	lines := &logBuffer{}
	o := options(loadConfig(t, modelConfig(`{max_challengers: 2, max_archived: 2, train: {every: 0}}`, everyOrder)), storage, map[string]*recordLog{"main": log}, lines)
	o.Now = ticking()
	e, err := New(t.Context(), o)
	if err != nil {
		t.Fatal(err)
	}
	r := run(t, e)
	register := func(version string) func() error {
		return func() error {
			_, err := e.RegisterModel(t.Context(), "user-orders", fileOf(version).bundle(t, described(e)))
			return err
		}
	}
	promote := func(version string) func() error {
		return func() error { return e.PromoteModel(t.Context(), "user-orders", version) }
	}
	archive := func(version string) func() error {
		return func() error { return e.ArchiveModel(t.Context(), "user-orders", version) }
	}
	rollback := func() error { return e.RollbackModel(t.Context(), "user-orders") }
	for i, tt := range []struct {
		name string
		do   func() error
		// refused is a part of the error, empty for a change that is made.
		refused string
		// want are the versions after it, and scores the ones the next event hears.
		want, scores []string
	}{
		{"the first is the champion", register("v1"), "", []string{"v1 champion"}, []string{"v1 champion"}},
		{"no champion before it", rollback, "no champion before", nil, nil},
		{"a challenger", register("v2"), "", []string{"v1 champion", "v2 challenger"}, []string{"v1 champion", "v2 challenger"}},
		{"one more", register("v3"), "", []string{"v1 champion", "v2 challenger", "v3 challenger"}, []string{"v1 champion", "v2 challenger", "v3 challenger"}},
		{"the third puts the oldest away", register("v4"), "", []string{"v1 champion", "v2 archived", "v3 challenger", "v4 challenger"}, []string{"v1 champion", "v3 challenger", "v4 challenger"}},
		{"a version that is there", register("v3"), "has this version already", nil, nil},
		{"a promotion", promote("v3"), "", []string{"v1 archived", "v2 archived", "v3 champion", "v4 challenger"}, []string{"v3 champion", "v4 challenger"}},
		{"the way back", rollback, "", []string{"v1 champion", "v2 archived", "v3 archived", "v4 challenger"}, []string{"v1 champion", "v4 challenger"}},
		{"and forth again", rollback, "", []string{"v1 archived", "v2 archived", "v3 champion", "v4 challenger"}, []string{"v3 champion", "v4 challenger"}},
		{"nobody", promote("v9"), "no such version", nil, nil},
		{"the champion again", promote("v3"), "the champion already", nil, nil},
		{"the champion does not go away", archive("v3"), "is the champion", nil, nil},
		{"the archive again", archive("v2"), "in the archive already", nil, nil},
		{"nobody goes away", archive("v9"), "no such version", nil, nil},
		// The archive is full: v1 is the previous champion and stays, v2 went first.
		{"over the archive", archive("v4"), "", []string{"v1 archived", "v3 champion", "v4 archived"}, []string{"v3 champion"}},
		{"over it again", promote("v4"), "", []string{"v1 archived", "v3 archived", "v4 champion"}, []string{"v4 champion"}},
		{"the oldest of the archive", register("v5"), "", []string{"v1 archived", "v3 archived", "v4 champion", "v5 challenger"}, []string{"v4 champion", "v5 challenger"}},
		{"goes first", archive("v5"), "", []string{"v3 archived", "v4 champion", "v5 archived"}, []string{"v4 champion"}},
		{"one more for the archive", register("v6"), "", []string{"v3 archived", "v4 champion", "v5 archived", "v6 challenger"}, []string{"v4 champion", "v6 challenger"}},
		{"and one more", register("v7"), "", []string{"v3 archived", "v4 champion", "v5 archived", "v6 challenger", "v7 challenger"}, []string{"v4 champion", "v6 challenger", "v7 challenger"}},
		// v3 was archived before v5, and it is the way back.
		{"the previous champion stays", archive("v7"), "", []string{"v3 archived", "v4 champion", "v6 challenger", "v7 archived"}, []string{"v4 champion", "v6 challenger"}},
		// v7 was registered after v6 and archived before it.
		{"the time in the archive counts", archive("v6"), "", []string{"v3 archived", "v4 champion", "v6 archived"}, []string{"v4 champion"}},
	} {
		before := dump(t, storage)
		told := len(lines.lines("a model has a new role"))
		if err := tt.do(); tt.refused == "" && err != nil || tt.refused != "" && (err == nil || !strings.Contains(err.Error(), tt.refused)) {
			t.Fatalf("%s: error %v, want %q", tt.name, err, tt.refused)
		}
		if tt.refused != "" {
			checkDump(t, dump(t, storage), before)
			if now := len(lines.lines("a model has a new role")); now != told {
				t.Errorf("%s: the log tells of a change", tt.name)
			}
			continue
		}
		checkVersions(t, storage, tt.want...)
		log.add(anEvent(i, 10))
		waitPosition(t, storage, log)
		var heard []string
		for _, m := range decisionsBy(t, storage)[fmt.Sprintf("o%d", i)].Models {
			heard = append(heard, m.Version+" "+m.Role)
		}
		if !slices.Equal(heard, tt.scores) {
			t.Errorf("%s: the event is scored by %q, want %q", tt.name, heard, tt.scores)
		}
		if t.Failed() {
			t.Fatalf("after %q", tt.name)
		}
	}
	for name, do := range map[string]func() error{
		"upload":    func() error { _, err := e.RegisterModel(t.Context(), "nobody", nil); return err },
		"promotion": func() error { return e.PromoteModel(t.Context(), "nobody", "v1") },
		"way back":  func() error { return e.RollbackModel(t.Context(), "nobody") },
		"archive":   func() error { return e.ArchiveModel(t.Context(), "nobody", "v1") },
	} {
		if err := do(); err == nil || !strings.Contains(err.Error(), `no pipeline "nobody"`) {
			t.Errorf("%s of a pipeline that is not there: %v", name, err)
		}
	}
	r.stop()
	// The next engine has the same roles.
	checkSet(t, newEngine(t, loadConfig(t, modelConfig(onRequest)), storage, nil), "v4 champion")
}

// TestEngine_noChallengers has a pipeline that takes no challengers: a new version goes to
// the archive and scores nothing.
func TestEngine_noChallengers(t *testing.T) {
	checkGoroutines(t)
	storage := newMemory(t, store.Budget{})
	log := newRecordLog("main", "t", manyEvents(0, 300)...)
	r := run(t, newEngine(t, loadConfig(t, modelConfig(strings.Replace(small, "{", "{max_challengers: 0, ", 1))), storage, map[string]*recordLog{"main": log}))
	r.upload(fileOf("v1"))
	r.upload(fileOf("v2"))
	waitPosition(t, storage, log)
	trained := r.train()
	if trained.Status != model.StatusDone {
		t.Fatalf("the pass ended with %+v", trained)
	}
	checkVersions(t, storage, "v1 champion", "v2 archived", trained.Version+" archived")
	checkSet(t, r.engine, "v1 champion")
	r.stop()
}

// TestEngine_actionFailsAnywhere fails one operation of the storage after another under
// every change of the models. The one who asked gets an answer, Run ends with the error,
// and the next engine starts with whole versions and does the same to the end.
func TestEngine_actionFailsAnywhere(t *testing.T) {
	checkGoroutines(t)
	broken := errors.New("disk is full")
	// Without a source nobody else uses the storage.
	text := strings.Replace(modelConfig(onRequest), "sources:\n  - {name: main, type: kafka, brokers: [\"127.0.0.1:1\"], topics: [t]}\n", "", 1)
	cfg := loadConfig(t, text)
	second := loadConfig(t, strings.Replace(text, "orders_1h, agg: count, window: 1h", "orders_2h, agg: count, window: 2h", 1))
	for _, tt := range []struct {
		name string
		run  func(e *Engine) error
		// done is a part of the refusal the action gets when it is made already.
		done string
		want []string
	}{
		{"upload", func(e *Engine) error {
			_, err := e.RegisterModel(context.Background(), "user-orders", fileOf("v4").bundle(t, described(e)))
			return err
		}, "has this version already", []string{"v1 champion", "v2 archived", "v3 challenger", "v4 challenger"}},
		{"promotion from the archive", func(e *Engine) error {
			return e.PromoteModel(context.Background(), "user-orders", "v2")
		}, "the champion already", []string{"v1 archived", "v2 champion", "v3 challenger"}},
		{"archive", func(e *Engine) error {
			return e.ArchiveModel(context.Background(), "user-orders", "v3")
		}, "in the archive already", []string{"v1 champion", "v2 archived", "v3 archived"}},
		{"other features", func(e *Engine) error { return e.Reload(context.Background(), second) }, "", []string{"v1 champion", "v2 archived", "v3 challenger"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			failures := 0
			for number := 1; !t.Failed(); number++ {
				storage := &numbered{Store: newMemory(t, store.Budget{})}
				first := run(t, newEngine(t, cfg, storage, nil))
				for _, version := range []string{"v1", "v2", "v3"} {
					first.upload(fileOf(version))
				}
				if err := first.engine.ArchiveModel(t.Context(), "user-orders", "v2"); err != nil {
					t.Fatal(err)
				}
				storage.set(func(at int, _ string) error {
					if at == number {
						return broken
					}
					return nil
				})
				err := tt.run(first.engine)
				made := storage.made()
				storage.set(nil)
				if made < number {
					if err != nil {
						t.Fatalf("without a failure: %v", err)
					}
					checkVersions(t, storage, tt.want...)
					first.stop()
					break
				}
				failures++
				if err == nil || !strings.Contains(err.Error(), broken.Error()) {
					t.Fatalf("operation %d: error %v, want the one of the storage", number, err)
				}
				if err := first.wait(); !errors.Is(err, broken) {
					t.Fatalf("operation %d: Run returned %v, want the error of the storage", number, err)
				}
				next := run(t, newEngine(t, cfg, storage, nil))
				if err := tt.run(next.engine); err != nil && (tt.done == "" || !strings.Contains(err.Error(), tt.done)) {
					t.Fatalf("operation %d: the same at the next engine: %v", number, err)
				}
				checkVersions(t, storage, tt.want...)
				next.stop()
			}
			if failures == 0 {
				t.Error("the action has no operation of the storage")
			}
		})
	}
}

// lowered is an engine with the champion v1 and the challengers v2 and v3, all external,
// after a config that lets only the newest challenger in: the next change of the roles
// brings v2 back.
func lowered(t *testing.T, s store.Store, address string) (r *running, cfg *config.Config) {
	t.Helper()
	const section = `{max_challengers: %d, train: {every: 0}}`
	// Without a source nobody else uses the storage.
	load := func(challengers int) *config.Config {
		return loadConfig(t, strings.Replace(modelConfig(fmt.Sprintf(section, challengers)), "sources:\n  - {name: main, type: kafka, brokers: [\"127.0.0.1:1\"], topics: [t]}\n", "", 1))
	}
	r = run(t, newEngine(t, load(2), s, nil))
	for _, version := range []string{"v1", "v2", "v3"} {
		r.register(version, remoteFile(t, described(r.engine), version, address, 1))
	}
	cfg = load(1)
	if err := r.engine.Reload(t.Context(), cfg); err != nil {
		t.Fatal(err)
	}
	checkSet(t, r.engine, "v1 champion", "v3 challenger")
	return r, cfg
}

// leaving are the changes that make the newest challenger leave its place, with what the
// pipeline scores by after them.
var leaving = []struct {
	name string
	run  func(ctx context.Context, e *Engine) error
	want []string
}{
	{"archive", func(ctx context.Context, e *Engine) error { return e.ArchiveModel(ctx, "user-orders", "v3") }, []string{"v1 champion", "v2 challenger"}},
	{"promotion", func(ctx context.Context, e *Engine) error { return e.PromoteModel(ctx, "user-orders", "v3") }, []string{"v3 champion", "v2 challenger"}},
}

// TestEngine_nextFailsAnywhere fails one operation of the storage after another under a
// change that calls another version up. The next engine scores by the versions of before
// the change or of after it, and nothing is left of the external models.
func TestEngine_nextFailsAnywhere(t *testing.T) {
	broken := errors.New("disk is full")
	for _, tt := range leaving {
		t.Run(tt.name, func(t *testing.T) {
			checkGoroutines(t)
			service, seen := newScoring(t, answerOf(1))
			failures := 0
			for number := 1; !t.Failed(); number++ {
				storage := &numbered{Store: newMemory(t, store.Budget{})}
				r, cfg := lowered(t, storage, service.URL)
				storage.set(func(at int, _ string) error {
					if at == number {
						return broken
					}
					return nil
				})
				err := tt.run(t.Context(), r.engine)
				made := storage.made()
				storage.set(nil)
				if made < number {
					if err != nil {
						t.Fatalf("without a failure: %v", err)
					}
					checkSet(t, r.engine, tt.want...)
					r.stop()
					checkSet(t, newEngine(t, cfg, storage, nil), tt.want...)
					break
				}
				failures++
				if err == nil || !strings.Contains(err.Error(), broken.Error()) {
					t.Errorf("operation %d: error %v, want the one of the storage", number, err)
				}
				if err := r.wait(); !errors.Is(err, broken) {
					t.Errorf("operation %d: Run returned %v, want the error of the storage", number, err)
				}
				// A Sync that fails comes after the change is written.
				want := []string{"v1 champion", "v3 challenger"}
				if registryIn(t, storage).Versions[2].Role != model.RoleChallenger {
					want = tt.want
				}
				checkSet(t, newEngine(t, cfg, storage, nil), want...)
			}
			// The roles, the bundle of the next version, the change itself.
			if failures < 3 {
				t.Errorf("the change has %d operations of the storage, want 3 at least", failures)
			}
			waitFor(t, "end of the connections", func() bool { open, _ := seen.now(); return open == 0 })
		})
	}
}

// TestEngine_nextIsInterrupted stops the engine, or lets the one who asked go, while the
// version that has its turn is read. The change is not made.
func TestEngine_nextIsInterrupted(t *testing.T) {
	for _, tt := range leaving {
		for _, stopped := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, stopped %t", tt.name, stopped), func(t *testing.T) {
				checkGoroutines(t)
				service, seen := newScoring(t, answerOf(1))
				storage := &tap{Store: newMemory(t, store.Budget{})}
				r, cfg := lowered(t, storage, service.URL)
				before := dump(t, storage.Store)
				held, release := storage.holdAt("get", "mb/user-orders/v2")
				defer release()
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				answer := make(chan error, 1)
				go func() { answer <- tt.run(ctx, r.engine) }()
				receive(t, "read of the next version", held)
				want := context.Canceled
				if stopped {
					want = errStopped
					r.cancel()
					receive(t, "end of the loop", r.engine.stopped)
				} else {
					cancel()
				}
				release()
				if err := receive(t, "answer", answer); !errors.Is(err, want) {
					t.Errorf("the change returned %v, want %v", err, want)
				}
				if stopped {
					if err := r.wait(); err != nil {
						t.Errorf("Run returned %v", err)
					}
					checkDump(t, dump(t, storage.Store), before)
					checkSet(t, newEngine(t, cfg, storage, nil), "v1 champion", "v3 challenger")
				} else {
					checkSet(t, r.engine, "v1 champion", "v3 challenger")
					// Nobody holds the token: the same is made now.
					if err := tt.run(t.Context(), r.engine); err != nil {
						t.Error(err)
					}
					checkSet(t, r.engine, tt.want...)
					r.stop()
				}
				waitFor(t, "end of the connections", func() bool { open, _ := seen.now(); return open == 0 })
			})
		}
	}
}

// TestEngine_stopDuringAction stops the engine while an upload or a new config reads the
// storage beside the loop. Run waits for it, and the one who asked learns of the stop. A
// client who does not want to wait any more stops nothing.
func TestEngine_stopDuringAction(t *testing.T) {
	cfg := loadConfig(t, modelConfig(onRequest))
	for _, tt := range []struct {
		name string
		run  func(ctx context.Context, e *Engine) error
	}{
		{"upload", func(ctx context.Context, e *Engine) error {
			_, err := e.RegisterModel(ctx, "user-orders", fileOf("v2").bundle(t, described(e)))
			return err
		}},
		{"promotion", func(ctx context.Context, e *Engine) error { return e.PromoteModel(ctx, "user-orders", "v1") }},
		{"reload", func(ctx context.Context, e *Engine) error { return e.Reload(ctx, cfg) }},
	} {
		for _, stopped := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, stopped %t", tt.name, stopped), func(t *testing.T) {
				checkGoroutines(t)
				storage := &tap{Store: newMemory(t, store.Budget{})}
				r := run(t, newEngine(t, cfg, storage, nil))
				r.upload(fileOf("v1"))
				before := dump(t, storage.Store)
				held, release := storage.holdAt("get", "mr/")
				defer release()
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				answer := make(chan error, 1)
				go func() { answer <- tt.run(ctx, r.engine) }()
				receive(t, "read of the action", held)
				if !stopped {
					cancel()
					release()
					if err := receive(t, "answer", answer); !errors.Is(err, context.Canceled) && !strings.Contains(err.Error(), "is the champion already") {
						t.Errorf("the action returned %v", err)
					}
					storage.set(nil)
					checkDump(t, dump(t, storage.Store), before)
					r.upload(fileOf("v3"))
					r.stop()
					return
				}
				r.cancel()
				receive(t, "end of the loop", r.engine.stopped)
				select {
				case <-r.done:
					t.Fatal("Run has returned, and the action still reads the storage")
				case <-time.After(50 * time.Millisecond):
				}
				// Another one does not wait in vain either.
				if err := tt.run(t.Context(), r.engine); !errors.Is(err, errStopped) {
					t.Errorf("an action after the stop returned %v", err)
				}
				release()
				if err := receive(t, "answer", answer); !errors.Is(err, errStopped) && !strings.Contains(err.Error(), "is the champion already") {
					t.Errorf("the action returned %v", err)
				}
				if err := r.wait(); err != nil {
					t.Errorf("Run returned %v", err)
				}
				checkDump(t, dump(t, storage.Store), before)
			})
		}
	}
}

// TestEngine_stopDuringSelfcheck stops the engine while an uploaded bundle waits for an
// external service that does not answer. The stop does not wait for the service: with a
// thousand vectors of a selfcheck and a long timeout that would be hours.
func TestEngine_stopDuringSelfcheck(t *testing.T) {
	checkGoroutines(t)
	asked, release := make(chan struct{}, 1), make(chan struct{})
	service, _ := newScoring(t, func(w http.ResponseWriter, r *http.Request) {
		asked <- struct{}{}
		<-release
	})
	defer close(release)
	r := run(t, newEngine(t, loadConfig(t, modelConfig(`{remote: {timeout: 24h}, train: {every: 0}}`)), newMemory(t, store.Budget{}), nil))
	answer := make(chan error, 1)
	bundle := remoteFile(t, described(r.engine), "v1", service.URL, 1)
	go func() {
		_, err := r.engine.RegisterModel(context.Background(), "user-orders", bundle)
		answer <- err
	}()
	receive(t, "call of the service", asked)
	r.stop()
	if err := receive(t, "answer", answer); !errors.Is(err, errStopped) {
		t.Errorf("the upload returned %v", err)
	}
}

// TestNew_brokenValues starts an engine on a storage with a spoiled registry or spoiled
// counters of the sample. It does not start: working on would write over what is there.
// The error has the key and not the value.
func TestNew_brokenValues(t *testing.T) {
	const secret = "do-not-show"
	for _, tt := range []struct{ name, key, value string }{
		{"registry is not JSON", "mr/user-orders", secret},
		{"registry of another version", "mr/user-orders", `{"v":2,"pipeline":"` + secret + `","versions":[]}`},
		{"registry of another pipeline", "mr/user-orders", `{"v":1,"pipeline":"` + secret + `","versions":[]}`},
		{"counters are not JSON", "vn/user-orders", `{"v":1,"schema_hash":"` + secret},
		{"counters without a field", "vn/user-orders", `{"v":1,"schema_hash":"` + secret + `"}`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			checkGoroutines(t)
			storage := newMemory(t, store.Budget{})
			putValues(t, storage, map[string]string{tt.key: tt.value})
			lines := &logBuffer{}
			_, err := New(t.Context(), options(loadConfig(t, modelConfig(onRequest)), storage, nil, lines))
			if err == nil || !strings.Contains(err.Error(), tt.key) || strings.Contains(err.Error(), secret) {
				t.Errorf("error %v, want one with the key and without the value", err)
			}
			if told := lines.lines(secret); len(told) != 0 {
				t.Errorf("the log has the value: %q", told)
			}
			if got := dump(t, storage); len(got) != 1 || got[tt.key] != tt.value {
				t.Errorf("the storage has %q", got)
			}
			// A pipeline of a reload is refused the same way, and the engine works on.
			other := strings.Replace(modelConfig(onRequest), "name: user-orders", "name: other-orders", 1)
			r := run(t, newEngine(t, loadConfig(t, other), storage, nil))
			if err := r.engine.Reload(t.Context(), loadConfig(t, modelConfig(onRequest))); err == nil || !strings.Contains(err.Error(), tt.key) || strings.Contains(err.Error(), secret) {
				t.Errorf("the reload returned %v", err)
			}
			if err := r.engine.Reload(t.Context(), loadConfig(t, other)); err != nil {
				t.Errorf("the next reload: %v", err)
			}
			r.stop()
		})
	}
}

// TestEngine_modelLeaks publishes and reloads many times in a row, with external models
// and without them: the scorers, the bundles, the goroutines and the connections do not
// grow, and nothing is left of a pipeline that is gone.
func TestEngine_modelLeaks(t *testing.T) {
	checkGoroutines(t)
	service, seen := newScoring(t, answerOf(1))
	storage := newMemory(t, store.Budget{})
	log := newRecordLog("main", "t")
	const section = `{max_challengers: 2, max_archived: 3, remote: {timeout: %ds}, train: {every: 0}}`
	text := modelConfig(fmt.Sprintf(section, 60), everyOrder)
	o := options(loadConfig(t, text), storage, map[string]*recordLog{"main": log}, &logBuffer{})
	o.Now = ticking()
	e, err := New(t.Context(), o)
	if err != nil {
		t.Fatal(err)
	}
	r := run(t, e)
	number := 0
	feed := func() {
		log.add(manyEvents(number, 40)...)
		number += 40
		waitPosition(t, storage, log)
	}
	r.register("champion", remoteFile(t, described(e), "champion", service.URL, 1))
	feed()
	idle := len(goroutines())
	for i := range 20 {
		version := fmt.Sprintf("v%02d", i)
		if i%2 == 0 {
			r.register(version, remoteFile(t, described(e), version, service.URL, 1))
		} else {
			r.upload(fileOf(version))
		}
		if i%5 == 4 {
			if err := e.PromoteModel(t.Context(), "user-orders", version); err != nil {
				t.Fatal(err)
			}
		}
		feed()
		versions := len(registryIn(t, storage).Versions)
		if bundles := len(scan(t, storage, store.KeyPrefix(store.PrefixBundle))); bundles != versions || versions > 1+2+3 {
			t.Fatalf("after %d publications there are %d bundles and %d versions", i+1, bundles, versions)
		}
		if members := len(setOf(e).Members); members > 3 {
			t.Fatalf("%d scorers are in memory, want 3 at most", members)
		}
	}
	other := strings.Replace(text, "orders_1h, agg: count, window: 1h", "orders_2h, agg: count, window: 2h", 1)
	configs := []*config.Config{
		loadConfig(t, modelConfig(fmt.Sprintf(section, 59), everyOrder)),
		loadConfig(t, other),
		loadConfig(t, strings.Replace(text, "name: user-orders", "name: other-orders", 1)),
		loadConfig(t, text),
	}
	gone := e.setup.pipelines[0].models
	for i := range 200 {
		if err := e.Reload(t.Context(), configs[i%len(configs)]); err != nil {
			t.Fatal(err)
		}
		if i%10 < 4 {
			feed()
		}
		if members := len(setOf(e).Members); members > 3 {
			t.Fatalf("%d scorers are in memory, want 3 at most", members)
		}
	}
	if left := len(gone.Set().Members); left != 0 {
		t.Errorf("a pipeline that is gone has %d scorers", left)
	}
	feed()
	// Three versions of eight workers at most, or of the four there are.
	waitFor(t, "end of the old connections", func() bool { open, _ := seen.now(); return open <= 3*4 })
	waitFor(t, "end of the goroutines", func() bool { return len(goroutines()) <= idle+2*3*4 })
	if err := e.Reload(t.Context(), configs[2]); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "end of the connections", func() bool { open, _ := seen.now(); return open == 0 })
	waitFor(t, "goroutines of the start", func() bool { return len(goroutines()) <= idle })
	r.stop()
}

// TestEngine_remoteAddressIsNotTold has an external model whose address carries a login,
// a password and a token: neither an error nor the log has any of them, whatever the
// service answers.
func TestEngine_remoteAddressIsNotTold(t *testing.T) {
	checkGoroutines(t)
	var mu sync.Mutex
	code := http.StatusOK
	service := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if code != http.StatusOK {
			http.Error(w, "wrong", code)
			return
		}
		answerOf(1)(w, r)
	}))
	defer service.Close()
	answer := func(next int) {
		mu.Lock()
		defer mu.Unlock()
		code = next
	}
	address := strings.Replace(service.URL, "http://", "http://some-login:some-password@", 1) + "/some-path?token=some-token"
	storage := newMemory(t, store.Budget{})
	log := newRecordLog("main", "t")
	lines := &logBuffer{}
	e, err := New(t.Context(), options(loadConfig(t, modelConfig(onRequest, everyOrder)), storage, map[string]*recordLog{"main": log}, lines))
	if err != nil {
		t.Fatal(err)
	}
	r := run(t, e)
	var texts []string
	refused := func(version, address string) {
		t.Helper()
		_, err := e.RegisterModel(t.Context(), "user-orders", remoteFile(t, described(e), version, address, 1))
		if err == nil {
			t.Fatalf("%s is registered", version)
		}
		texts = append(texts, err.Error())
	}
	answer(http.StatusUnauthorized)
	refused("v1", address)
	refused("v1", "http://some-login:some-password@127.0.0.1:1/some-path?token=some-token")
	answer(http.StatusOK)
	r.register("v1", remoteFile(t, described(e), "v1", address, 1))
	log.add(anEvent(1, 10))
	waitPosition(t, storage, log)
	answer(http.StatusInternalServerError)
	log.add(anEvent(2, 10))
	waitPosition(t, storage, log)
	service.Close()
	log.add(anEvent(3, 10))
	waitPosition(t, storage, log)
	r.stop()
	if got := e.Counts().Pipelines["user-orders"].ModelErrors; got != 2 {
		t.Errorf("%d calls have failed, want 2", got)
	}
	for number, want := range map[int]string{1: "v1 champion remote 0.5 of 1", 2: "v1 champion remote error", 3: "v1 champion remote error"} {
		if got := said(decisionsBy(t, storage)[fmt.Sprintf("o%d", number)]); !slices.Equal(got, []string{want}) {
			t.Errorf("the event %d is scored by %q, want %q", number, got, want)
		}
	}
	for _, secret := range []string{"some-login", "some-password", "some-path", "some-token", service.Listener.Addr().String()} {
		for _, text := range append(texts, lines.lines(secret)...) {
			if strings.Contains(text, secret) {
				t.Errorf("%s is told: %s", secret, text)
			}
		}
	}
}
