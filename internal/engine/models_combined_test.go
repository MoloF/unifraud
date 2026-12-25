package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/model"
	"github.com/MoloF/unifraud/internal/store"
)

// The tests here put together changes that the other files make one at a time: a pass,
// an action of the administrator, a new config, a stop and a storage that fails.

// tiny is a section model whose pass makes few operations of the storage.
const tiny = `{iforest: {trees: 3, sample: 16}, train: {every: 0, min_samples: 30, selfcheck_vectors: 3}}`

// newTicking is an engine whose clock goes on, so that two passes over one sample give two
// versions.
func newTicking(t testing.TB, cfg *config.Config, s store.Store, logs map[string]*recordLog, now func() time.Time) *Engine {
	t.Helper()
	o := options(cfg, s, logs, &logBuffer{})
	o.Now = now
	e, err := New(t.Context(), o)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

// everyOperation gives each operation of the storage that a pass makes a turn: do gets
// the number of the operation, from 1, and tells whether the pass had so many.
func everyOperation(t *testing.T, least int, do func(number int) bool) {
	t.Helper()
	number := 1
	for ; !t.Failed() && do(number); number++ {
	}
	if number <= least {
		t.Errorf("a pass has %d operations of the storage; the test checks too little", number-1)
	}
}

// waitTrained waits until the first pipeline of an engine has another end of a pass.
func waitTrained(t testing.TB, e *Engine, before *model.LastTrain) *model.LastTrain {
	t.Helper()
	waitFor(t, "end of the pass", func() bool { return setOf(e).LastTrain != before })
	waitIdle(t)
	return setOf(e).LastTrain
}

// checkWhole compares the versions of the registry with the bundles beside them, whatever
// the versions are, and the set of a new engine with the registry.
func checkWhole(t testing.TB, e *Engine, s store.Store) {
	t.Helper()
	var versions, members []string
	for _, v := range registryIn(t, s).Versions {
		versions = append(versions, v.Version+" "+v.Role)
		if v.Role != model.RoleArchived {
			members = append(members, v.Version+" "+v.Role)
		}
	}
	checkVersions(t, s, versions...)
	checkSet(t, e, members...)
}

// TestEngine_trainingFailsAnywhere fails one operation of the storage after another under
// a pass of training: its reading of the sample, its check and its publication. The pass
// ends as failed or Run ends with the error, and what is left in the storage is either all
// of the publication or nothing of it.
func TestEngine_trainingFailsAnywhere(t *testing.T) {
	checkGoroutines(t)
	broken := errors.New("disk is full")
	cfg := loadConfig(t, modelConfig(tiny))
	log := newRecordLog("main", "t", manyEvents(0, 40)...)
	logs := map[string]*recordLog{"main": log}
	failed, ended := 0, 0
	everyOperation(t, 8, func(number int) bool {
		storage := &tap{Store: newMemory(t, store.Budget{})}
		now := ticking()
		r := run(t, newTicking(t, cfg, storage, logs, now))
		waitPosition(t, storage.Store, log)
		r.upload(fileOf("v1"))
		markUsers(t, storage.Store, described(r.engine), 0, 4)
		before := dump(t, storage.Store)
		made := make(chan string, 1000)
		storage.set(func(operation, key string) error {
			made <- operation + " " + key
			if len(made) == number {
				return fmt.Errorf("%s %s: %w", operation, key, broken)
			}
			return nil
		})
		if err := r.engine.TrainModel("user-orders"); err != nil {
			t.Fatal(err)
		}
		waitFor(t, "end of the pass or of the engine", func() bool {
			select {
			case <-r.done:
				return true
			default:
				return setOf(r.engine).LastTrain != nil
			}
		})
		storage.set(nil)
		select {
		case <-r.done:
			ended++
			if !errors.Is(r.err, broken) {
				t.Errorf("operation %d: Run returned %v", number, r.err)
			}
		default:
			waitIdle(t)
			last := setOf(r.engine).LastTrain
			r.stop()
			if len(made) < number {
				if last.Status != model.StatusDone {
					t.Errorf("a pass without a failure ended with %+v", last)
				}
				return false
			}
			failed++
			if last.Status != model.StatusFailed || !strings.Contains(last.Reason, broken.Error()) {
				t.Errorf("operation %d: the pass ended with %+v", number, last)
			}
		}
		// The roles are the ones before the pass, or the publication is there as a whole.
		// Only the end of the pass makes a difference in the first case.
		next := newTicking(t, cfg, storage, logs, now)
		checkWhole(t, next, storage.Store)
		after := dump(t, storage.Store)
		if len(registryIn(t, storage.Store).Versions) == 1 {
			delete(before, "mr/user-orders")
			delete(after, "mr/user-orders")
			checkDump(t, after, before)
		}
		again := run(t, next)
		if last := again.train(); last.Status != model.StatusDone {
			t.Errorf("operation %d: the pass of the next engine ended with %+v", number, last)
		}
		checkWhole(t, again.engine, storage.Store)
		again.stop()
		return true
	})
	if failed == 0 || ended == 0 {
		t.Errorf("%d passes failed and %d engines ended, want both", failed, ended)
	}
}

// TestEngine_stopAnywhereInPass stops the engine at one operation of the storage after
// another under a pass of training. Run returns without an error, nobody uses the storage
// after it, and the storage has the whole publication or not a byte of it.
func TestEngine_stopAnywhereInPass(t *testing.T) {
	cfg := loadConfig(t, modelConfig(tiny))
	log := newRecordLog("main", "t", manyEvents(0, 40)...)
	logs := map[string]*recordLog{"main": log}
	nothing, whole := 0, 0
	everyOperation(t, 8, func(number int) (going bool) {
		t.Run(fmt.Sprint(number), func(t *testing.T) {
			checkGoroutines(t)
			storage := &tap{Store: newMemory(t, store.Budget{})}
			r := run(t, newEngine(t, cfg, storage, logs))
			waitPosition(t, storage.Store, log)
			r.upload(fileOf("v1"))
			markUsers(t, storage.Store, described(r.engine), 0, 4)
			before := dump(t, storage.Store)
			made := make(chan struct{}, 1000)
			storage.set(func(operation, _ string) error {
				made <- struct{}{}
				if len(made) == number {
					r.cancel()
					if operation == "get" || operation == "scan" {
						// The pass reads beside the loop: the loop is over before the reading
						// goes on. What is written is written by the loop.
						<-r.engine.stopped
					}
				}
				return nil
			})
			if err := r.engine.TrainModel("user-orders"); err != nil {
				t.Fatal(err)
			}
			waitFor(t, "end of the pass or of the engine", func() bool {
				select {
				case <-r.done:
					return true
				default:
					return setOf(r.engine).LastTrain != nil
				}
			})
			going = len(made) >= number
			r.stop()
			storage.set(func(operation, key string) error {
				t.Errorf("%s %s after the end of Run", operation, key)
				return nil
			})
			if registry := registryIn(t, storage.Store); len(registry.Versions) == 1 {
				nothing++
				checkDump(t, dump(t, storage.Store), before)
			} else {
				whole++
				if registry.LastTrain == nil || registry.LastTrain.Version != registry.Versions[1].Version {
					t.Errorf("the registry is %+v, want the end of the pass beside its version", registry)
				}
			}
			storage.set(nil)
			checkWhole(t, newEngine(t, cfg, storage, logs), storage.Store)
		})
		return going
	})
	if nothing == 0 || whole < 2 {
		t.Errorf("%d stops left nothing and %d a publication, want both", nothing, whole)
	}
}

// TestEngine_fewerChallengers gives a pipeline a config with a lower limit of challengers:
// it scores by the newest of them. When that one gets another role, the older one has its
// turn at once: the pipeline scores by the same versions as after a restart.
func TestEngine_fewerChallengers(t *testing.T) {
	for _, tt := range []struct {
		name string
		run  func(e *Engine) error
		want []string
	}{
		{"archive", func(e *Engine) error { return e.ArchiveModel(context.Background(), "user-orders", "v3") },
			[]string{"v1 champion", "v2 challenger"}},
		{"promotion", func(e *Engine) error { return e.PromoteModel(context.Background(), "user-orders", "v3") },
			[]string{"v3 champion", "v2 challenger"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			checkGoroutines(t)
			storage := newMemory(t, store.Budget{})
			r := run(t, newEngine(t, loadConfig(t, modelConfig(`{max_challengers: 2, train: {every: 0}}`)), storage, nil))
			for _, version := range []string{"v1", "v2", "v3"} {
				r.upload(fileOf(version))
			}
			fewer := loadConfig(t, modelConfig(`{max_challengers: 1, train: {every: 0}}`))
			if err := r.engine.Reload(t.Context(), fewer); err != nil {
				t.Fatal(err)
			}
			checkSet(t, r.engine, "v1 champion", "v3 challenger")
			if err := tt.run(r.engine); err != nil {
				t.Fatal(err)
			}
			checkSet(t, r.engine, tt.want...)
			r.stop()
			checkSet(t, newEngine(t, fewer, storage, nil), tt.want...)
		})
	}
}

// TestEngine_changesDuringPass lets the administrator act and changes the config while a
// pass is in the middle: the version of the pass gets its role by the registry and the
// limits as they are when it is published.
func TestEngine_changesDuringPass(t *testing.T) {
	checkGoroutines(t)
	storage := &tap{Store: newMemory(t, store.Budget{})}
	log := newRecordLog("main", "t", manyEvents(0, 300)...)
	section := func(challengers int) string {
		return strings.Replace(small, "{", fmt.Sprintf("{max_challengers: %d, max_archived: 2, ", challengers), 1)
	}
	e := newTicking(t, loadConfig(t, modelConfig(section(3), everyOrder)), storage, map[string]*recordLog{"main": log}, ticking())
	r := run(t, e)
	waitPosition(t, storage.Store, log)
	for _, version := range []string{"v1", "v2", "v3"} {
		r.upload(fileOf(version))
	}
	held, release := storage.holdAt("scan", "v/user-orders/r/")
	defer release()
	if err := e.TrainModel("user-orders"); err != nil {
		t.Fatal(err)
	}
	receive(t, "pass in the middle", held)
	for _, do := range []func() error{
		func() error { return e.PromoteModel(t.Context(), "user-orders", "v3") },
		func() error { return e.Reload(t.Context(), loadConfig(t, modelConfig(section(1), everyOrder))) },
		func() error { return e.ArchiveModel(t.Context(), "user-orders", "v2") },
		func() error { return e.RollbackModel(t.Context(), "user-orders") },
		func() error {
			_, err := e.RegisterModel(t.Context(), "user-orders", fileOf("v4").bundle(t, described(e)))
			return err
		},
	} {
		if err := do(); err != nil {
			t.Fatal(err)
		}
	}
	checkVersions(t, storage.Store, "v1 champion", "v2 archived", "v3 archived", "v4 challenger")
	release()
	last := waitTrained(t, e, nil)
	if last.Status != model.StatusDone {
		t.Fatalf("the pass ended with %+v", last)
	}
	// v4 makes room for the new version, and v2 for v4: v3 is the way back.
	checkVersions(t, storage.Store, "v1 champion", "v3 archived", "v4 archived", last.Version+" challenger")
	checkSet(t, e, "v1 champion", last.Version+" challenger")
	log.add(anEvent(900, 10))
	waitPosition(t, storage.Store, log)
	if got := said(decisionsBy(t, storage.Store)["o900"]); len(got) != 2 || got[0] != "v1 champion gbdt 0.25 of 0.25" || !strings.HasPrefix(got[1], last.Version+" challenger iforest ") {
		t.Errorf("the models said %q", got)
	}
	r.stop()
}

// TestEngine_pipelineComesBack takes a pipeline out of the config while a pass of it is in
// the middle and brings it back, with the features it had and with other ones. The roles
// and the sample wait for it in the storage, and what the pass has made is published by
// the features of now.
func TestEngine_pipelineComesBack(t *testing.T) {
	text := modelConfig(small, everyOrder)
	gone := strings.Replace(text, "name: user-orders", "name: other-orders", 1)
	other := strings.Replace(text, "orders_1h, agg: count, window: 1h", "orders_2h, agg: count, window: 2h", 1)
	for _, tt := range []struct{ name, back, status string }{
		{"the same features", text, model.StatusDone},
		{"other features", other, model.StatusFailed},
	} {
		t.Run(tt.name, func(t *testing.T) {
			checkGoroutines(t)
			storage := &tap{Store: newMemory(t, store.Budget{})}
			log := newRecordLog("main", "t", manyEvents(0, 300)...)
			e := newEngine(t, loadConfig(t, text), storage, map[string]*recordLog{"main": log})
			r := run(t, e)
			waitPosition(t, storage.Store, log)
			r.upload(fileOf("v1"))
			samples := scan(t, storage.Store, store.KeyPrefix(store.PrefixSampleCounts))
			held, release := storage.holdAt("scan", "v/user-orders/r/")
			defer release()
			if err := e.TrainModel("user-orders"); err != nil {
				t.Fatal(err)
			}
			receive(t, "pass in the middle", held)
			for _, next := range []string{gone, tt.back} {
				if err := e.Reload(t.Context(), loadConfig(t, next)); err != nil {
					t.Fatal(err)
				}
			}
			if got := scan(t, storage.Store, store.KeyPrefix(store.PrefixSampleCounts)); !maps.Equal(got, samples) {
				t.Errorf("the counters of the sample are %q, want %q", got, samples)
			}
			release()
			last := waitTrained(t, e, nil)
			if last.Status != tt.status {
				t.Errorf("the pass ended with %+v, want %s", last, tt.status)
			}
			log.add(manyEvents(300, 1)...)
			waitPosition(t, storage.Store, log)
			got := said(decisionsBy(t, storage.Store)["o300"])
			want := []string{"v1 champion gbdt schema_mismatch"}
			if tt.status == model.StatusDone {
				score := fmt.Sprintf("%.4g", fileOf("v1").score(300*37%100+300%7/8))
				want = []string{"v1 champion gbdt " + score + " of " + score}
				if len(got) != 2 {
					t.Fatalf("the models said %q, want the new version too", got)
				}
				got = got[:1]
			}
			if !slices.Equal(got, want) {
				t.Errorf("the models said %q, want %q", got, want)
			}
			r.stop()
		})
	}
}

// TestEngine_otherAlgorithm turns the models of a pipeline off, on again and over to an
// external one, with versions in the registry. The roles stay as they are, nobody is asked
// while the models are off, and only an algorithm of the engine is trained.
func TestEngine_otherAlgorithm(t *testing.T) {
	checkGoroutines(t)
	service, _ := newScoring(t, answerOf(1))
	storage := newMemory(t, store.Budget{})
	log := newRecordLog("main", "t", manyEvents(0, 300)...)
	section := func(algo string) string {
		return modelConfig(strings.Replace(small, "{", "{algo: "+algo+", ", 1), everyOrder)
	}
	r := run(t, newEngine(t, loadConfig(t, section("none")), storage, map[string]*recordLog{"main": log}))
	e := r.engine
	waitPosition(t, storage, log)
	number := 300
	feed := func() []string {
		t.Helper()
		log.add(anEvent(number, 10))
		number++
		waitPosition(t, storage, log)
		return said(decisionsBy(t, storage)[fmt.Sprintf("o%d", number-1)])
	}
	// Versions come in while nobody scores by them.
	r.upload(fileOf("v1"))
	r.register("v2", remoteFile(t, described(e), "v2", service.URL, 1))
	champion, challenger := "v1 champion gbdt 0.25 of 0.25", "v2 challenger remote 0.5 of 1"
	for _, tt := range []struct {
		algo   string
		trains bool
		want   []string
	}{
		{"none", false, nil},
		{"auto", true, []string{champion, challenger}},
		{"remote", false, []string{champion, challenger}},
		{"none", false, nil},
		{"remote", false, []string{champion, challenger}},
		{"gbdt", true, []string{champion, challenger}},
	} {
		if err := e.Reload(t.Context(), loadConfig(t, section(tt.algo))); err != nil {
			t.Fatal(err)
		}
		if got := feed(); !slices.Equal(got, tt.want) {
			t.Errorf("with %s the models said %q, want %q", tt.algo, got, tt.want)
		}
		checkVersions(t, storage, "v1 champion", "v2 challenger")
		if !tt.trains {
			if err := e.TrainModel("user-orders"); err == nil || !strings.Contains(err.Error(), tt.algo) {
				t.Errorf("a pass with %s: %v, want a refusal", tt.algo, err)
			}
		}
	}
	// The sample has every decision, whatever the algorithm was, and the versions count
	// the vectors they gave a score for.
	if last := r.train(); last.Status != model.StatusSkipped || !strings.Contains(last.Reason, "0 of 30") {
		t.Errorf("the pass of gbdt without a label ended with %+v", last)
	}
	if got := scan(t, storage, store.KeyPrefix(store.PrefixSampleCounts))["vn/user-orders"]; !strings.Contains(got, `"seen":306,`) {
		t.Errorf("the counters of the sample are %s, want 306 decisions", got)
	}
	for _, v := range registryIn(t, storage).Versions {
		if v.Scored != 4 {
			t.Errorf("%s has scored %d vectors, want 4", v.Version, v.Scored)
		}
	}
	r.stop()
}

// TestEngine_wayBackAfterEviction has an archive without a place: the versions before the
// previous champion go away, and the way back stays, after a restart too.
func TestEngine_wayBackAfterEviction(t *testing.T) {
	checkGoroutines(t)
	storage := newMemory(t, store.Budget{})
	log := newRecordLog("main", "t")
	logs := map[string]*recordLog{"main": log}
	cfg := loadConfig(t, modelConfig(`{max_archived: 0, train: {every: 0}}`, everyOrder))
	now := ticking()
	r := run(t, newTicking(t, cfg, storage, logs, now))
	files := map[string]modelFile{}
	for i := range 4 {
		version := fmt.Sprintf("v%d", i+1)
		files[version] = modelFile{version: version, border: 50, low: 0.1 * float64(i+1), high: 0.9}
		r.upload(files[version])
		if i > 0 {
			if err := r.engine.PromoteModel(t.Context(), "user-orders", version); err != nil {
				t.Fatal(err)
			}
		}
	}
	checkVersions(t, storage, "v3 archived", "v4 champion")
	if err := r.engine.PromoteModel(t.Context(), "user-orders", "v2"); err == nil {
		t.Error("a version that is gone is promoted")
	}
	number := 0
	for _, want := range []string{"v3", "v4", "v3"} {
		r.stop()
		r = run(t, newTicking(t, cfg, storage, logs, now))
		if err := r.engine.RollbackModel(t.Context(), "user-orders"); err != nil {
			t.Fatal(err)
		}
		log.add(anEvent(number, 10))
		waitPosition(t, storage, log)
		if d := decisionsBy(t, storage)[fmt.Sprintf("o%d", number)]; len(d.Models) != 1 || d.Models[0].Version != want || d.Score != files[want].score(10) {
			t.Errorf("after the way back the decision is %+v, want it by %s", d, want)
		}
		number++
	}
	checkVersions(t, storage, "v3 champion", "v4 archived")
	// A version that is gone may come again.
	r.upload(files["v1"])
	checkVersions(t, storage, "v3 champion", "v4 archived", "v1 challenger")
	r.stop()
}

// TestEngine_fullReservoirOfOtherFeatures fills the reservoir, changes the features and
// brings them back, with a restart after every step. The rows of the features before stay
// in the storage until their slots are taken, and no reader sees one of them.
func TestEngine_fullReservoirOfOtherFeatures(t *testing.T) {
	checkGoroutines(t)
	storage := newMemory(t, store.Budget{})
	log := newRecordLog("main", "t")
	logs := map[string]*recordLog{"main": log}
	section := `{iforest: {trees: 3, sample: 16}, train: {every: 0, min_samples: 30, reservoir: 50, selfcheck_vectors: 3}}`
	old := modelConfig(section)
	other := strings.Replace(old, "orders_1h, agg: count, window: 1h", "orders_2h, agg: count, window: 2h", 1)
	third := strings.Replace(old, "      - {name: orders_1h, agg: count, window: 1h}\n", "", 1)
	// since is the first event the features of now have seen.
	number, since, before := 0, 0, ""
	for i, step := range []struct {
		text string
		feed int
		// rows is what a reader sees, and versions are how many there are after a pass.
		rows, versions int
	}{
		{old, 400, 50, 1},
		{other, 20, 20, 1},
		{other, 15, 35, 2},
		{third, 49, 49, 3},
		{old, 0, 0, 3},
		{old, 31, 31, 4},
		{old, 400, 50, 5},
	} {
		r := run(t, newEngine(t, loadConfig(t, step.text), storage, logs))
		if step.text != before {
			since, before = number, step.text
		}
		log.add(manyEvents(number, step.feed)...)
		number += step.feed
		waitPosition(t, storage, log)
		p := described(r.engine)
		rows, foreign := 0, 0
		skipped, err := model.ReadSamples(t.Context(), storage, &p, func(row *model.Row) error {
			rows++
			var user int
			if _, err := fmt.Sscanf(row.Key, "u%d", &user); err != nil {
				return err
			}
			if len(row.Vector) != len(p.Features) {
				t.Errorf("step %d: the row of %s has %d values", i, row.Key, len(row.Vector))
			}
			if user < since {
				foreign++
			}
			return nil
		})
		if err != nil || rows != step.rows || skipped != 0 || foreign != 0 {
			t.Errorf("step %d: %d rows, %d of them of other features, %d skipped, error %v; want %d rows", i, rows, foreign, skipped, err, step.rows)
		}
		if last := r.train(); (last.Status == model.StatusDone) != (step.rows >= 30) {
			t.Errorf("step %d: the pass ended with %+v", i, last)
		}
		if got := len(registryIn(t, storage).Versions); got != step.versions {
			t.Errorf("step %d: %d versions, want %d", i, got, step.versions)
		}
		r.stop()
	}
	if got := len(scan(t, storage, store.KeyPrefix(store.PrefixSamples))); got != 50 {
		t.Errorf("the storage has %d rows of the reservoir, want 50", got)
	}
}

// TestEngine_hugeNumbers has events whose amounts are at the end of the range of numbers,
// so that the sums leave it. The loop, the sample, a pass and the models go through them.
func TestEngine_hugeNumbers(t *testing.T) {
	checkGoroutines(t)
	storage := newMemory(t, store.Budget{})
	var bodies []string
	for i := range 300 {
		amount := []float64{1.7e308, -1.7e308, 5e-324, 0, float64(i)}[i%5]
		// Every user has three events: the sums of the first two go over the range.
		bodies = append(bodies, strings.Replace(anEvent(i, amount), fmt.Sprintf(`"user": "u%d"`, i), fmt.Sprintf(`"user": "u%d"`, i/15*5+i%5), 1))
	}
	log := newRecordLog("main", "t", bodies...)
	r := run(t, newEngine(t, loadConfig(t, modelConfig(small, everyOrder)), storage, map[string]*recordLog{"main": log}))
	waitPosition(t, storage, log)
	last := r.train()
	if last.Status != model.StatusDone {
		t.Fatalf("the pass ended with %+v", last)
	}
	log.add(anEvent(900, 1.7e308), anEvent(901, -1.7e308), anEvent(902, 3))
	waitPosition(t, storage, log)
	for _, id := range []string{"o900", "o901", "o902"} {
		d := decisionsBy(t, storage)[id]
		if len(d.Models) != 1 || d.Models[0].Error != "" || d.Models[0].Score == nil || !(d.Score >= 0 && d.Score <= 1) {
			t.Errorf("the decision on %s is %+v, want one with a score", id, d)
		}
	}
	r.stop()
	checkSet(t, newEngine(t, loadConfig(t, modelConfig(small)), storage, nil), last.Version+" champion")
}

// TestEngine_bundleAtTheLimitOnDisk gives a bundle of the greatest size to the storage with
// the smallest transactions: it is written by one of them, and after a restart the version
// scores as before.
func TestEngine_bundleAtTheLimitOnDisk(t *testing.T) {
	checkGoroutines(t)
	path := t.TempDir()
	open := func() *store.Badger {
		t.Helper()
		disk, err := store.OpenBadger(store.BadgerOptions{Path: path, MemtableMB: 1, BlockCacheMB: 1, Log: slog.New(slog.DiscardHandler)})
		if err != nil {
			t.Fatal(err)
		}
		return disk
	}
	cfg := loadConfig(t, modelConfig(onRequest, everyOrder))
	log := newRecordLog("main", "t")
	logs := map[string]*recordLog{"main": log}
	disk := open()
	r := run(t, newEngine(t, cfg, disk, logs))
	bundle := fileOf("v1").bundle(t, described(r.engine))
	bundle = append(bundle, bytes.Repeat([]byte(" "), model.MaxBundle-len(bundle))...)
	r.register("v1", bundle)
	r.upload(fileOf("v2"))
	for i := range 2 {
		log.add(anEvent(i, 90))
		waitPosition(t, disk, log)
		want := []string{"v1 champion gbdt 0.75 of 0.75", "v2 challenger gbdt 0.75 of 0.75"}
		if got := said(decisionsBy(t, disk)[fmt.Sprintf("o%d", i)]); !slices.Equal(got, want) {
			t.Errorf("start %d: the models said %q, want %q", i, got, want)
		}
		if got := len(scan(t, disk, store.KeyPrefix(store.PrefixBundle))["mb/user-orders/v1"]); got != model.MaxBundle {
			t.Errorf("start %d: the bundle in the storage has %d bytes, want %d", i, got, model.MaxBundle)
		}
		r.stop()
		if err := disk.Close(); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			disk = open()
			r = run(t, newEngine(t, cfg, disk, logs))
		}
	}
}

// membersOf returns the versions a pipeline scores by with their roles and failures.
func membersOf(e *Engine) []string {
	var members []string
	for _, m := range setOf(e).Members {
		members = append(members, fmt.Sprintf("%s %s %s failure %q load error %q", m.Version, m.Role, m.Algo, m.Failure, m.LoadError))
	}
	return members
}

// TestEngine_anyChanges makes changes of the models in a random order, with events between
// them: uploads of good and of bad bundles, new roles, passes, new starts and new configs
// with other limits, other features or no models. After every step the pipeline scores by
// what a new engine on the same storage would, a bundle is there for every version and for
// nothing else, and every version has counted the decisions that have its score.
func TestEngine_anyChanges(t *testing.T) {
	checkGoroutines(t)
	service, seen := newScoring(t, answerOf(1))
	configOf := func(challengers, archived int, otherFeatures, none bool) *config.Config {
		section := strings.Replace(tiny, "{", fmt.Sprintf("{max_challengers: %d, max_archived: %d, ", challengers, archived), 1)
		if none {
			section = strings.Replace(section, "{", "{algo: none, ", 1)
		}
		text := modelConfig(section, everyOrder)
		if otherFeatures {
			text = strings.Replace(text, "orders_1h, agg: count, window: 1h", "orders_2h, agg: count, window: 2h", 1)
		}
		return loadConfig(t, text)
	}
	done := map[string]int{}
	for seed := range uint64(anyChangesSeeds) {
		random := rand.New(rand.NewPCG(seed, 0))
		storage := newMemory(t, store.Budget{})
		log := newRecordLog("main", "t")
		logs := map[string]*recordLog{"main": log}
		now, current := ticking(), configOf(2, 2, false, false)
		challengers, archived, otherFeatures, none := 2, 2, false, false
		r := run(t, newTicking(t, current, storage, logs, now))
		number, made := 0, 0
		// scores counts the scores of every version in the decisions.
		scores := map[string]int64{}
		for step := range 120 {
			versions := registryIn(t, storage).Versions
			any := func() string {
				if len(versions) == 0 {
					return "nobody"
				}
				return versions[random.IntN(len(versions))].Version
			}
			before := membersOf(r.engine)
			name, err := "", error(nil)
			choice := random.IntN(20)
			// The limit may leave a challenger out of the set. The next upload would put it
			// into the archive, so its turn must come soon.
			scoring, waiting := "", false
			for _, v := range versions {
				if slices.ContainsFunc(setOf(r.engine).Members, func(m model.Member) bool { return m.Version == v.Version }) {
					scoring = v.Version
				} else if v.Role == model.RoleChallenger {
					waiting = true
				}
			}
			if waiting && scoring != "" && random.IntN(2) == 0 {
				choice = []int{4, 7}[random.IntN(2)]
				any = func() string { return scoring }
			}
			switch choice {
			case 0, 1, 2:
				made++
				version, p := fmt.Sprintf("v%d", made), described(r.engine)
				name = "upload"
				bundle := fileOf(version).bundle(t, p)
				if random.IntN(3) == 0 {
					name = "external upload"
					bundle = remoteFile(t, p, version, service.URL, 1)
				}
				_, err = r.engine.RegisterModel(t.Context(), "user-orders", bundle)
			case 3:
				name = "bad upload"
				files := badFiles(t, described(r.engine))
				delete(files, "a version that is there")
				names := slices.Sorted(maps.Keys(files))
				bundle := files[names[random.IntN(len(names))]].bundle
				if len(versions) > 0 && random.IntN(4) == 0 {
					bundle = fileOf(any()).bundle(t, described(r.engine))
				}
				if _, err = r.engine.RegisterModel(t.Context(), "user-orders", bundle); err == nil {
					t.Error("a bad bundle is taken")
				}
				if got := membersOf(r.engine); !slices.Equal(got, before) {
					t.Errorf("after a bad bundle the pipeline scores by %q, want %q", got, before)
				}
			case 4, 5:
				name = "promotion"
				err = r.engine.PromoteModel(t.Context(), "user-orders", any())
			case 6:
				name = "way back"
				err = r.engine.RollbackModel(t.Context(), "user-orders")
			case 7, 8:
				name = "archive"
				err = r.engine.ArchiveModel(t.Context(), "user-orders", any())
			case 9, 10, 11:
				name = "other limits"
				challengers, archived = random.IntN(4), random.IntN(3)
				current = configOf(challengers, archived, otherFeatures, none)
				err = r.engine.Reload(t.Context(), current)
			case 12:
				name = "other features"
				otherFeatures = !otherFeatures
				current = configOf(challengers, archived, otherFeatures, none)
				err = r.engine.Reload(t.Context(), current)
			case 13:
				name = "models on and off"
				none = !none
				current = configOf(challengers, archived, otherFeatures, none)
				err = r.engine.Reload(t.Context(), current)
			case 14:
				name = "restart"
				r.stop()
				r = run(t, newTicking(t, current, storage, logs, now))
			case 15:
				name = "pass"
				last := setOf(r.engine).LastTrain
				if err = r.engine.TrainModel("user-orders"); err == nil {
					waitTrained(t, r.engine, last)
				}
			case 16:
				// A version that is in memory works on, and after a new start it would not.
				name = "spoiled bundle"
				version := any()
				if slices.ContainsFunc(setOf(r.engine).Members, func(m model.Member) bool { return m.Version == version }) || version == "nobody" {
					continue
				}
				putValues(t, storage, map[string]string{"mb/user-orders/" + version: "{"})
			default:
				name = "events"
				first := number
				number += 1 + random.IntN(20)
				log.add(manyEvents(first, number-first)...)
				waitPosition(t, storage, log)
				decisions := decisionsBy(t, storage)
				for i := first; i < number; i++ {
					for _, m := range decisions[fmt.Sprintf("o%d", i)].Models {
						if m.Score != nil {
							scores[m.Version]++
						}
					}
				}
			}
			if err != nil {
				done["refused"]++
			} else {
				done[name]++
			}
			next := newTicking(t, current, storage, logs, now)
			got, want := membersOf(r.engine), membersOf(next)
			if !slices.Equal(got, want) {
				t.Fatalf("seed %d, step %d, %s (error %v): the pipeline scores by %q, and after a restart by %q", seed, step, name, err, got, want)
			}
			if name == "promotion" || name == "archive" {
				for _, m := range setOf(r.engine).Members {
					if m.Role == model.RoleChallenger && !strings.Contains(strings.Join(before, "\n")+"\n", m.Version+" ") {
						done["had its turn"]++
					}
				}
			}
			var roles []string
			for _, v := range registryIn(t, storage).Versions {
				roles = append(roles, v.Version+" "+v.Role)
				if v.Scored != scores[v.Version] || v.AboveFlag > v.Scored || v.AboveAct > v.AboveFlag {
					t.Errorf("seed %d, step %d, %s: %s has scored %d, above the thresholds %d and %d; the decisions have %d scores of it",
						seed, step, name, v.Version, v.Scored, v.AboveFlag, v.AboveAct, scores[v.Version])
				}
			}
			checkVersions(t, storage, roles...)
			if t.Failed() {
				t.Fatalf("seed %d, step %d: after %s, error %v", seed, step, name, err)
			}
		}
		r.stop()
	}
	t.Logf("%v", done)
	for _, name := range []string{"upload", "external upload", "promotion", "way back", "archive", "other limits", "other features",
		"models on and off", "restart", "pass", "spoiled bundle", "events", "refused", "had its turn"} {
		if done[name] < 2 {
			t.Errorf("%q was done %d times; the test checks too little", name, done[name])
		}
	}
	waitFor(t, "end of the connections", func() bool { open, _ := seen.now(); return open == 0 })
}

// anyChangesSeeds is how many orders of the changes are tried.
const anyChangesSeeds = 4

// TestEngine_changesAtOnce has many administrators who do not wait for one another, and
// passes and events beside them. Every change is made as a whole or refused, the events
// are all decided once, and nothing is left of the external models at the end.
func TestEngine_changesAtOnce(t *testing.T) {
	checkGoroutines(t)
	service, seen := newScoring(t, answerOf(1))
	storage := newMemory(t, store.Budget{})
	log := newRecordLog("main", "t", manyEvents(0, 100)...)
	section := strings.Replace(tiny, "{", "{max_challengers: 2, max_archived: 3, ", 1)
	text := modelConfig(section, everyOrder)
	configs := []*config.Config{
		loadConfig(t, text),
		loadConfig(t, strings.Replace(text, "{name: every, when: 'true', score: 0}", "{name: every, when: 'true', score: 0.1}", 1)),
		loadConfig(t, strings.Replace(text, "max_archived: 3", "remote: {timeout: 30s}, max_archived: 3", 1)),
	}
	e := newTicking(t, configs[0], storage, map[string]*recordLog{"main": log}, ticking())
	p := described(e)
	r := run(t, e)
	waitPosition(t, storage, log)

	const rounds = 25
	version := func(who, i int) string { return fmt.Sprintf("v%d-%d", who, i) }
	var works sync.WaitGroup
	for who, work := range []func(i int) error{
		func(i int) error {
			_, err := e.RegisterModel(t.Context(), "user-orders", fileOf(version(0, i)).bundle(t, p))
			return err
		},
		func(i int) error {
			_, err := e.RegisterModel(t.Context(), "user-orders", remoteFile(t, p, version(1, i), service.URL, 1))
			return err
		},
		func(i int) error {
			// The version may be a challenger, may be in the archive and may be gone.
			_ = e.PromoteModel(t.Context(), "user-orders", version(i%2, max(0, i-1)))
			return nil
		},
		func(int) error { _ = e.RollbackModel(t.Context(), "user-orders"); return nil },
		func(i int) error { _ = e.ArchiveModel(t.Context(), "user-orders", version(i%2, i)); return nil },
		func(i int) error { return e.Reload(t.Context(), configs[i%len(configs)]) },
		func(int) error { return e.TrainModel("user-orders") },
		func(i int) error { log.add(manyEvents(100+i*20, 20)...); return nil },
	} {
		works.Go(func() {
			for i := range rounds {
				if err := work(i); err != nil {
					t.Errorf("work %d, round %d: %v", who, i, err)
				}
			}
		})
	}
	works.Wait()
	waitPosition(t, storage, log)
	waitIdle(t)
	if got := len(decisionsBy(t, storage)); got != 100+rounds*20 {
		t.Errorf("%d events are decided, want %d", got, 100+rounds*20)
	}
	for id, d := range decisionsBy(t, storage) {
		champions := 0
		for _, m := range d.Models {
			if m.Role == model.RoleChampion {
				champions++
			}
			if m.Error != "" {
				t.Errorf("the event %s has the failure %s of %s", id, m.Error, m.Version)
			}
		}
		if champions > 1 || len(d.Models) > 0 && champions == 0 || len(d.Models) > 3 {
			t.Errorf("the event %s is scored by %q", id, said(d))
		}
	}
	registry := registryIn(t, storage)
	var versions []string
	for _, v := range registry.Versions {
		versions = append(versions, v.Version+" "+v.Role)
	}
	checkVersions(t, storage, versions...)
	if len(versions) > 1+2+3 {
		t.Errorf("the registry has %q, want 6 versions at most", versions)
	}
	if got, want := membersOf(e), membersOf(newTicking(t, configs[(rounds-1)%len(configs)], storage, nil, ticking())); !slices.Equal(got, want) {
		t.Errorf("the pipeline scores by %q, and after a restart by %q", got, want)
	}
	r.stop()
	waitFor(t, "end of the connections", func() bool { open, _ := seen.now(); return open == 0 })
}
