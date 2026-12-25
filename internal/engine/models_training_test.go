package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/MoloF/unifraud/internal/model"
	"github.com/MoloF/unifraud/internal/rule"
	"github.com/MoloF/unifraud/internal/store"
)

// small is a section model whose passes are short and need few rows. Training is by
// request alone.
const small = `{iforest: {trees: 10, sample: 32}, gbdt: {trees: 5}, train: {every: 0, min_samples: 100, selfcheck_vectors: 5}}`

// tap is a storage whose operations a test watches, holds and fails. Many goroutines use
// it at once.
type tap struct {
	store.Store

	mu sync.Mutex
	// before is called in front of every operation with its name and its key or
	// prefix, empty for apply and sync. An error is returned instead of the operation.
	before func(operation, key string) error
	// after is called behind an Apply with its operations.
	after func(b *store.Batch)
}

func (p *tap) set(before func(operation, key string) error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.before = before
}

func (p *tap) ask(operation, key string) error {
	p.mu.Lock()
	before := p.before
	p.mu.Unlock()
	if before == nil {
		return nil
	}
	return before(operation, key)
}

func (p *tap) Get(ctx context.Context, key []byte) ([]byte, bool, error) {
	if err := p.ask("get", string(key)); err != nil {
		return nil, false, err
	}
	return p.Store.Get(ctx, key)
}

func (p *tap) Scan(ctx context.Context, prefix, after []byte, visit func(key, value []byte) (bool, error)) error {
	if err := p.ask("scan", string(prefix)); err != nil {
		return err
	}
	return p.Store.Scan(ctx, prefix, after, visit)
}

func (p *tap) Apply(ctx context.Context, b *store.Batch) error {
	if err := p.ask("apply", ""); err != nil {
		return err
	}
	if err := p.Store.Apply(ctx, b); err != nil {
		return err
	}
	if p.after != nil {
		p.after(b)
	}
	return nil
}

func (p *tap) Sync(ctx context.Context) error {
	if err := p.ask("sync", ""); err != nil {
		return err
	}
	return p.Store.Sync(ctx)
}

// holdAt stops the first operation of a name on a key or a prefix until release. held is
// closed when it has come.
func (p *tap) holdAt(operation, prefix string) (held <-chan struct{}, release func()) {
	came, let := make(chan struct{}), make(chan struct{})
	arrive := sync.OnceFunc(func() { close(came) })
	p.set(func(name, key string) error {
		if name == operation && strings.HasPrefix(key, prefix) {
			arrive()
			<-let
		}
		return nil
	})
	return came, sync.OnceFunc(func() { close(let) })
}

// putValues writes values past the engine.
func putValues(t testing.TB, s store.Store, values map[string]string) {
	t.Helper()
	writes := store.NewBatch()
	for key, value := range values {
		writes.Put([]byte(key), []byte(value))
	}
	if err := s.Apply(context.Background(), writes); err != nil {
		t.Fatal(err)
	}
}

// markUsers puts snapshots of entities with the label 1, among the times of the events,
// and the label itself.
func markUsers(t testing.TB, s store.Store, p model.Pipeline, from, count int) {
	t.Helper()
	values := map[string]string{}
	for i := from; i < from+count; i++ {
		key, ms := fmt.Sprintf("marked-%d", i), start.Add(time.Duration(i*5)*time.Second).UnixMilli()
		values[fmt.Sprintf("v/user-orders/l/marked/1/%012x/%s", ms, key)] = fmt.Sprintf(
			`{"v":1,"time":%d,"key":%q,"label":"marked","value":1,"vector":[%d,9],"schema_hash":%q}`, ms, key, 500+i, p.SchemaHash)
		values["lc/marked/user/"+key] = fmt.Sprintf(`{"v":1,"value":1,"time":%d}`, ms)
	}
	putValues(t, s, values)
}

// TestEngine_learnsByItself has nobody but the clock: the engine gathers its sample, trains
// the first model, makes it the champion and decides by it. The next version is a
// challenger, however many of them come.
func TestEngine_learnsByItself(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		storage := store.NewMemory(store.Budget{}, time.Now)
		log := newRecordLog("main", "t")
		section := `{iforest: {trees: 20, sample: 64}, train: {every: 1h, min_samples: 200}}`
		o := options(loadConfig(t, modelConfig(section, everyOrder+"    policy: {mode: active, flag_at: 0.9, act_at: 0.99}\n")), storage, map[string]*recordLog{"main": log}, &logBuffer{})
		o.Now = time.Now
		e, err := New(t.Context(), o)
		if err != nil {
			t.Fatal(err)
		}
		r := run(t, e)
		synctest.Wait()
		// The first pass is due at once and has nothing to learn from.
		if last := setOf(e).LastTrain; last == nil || last.Status != model.StatusSkipped || last.Reason != "not enough samples: 0 of 200" {
			t.Fatalf("the first pass ended with %+v", last)
		}
		log.add(manyEvents(0, 1000)...)
		synctest.Wait()
		checkSet(t, e)
		time.Sleep(time.Hour)
		synctest.Wait()
		champion := setOf(e).LastTrain.Version
		checkSet(t, e, champion+" champion")
		checkVersions(t, storage, champion+" champion")

		// The amounts of the training are up to 100.
		log.add(anEvent(1000, 50), anEvent(1001, 5000))
		synctest.Wait()
		stored := decisionsBy(t, storage)
		if before := stored["o999"]; before.Score != 0 || len(before.Models) != 0 {
			t.Errorf("before the first model the score is %v and the models said %q", before.Score, said(before))
		}
		usual, strange := stored["o1000"], stored["o1001"]
		for _, d := range []struct {
			score float64
			said  []string
		}{{usual.Score, said(usual)}, {strange.Score, said(strange)}} {
			if len(d.said) != 1 || !strings.HasPrefix(d.said[0], champion+" champion iforest ") {
				t.Errorf("the score is %v and the models said %q, want it of %s", d.score, d.said, champion)
			}
		}
		if !(strange.Score > usual.Score) || strange.Score < 0.99 || strange.RawLevel != "act" {
			t.Errorf("the scores are %v for a usual event and %v for a strange one of the level %s", usual.Score, strange.Score, strange.RawLevel)
		}
		if got := textsOf(strange.Reasons); len(got) != 2 || !strings.HasPrefix(got[0], "rule every ") || !strings.HasPrefix(got[1], "feature amount_1h 5000/") {
			t.Errorf("the reasons are %q", got)
		}
		if got := e.Counts().Pipelines["user-orders"].Trainings; got != (TrainingCounts{Done: 1, Skipped: 1}) {
			t.Errorf("the passes are %+v", got)
		}

		var challengers []string
		for i := range 3 {
			log.add(manyEvents(2000+i*200, 200)...)
			time.Sleep(time.Hour)
			synctest.Wait()
			challengers = append(challengers, setOf(e).LastTrain.Version+" challenger")
		}
		checkSet(t, e, append([]string{champion + " champion"}, challengers[1:]...)...)

		// The next process counts from the pass of the one before.
		time.Sleep(30 * time.Minute)
		r.stop()
		if e, err = New(t.Context(), o); err != nil {
			t.Fatal(err)
		}
		r = run(t, e)
		last := setOf(e).LastTrain
		time.Sleep(29 * time.Minute)
		synctest.Wait()
		if now := setOf(e).LastTrain; now != last || now.Version+" challenger" != challengers[2] {
			t.Errorf("a pass has ended with %+v before its time, the last one was %+v", now, last)
		}
		time.Sleep(time.Minute)
		synctest.Wait()
		if setOf(e).LastTrain == last {
			t.Error("no pass has begun an hour after the last one")
		}
		r.stop()
	})
}

// TestEngine_trainingChoosesTheAlgorithm has one positive snapshot short of gbdt, and then
// all of them. The first version becomes the champion in the write that brings its bundle.
func TestEngine_trainingChoosesTheAlgorithm(t *testing.T) {
	checkGoroutines(t)
	storage := &tap{Store: newMemory(t, store.Budget{})}
	var published []string
	storage.after = func(b *store.Batch) {
		for key := range scan(t, storage.Store, store.KeyPrefix(store.PrefixBundle)) {
			version := strings.TrimPrefix(key, "mb/user-orders/")
			registry := registryIn(t, storage.Store)
			for _, v := range registry.Versions {
				if line := v.Version + " " + v.Role; v.Version == version && !slices.Contains(published, line) {
					published = append(published, line)
					if registry.LastTrain == nil || registry.LastTrain.Version != version {
						t.Errorf("the version %s came with the end of the pass %+v", version, registry.LastTrain)
					}
				}
			}
			if len(published) == 0 {
				t.Error("a bundle came without its version")
			}
		}
	}
	log := newRecordLog("main", "t")
	section := `{iforest: {trees: 10, sample: 32}, gbdt: {trees: 5}, train: {every: 0, min_samples: 500, min_positives: 30, selfcheck_vectors: 5}}`
	e := newEngine(t, loadConfig(t, modelConfig(section)), storage, map[string]*recordLog{"main": log})
	markUsers(t, storage.Store, described(e), 0, 29)
	r := run(t, e)
	if last := r.train(); last.Status != model.StatusSkipped || last.Reason != "not enough samples: 29 of 500" || last.Version != "" {
		t.Errorf("a pass on 29 rows ended with %+v", last)
	}
	log.add(manyEvents(0, 600)...)
	waitPosition(t, storage.Store, log)
	first := r.train()
	markUsers(t, storage.Store, described(e), 29, 1)
	second := r.train()
	if first.Status != model.StatusDone || second.Status != model.StatusDone {
		t.Fatalf("the passes ended with %+v and %+v", first, second)
	}
	checkSet(t, e, first.Version+" champion", second.Version+" challenger")
	r.stop()
	registry := registryIn(t, storage.Store)
	if algorithms := []string{registry.Versions[0].Algo, registry.Versions[1].Algo}; !slices.Equal(algorithms, []string{"iforest", "gbdt"}) {
		t.Errorf("the algorithms are %q, want iforest on 29 positive snapshots and gbdt on 30", algorithms)
	}
	if want := []string{first.Version + " champion", second.Version + " challenger"}; !slices.Equal(published, want) {
		t.Errorf("the versions came as %q, want %q", published, want)
	}
	if got := e.Counts().Pipelines["user-orders"].Trainings; got != (TrainingCounts{Done: 2, Skipped: 1}) {
		t.Errorf("the passes are %+v", got)
	}
}

// TestEngine_trainingBesideTheLoop holds a pass in the middle of its reading: batches go on
// and a client of HTTP gets its decisions. A second request for the pipeline makes no
// second pass.
func TestEngine_trainingBesideTheLoop(t *testing.T) {
	checkGoroutines(t)
	storage := &tap{Store: newMemory(t, store.Budget{})}
	log := newRecordLog("main", "t", manyEvents(0, 300)...)
	r := run(t, newEngine(t, loadConfig(t, modelConfig(small)), storage, map[string]*recordLog{"main": log}))
	waitPosition(t, storage.Store, log)
	held, release := storage.holdAt("scan", "v/user-orders/r/")
	defer release()
	for range 3 {
		if err := r.engine.TrainModel("user-orders"); err != nil {
			t.Fatal(err)
		}
	}
	receive(t, "pass in the middle", held)
	server := serve(t, r.engine)
	for i := range 5 {
		log.add(manyEvents(300+i*100, 100)...)
		waitPosition(t, storage.Store, log)
		status, text, err := post(server, "t?sync=1", anEvent(5000+i, 1))
		if err != nil || status != http.StatusOK || !strings.Contains(text, fmt.Sprintf(`"event_id":"o%d"`, 5000+i)) {
			t.Fatalf("answer %d %s, error %v", status, text, err)
		}
		if err := r.engine.TrainModel("user-orders"); err != nil {
			t.Fatal(err)
		}
	}
	if last := setOf(r.engine).LastTrain; last != nil {
		t.Fatalf("the pass that is held ended with %+v", last)
	}
	release()
	waitFor(t, "end of the pass", func() bool { return setOf(r.engine).LastTrain != nil })
	if last := setOf(r.engine).LastTrain; last.Status != model.StatusDone {
		t.Errorf("the pass ended with %+v", last)
	}
	// The requests during the pass were for the pass that was under way: there is nothing
	// more to do.
	waitIdle(t)
	if got := r.engine.Counts().Pipelines["user-orders"].Trainings; got != (TrainingCounts{Done: 1}) {
		t.Errorf("the passes are %+v, want one", got)
	}
	for name, want := range map[string]string{"nobody": "no pipeline", "": "no pipeline"} {
		if err := r.engine.TrainModel(name); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("a request for %q: error %v", name, err)
		}
	}
	r.stop()
}

// TestEngine_requestAtTheEndOfAPass asks for a pass while the end of another one is being
// written, and as soon as it is seen. The sample of that one was read before, so another
// pass follows, though there is no schedule.
func TestEngine_requestAtTheEndOfAPass(t *testing.T) {
	checkGoroutines(t)
	storage := &tap{Store: newMemory(t, store.Budget{})}
	log := newRecordLog("main", "t", manyEvents(0, 300)...)
	r := run(t, newTicking(t, loadConfig(t, modelConfig(small)), storage, map[string]*recordLog{"main": log}, ticking()))
	waitPosition(t, storage.Store, log)
	request := func() {
		if err := r.engine.TrainModel("user-orders"); err != nil {
			t.Error(err)
		}
	}
	passes := func() uint64 { return r.engine.Counts().Pipelines["user-orders"].Trainings.Done }
	storage.set(func(operation, _ string) error {
		// There are no events, so this writes the end of the pass.
		if operation == "apply" {
			storage.set(nil)
			request()
		}
		return nil
	})
	request()
	waitFor(t, "pass after the first one", func() bool { return passes() == 2 })
	waitIdle(t)
	for i := range 10 {
		before := setOf(r.engine).LastTrain
		request()
		for setOf(r.engine).LastTrain == before {
			runtime.Gosched()
		}
		request()
		waitFor(t, "pass of the request", func() bool { return passes() == uint64(2*i+4) })
		waitIdle(t)
	}
	r.stop()
}

// TestEngine_trainingFails has a storage that does not give the sample to a pass. The pass
// fails with the reason, and everything else is as it was.
func TestEngine_trainingFails(t *testing.T) {
	checkGoroutines(t)
	storage := &tap{Store: newMemory(t, store.Budget{})}
	log := newRecordLog("main", "t", manyEvents(0, 300)...)
	lines := &logBuffer{}
	e, err := New(t.Context(), options(loadConfig(t, modelConfig(small, everyOrder)), storage, map[string]*recordLog{"main": log}, lines))
	if err != nil {
		t.Fatal(err)
	}
	r := run(t, e)
	waitPosition(t, storage.Store, log)
	r.upload(modelFile{version: "v1", border: 50, low: 0.1, high: 0.2})
	r.upload(modelFile{version: "v2", border: 50, low: 0.3, high: 0.4})
	storage.set(func(operation, _ string) error {
		if operation == "scan" {
			return errors.New("disk is full")
		}
		return nil
	})
	if last := r.train(); last.Status != model.StatusFailed || !strings.Contains(last.Reason, "v/user-orders/") || !strings.Contains(last.Reason, "disk is full") {
		t.Errorf("the pass ended with %+v", last)
	}
	storage.set(nil)
	checkVersions(t, storage.Store, "v1 champion", "v2 challenger")
	checkSet(t, e, "v1 champion", "v2 challenger")
	if told := lines.lines("a training pass is over"); len(told) != 1 || !strings.Contains(told[0], `"WARN"`) || !strings.Contains(told[0], `"failed"`) {
		t.Errorf("the log has %q", told)
	}
	// The loop works on, and the next pass has its sample.
	log.add(anEvent(9000, 90))
	waitPosition(t, storage.Store, log)
	if d := decisionsBy(t, storage.Store)["o9000"]; !slices.Equal(said(d), []string{"v1 champion gbdt 0.2 of 0.2", "v2 challenger gbdt 0.4 of 0.4"}) {
		t.Errorf("the next event is scored by %q", said(d))
	}
	if last := r.train(); last.Status != model.StatusDone {
		t.Errorf("the next pass ended with %+v", last)
	}
	r.stop()
	if got := e.Counts().Pipelines["user-orders"].Trainings; got != (TrainingCounts{Done: 1, Failed: 1}) {
		t.Errorf("the passes are %+v", got)
	}
}

// TestEngine_stopDuringPass ends the engine while a pass is in the middle of its reading,
// by a stop and by a storage that fails under a batch. Run waits for the pass, and nothing
// is left of it: no end, no bundle, no goroutine.
func TestEngine_stopDuringPass(t *testing.T) {
	broken := errors.New("disk is full")
	for _, tt := range []struct {
		name string
		want error
	}{{"stop", nil}, {"failure of a batch", broken}} {
		t.Run(tt.name, func(t *testing.T) {
			checkGoroutines(t)
			storage := &tap{Store: newMemory(t, store.Budget{})}
			log := newRecordLog("main", "t", manyEvents(0, 300)...)
			r := run(t, newEngine(t, loadConfig(t, modelConfig(small)), storage, map[string]*recordLog{"main": log}))
			waitPosition(t, storage.Store, log)
			r.upload(modelFile{version: "v1", border: 50, low: 0.1, high: 0.2})
			if last := r.train(); last.Status != model.StatusDone {
				t.Fatalf("the first pass ended with %+v", last)
			}
			before := dump(t, storage.Store)

			held, release := storage.holdAt("scan", "v/user-orders/r/")
			defer release()
			if err := r.engine.TrainModel("user-orders"); err != nil {
				t.Fatal(err)
			}
			receive(t, "pass in the middle", held)
			if tt.want == nil {
				r.cancel()
			} else {
				inner := storage.before
				storage.set(func(operation, key string) error {
					if operation == "apply" {
						return broken
					}
					return inner(operation, key)
				})
				log.add(anEvent(9000, 1))
			}
			receive(t, "end of the loop", r.engine.stopped)
			select {
			case <-r.done:
				t.Fatal("Run has returned, and the pass still reads the storage")
			case <-time.After(50 * time.Millisecond):
			}
			release()
			if err := r.wait(); !errors.Is(err, tt.want) {
				t.Errorf("Run returned %v, want %v", err, tt.want)
			}
			// From here on the storage may be closed.
			storage.set(func(operation, key string) error {
				t.Errorf("%s %s after the end of Run", operation, key)
				return nil
			})
			for _, stack := range goroutines() {
				t.Errorf("a goroutine is left:\n%s", stack)
			}
			checkDump(t, dump(t, storage.Store), before)
			if err := r.engine.TrainModel("user-orders"); err != nil {
				t.Errorf("a request after the end: %v", err)
			}
			if err := r.engine.PromoteModel(t.Context(), "user-orders", "v1"); !errors.Is(err, errStopped) {
				t.Errorf("a promotion after the end: %v", err)
			}
		})
	}
}

// TestEngine_reloadOtherFeatures changes the features of a pipeline and brings them back. With
// other features the champion keeps its role and is not asked, the reservoir starts anew,
// and the first model of the new features is a challenger. With the old features the old
// champion decides again. A change of the rules touches neither the models nor the sample.
func TestEngine_reloadOtherFeatures(t *testing.T) {
	checkGoroutines(t)
	storage := &tap{Store: newMemory(t, store.Budget{})}
	log := newRecordLog("main", "t")
	old := modelConfig(small, everyOrder)
	other := strings.Replace(old, "{name: orders_1h, agg: count, window: 1h}", "{name: orders_2h, agg: count, window: 2h}", 1)
	rules := strings.Replace(old, "score: 0}", "score: 0}, {name: more, when: 'true', score: 0}", 1)
	e := newEngine(t, loadConfig(t, old), storage, map[string]*recordLog{"main": log})
	r := run(t, e)
	number := 0
	feed := func(count int) []string {
		t.Helper()
		log.add(manyEvents(number, count)...)
		number += count
		waitPosition(t, storage.Store, log)
		return said(decisionsBy(t, storage.Store)[fmt.Sprintf("o%d", number-1)])
	}
	reload := func(text string) {
		t.Helper()
		if err := e.Reload(t.Context(), loadConfig(t, text)); err != nil {
			t.Fatal(err)
		}
	}
	counted := func() string {
		return scan(t, storage.Store, store.KeyPrefix(store.PrefixSampleCounts))["vn/user-orders"]
	}
	seen := func(count int) string { return fmt.Sprintf(`"seen":%d,`, count) }

	feed(300)
	champion := r.train().Version
	if got := feed(10); len(got) != 1 || !strings.HasPrefix(got[0], champion+" champion iforest ") {
		t.Fatalf("the champion said %q", got)
	}
	sample := counted()
	if !strings.Contains(sample, seen(310)) {
		t.Fatalf("the counters of the sample are %s", sample)
	}

	reload(rules)
	checkSet(t, e, champion+" champion")
	if got := counted(); got != sample {
		t.Errorf("other rules change the counters of the sample to %s", got)
	}
	feed(10)
	if got := counted(); !strings.Contains(got, seen(320)) {
		t.Errorf("after other rules the counters of the sample are %s, want 320 decisions", got)
	}

	// A pass that has begun with the old features ends after the change.
	held, release := storage.holdAt("scan", "v/user-orders/r/")
	defer release()
	before := setOf(e).LastTrain
	if err := e.TrainModel("user-orders"); err != nil {
		t.Fatal(err)
	}
	receive(t, "pass in the middle", held)
	reload(other)
	release()
	waitFor(t, "end of the pass", func() bool { return setOf(e).LastTrain != before })
	waitIdle(t)
	if last := setOf(e).LastTrain; last.Status != model.StatusFailed || last.Reason == "" {
		t.Errorf("the pass of the old features ended with %+v", last)
	}
	checkVersions(t, storage.Store, champion+" champion")

	mismatches := e.Counts().Pipelines["user-orders"].SchemaMismatches
	if got := feed(300); !slices.Equal(got, []string{champion + " champion iforest schema_mismatch"}) {
		t.Errorf("with other features the models said %q", got)
	}
	if got := counted(); !strings.Contains(got, seen(300)) || !strings.Contains(got, described(e).SchemaHash) {
		t.Errorf("with other features the counters of the sample are %s, want 300 decisions of the new schema", got)
	}
	if got := e.Counts().Pipelines["user-orders"]; got.SchemaMismatches != mismatches+300 || got.ModelErrors != 0 {
		t.Errorf("the counters are %+v, want 300 schemas that differ", got)
	}
	next := r.train()
	checkSet(t, e, champion+" champion schema_mismatch", next.Version+" challenger")
	if got := feed(1); len(got) != 2 || got[0] != champion+" champion iforest schema_mismatch" || !strings.HasPrefix(got[1], next.Version+" challenger iforest 0") && !strings.HasPrefix(got[1], next.Version+" challenger iforest 1") {
		t.Errorf("the models said %q", got)
	}
	if err := e.PromoteModel(t.Context(), "user-orders", "v9"); err == nil {
		t.Error("a version that is not there is promoted")
	}

	reload(old)
	checkSet(t, e, champion+" champion", next.Version+" challenger schema_mismatch")
	if got := feed(1); len(got) != 2 || !strings.HasPrefix(got[0], champion+" champion iforest ") || strings.Contains(got[0], "schema") || got[1] != next.Version+" challenger iforest schema_mismatch" {
		t.Errorf("with the old features again the models said %q", got)
	}
	if err := e.PromoteModel(t.Context(), "user-orders", next.Version); err == nil || !strings.Contains(err.Error(), "other features") {
		t.Errorf("a version of other features is promoted: %v", err)
	}
	r.stop()
}

// TestEngine_sameRows has a stream whose every event looks the same: no model comes of it,
// or it would give each of them the highest score.
func TestEngine_sameRows(t *testing.T) {
	checkGoroutines(t)
	storage := newMemory(t, store.Budget{})
	bodies := make([]string, 400)
	for i := range bodies {
		bodies[i] = anEvent(i, 10)
	}
	log := newRecordLog("main", "t", bodies...)
	r := run(t, newEngine(t, loadConfig(t, modelConfig(small, everyOrder)), storage, map[string]*recordLog{"main": log}))
	waitPosition(t, storage, log)
	if last := r.train(); last.Status != model.StatusSkipped || !strings.Contains(last.Reason, "the same score") {
		t.Errorf("the pass ended with %+v", last)
	}
	checkVersions(t, storage)
	log.add(anEvent(9000, 10))
	waitPosition(t, storage, log)
	if d := decisionsBy(t, storage)["o9000"]; d.Score != 0 || len(d.Models) != 0 || !slices.Equal(d.Rules, []string{"every"}) {
		t.Errorf("the next decision is %+v, want it by the rules", d)
	}
	r.stop()
}

// TestEngine_publicationFails has a storage that does not take the end of a pass, or does
// not make it last. Run ends with its error, the pipeline has scored by the old set to the
// end, and the next engine knows as much as the storage does.
func TestEngine_publicationFails(t *testing.T) {
	broken := errors.New("disk is full")
	for _, operation := range []string{"apply", "sync"} {
		t.Run(operation, func(t *testing.T) {
			checkGoroutines(t)
			cfg := loadConfig(t, modelConfig(small))
			storage := &tap{Store: newMemory(t, store.Budget{})}
			log := newRecordLog("main", "t", manyEvents(0, 300)...)
			r := run(t, newEngine(t, cfg, storage, map[string]*recordLog{"main": log}))
			waitPosition(t, storage.Store, log)
			r.upload(modelFile{version: "v1", border: 50, low: 0.1, high: 0.2})
			before := dump(t, storage.Store)
			set := setOf(r.engine)
			failed := make(chan *model.Set, 1)
			storage.set(func(name, _ string) error {
				if name != operation {
					return nil
				}
				failed <- setOf(r.engine)
				return broken
			})
			if err := r.engine.TrainModel("user-orders"); err != nil {
				t.Fatal(err)
			}
			if err := r.wait(); !errors.Is(err, broken) {
				t.Errorf("Run returned %v, want the error of the storage", err)
			}
			if got := receive(t, "write that failed", failed); got != set {
				t.Errorf("before the storage has the version the pipeline scores by %+v", got)
			}
			storage.set(nil)
			next := newEngine(t, cfg, storage, nil)
			if operation == "sync" {
				// What is not made last may be there and may be not, but whole.
				last := setOf(next).LastTrain
				checkVersions(t, storage.Store, "v1 champion", last.Version+" challenger")
				return
			}
			checkDump(t, dump(t, storage.Store), before)
			checkSet(t, next, "v1 champion")
		})
	}
}

// TestEngine_publicationTooBig has a bundle that does not go into a transaction: the pass
// fails, and the loop works on.
func TestEngine_publicationTooBig(t *testing.T) {
	checkGoroutines(t)
	storage := newProbe(newMemory(t, store.Budget{}))
	log := newRecordLog("main", "t", manyEvents(0, 300)...)
	r := run(t, newEngine(t, loadConfig(t, modelConfig(small)), storage, map[string]*recordLog{"main": log}))
	waitPosition(t, storage, log)
	r.upload(modelFile{version: "v1", border: 50, low: 0.1, high: 0.2})
	storage.mu.Lock()
	storage.before = func(_ int, b *store.Batch) error {
		if b.Size() > 4000 {
			return fmt.Errorf("apply: %w", store.ErrBatchTooBig)
		}
		return nil
	}
	storage.mu.Unlock()
	if last := r.train(); last.Status != model.StatusFailed || !strings.Contains(last.Reason, store.ErrBatchTooBig.Error()) {
		t.Errorf("the pass ended with %+v", last)
	}
	checkVersions(t, storage, "v1 champion")
	checkSet(t, r.engine, "v1 champion")
	log.add(anEvent(9000, 1))
	waitPosition(t, storage, log)
	r.stop()
	if got := r.engine.Counts().Pipelines["user-orders"].Trainings; got != (TrainingCounts{Failed: 1}) {
		t.Errorf("the passes are %+v", got)
	}
}

// TestEngine_labelInForce corrects the labels of the entities after their snapshots were
// made. A pass, a trial of a rule and an export go by what the labels say now, and entities
// with the label 1 leave the background with every row they have.
func TestEngine_labelInForce(t *testing.T) {
	checkGoroutines(t)
	storage := newMemory(t, store.Budget{})
	log := newRecordLog("main", "t", manyEvents(0, 600)...)
	section := `{iforest: {trees: 10, sample: 32}, gbdt: {trees: 5}, train: {every: 0, min_samples: 600, min_positives: 30, selfcheck_vectors: 5}}`
	r := run(t, newEngine(t, loadConfig(t, modelConfig(section)), storage, map[string]*recordLog{"main": log}))
	waitPosition(t, storage, log)
	p := described(r.engine)
	trial := func() *rule.BacktestResult {
		t.Helper()
		result, err := rule.Backtest(t.Context(), storage, &p, "f.amount_1h >= 500")
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	markUsers(t, storage, p, 0, 40)
	before := trial()
	if before.Rows != 640 || before.Matched != 40 || before.Positives != 40 || *before.Precision != 1 || *before.Recall != 1 {
		t.Errorf("before the corrections a trial gives %+v", before)
	}
	corrected := map[string]string{}
	for i := range 11 {
		corrected[fmt.Sprintf("lc/marked/user/marked-%d", i)] = `{"v":1,"value":0,"time":1773480413120}`
	}
	putValues(t, storage, corrected)
	after := trial()
	if after.Rows != 640 || after.Matched != 40 || after.Positives != 29 || after.Negatives != 11 || *after.Precision != 29.0/40 || *after.Recall != 1 {
		t.Errorf("after the corrections a trial gives %+v", after)
	}
	var exported bytes.Buffer
	if err := model.ExportCSV(t.Context(), storage, &p, &exported); err != nil {
		t.Fatal(err)
	}
	if ones, zeros := strings.Count(exported.String(), ",1,2026"), strings.Count(exported.String(), ",0,2026"); ones != 29 || zeros != 11 {
		t.Errorf("the export has %d rows of the label 1 and %d of 0, want 29 and 11", ones, zeros)
	}
	// 29 positive snapshots are short of gbdt, though 40 were made with the label 1.
	if last := r.train(); last.Status != model.StatusDone || registryIn(t, storage).Versions[0].Algo != "iforest" {
		t.Errorf("the pass ended with %+v and the registry %+v", last, registryIn(t, storage).Versions)
	}
	// Entities of the reservoir without any snapshot: their rows go, 640 less 41 are left.
	labeled := map[string]string{}
	for i := range 41 {
		labeled[fmt.Sprintf("lc/marked/user/u%d", i)] = `{"v":1,"value":1,"time":1773480413120}`
	}
	putValues(t, storage, labeled)
	if last := r.train(); last.Status != model.StatusSkipped || last.Reason != "not enough samples: 599 of 600" {
		t.Errorf("the pass ended with %+v", last)
	}
	// A snapshot of an entity that has no label is a storage that contradicts itself.
	lost := store.NewBatch()
	lost.Delete([]byte("lc/marked/user/marked-20"))
	if err := storage.Apply(t.Context(), lost); err != nil {
		t.Fatal(err)
	}
	if last := r.train(); last.Status != model.StatusFailed || !strings.Contains(last.Reason, "lc/marked/user/marked-20") {
		t.Errorf("the pass ended with %+v", last)
	}
	if _, err := rule.Backtest(t.Context(), storage, &p, "true"); err == nil || !strings.Contains(err.Error(), "lc/marked/user/marked-20") {
		t.Errorf("the trial ended with %v", err)
	}
	if err := model.ExportCSV(t.Context(), storage, &p, &exported); err == nil || !strings.Contains(err.Error(), "lc/marked/user/marked-20") {
		t.Errorf("the export ended with %v", err)
	}
	r.stop()
}

// TestEngine_failureIsNotOfThePass fails a batch while a pass waits for the loop. The pass
// is given up like one that a stop meets: the log does not say that the training failed.
func TestEngine_failureIsNotOfThePass(t *testing.T) {
	checkGoroutines(t)
	broken := errors.New("disk is full")
	for range 100 {
		storage := &tap{Store: newMemory(t, store.Budget{})}
		log := newRecordLog("main", "t")
		lines := &logBuffer{}
		e, err := New(t.Context(), options(loadConfig(t, modelConfig(small)), storage, map[string]*recordLog{"main": log}, lines))
		if err != nil {
			t.Fatal(err)
		}
		// The pass looks at the end of the loop without a sleep, so that it is the first
		// to see it.
		waits := make(chan struct{})
		e.trainer = model.NewTrainer(model.TrainerOptions{
			Options: e.modelOptions(),
			Begin: func(context.Context, string) (model.Job, error) {
				close(waits)
				for {
					select {
					case <-e.stopped:
						return model.Job{}, errStopped
					default:
					}
				}
			},
		})
		e.trainer.Follow([]model.Plan{{Pipeline: "user-orders", Algo: "iforest"}})
		r := run(t, e)
		if err := e.TrainModel("user-orders"); err != nil {
			t.Fatal(err)
		}
		receive(t, "pass at the loop", waits)
		storage.set(func(operation, _ string) error {
			if operation == "apply" {
				return broken
			}
			return nil
		})
		log.add(anEvent(0, 1))
		if err := r.wait(); !errors.Is(err, broken) {
			t.Fatalf("Run returned %v, want %v", err, broken)
		}
		if told := lines.lines("left no result"); len(told) > 0 {
			t.Fatalf("the end of the engine is told as a failure of the pass:\n%s", told[0])
		}
	}
}

// TestEngine_tooBigBundle uploads a bundle over the limit and has a pass whose forest would
// not fit in one. Both are refused with the limit, and the rules decide on.
func TestEngine_tooBigBundle(t *testing.T) {
	checkGoroutines(t)
	storage := newMemory(t, store.Budget{})
	log := newRecordLog("main", "t", manyEvents(0, 600)...)
	section := `{iforest: {trees: 1000000000, sample: 256}, train: {every: 0, min_samples: 100, selfcheck_vectors: 1}}`
	r := run(t, newEngine(t, loadConfig(t, modelConfig(section)), storage, map[string]*recordLog{"main": log}))
	waitPosition(t, storage, log)
	limit := fmt.Sprint(32 << 20)
	bundle := append(fileOf("v1").bundle(t, described(r.engine)), strings.Repeat(" ", 32<<20)...)
	if _, err := r.engine.RegisterModel(t.Context(), "user-orders", bundle); err == nil || !strings.HasPrefix(err.Error(), "format: ") || !strings.Contains(err.Error(), limit) {
		t.Errorf("an upload over the limit: %v", err)
	}
	if last := r.train(); last.Status != model.StatusFailed || !strings.Contains(last.Reason, limit) {
		t.Errorf("the pass ended with %+v", last)
	}
	checkVersions(t, storage)
	r.stop()
}

// TestEngine_passOfAPipelineThatIsGone takes the pipeline out of the config while its pass
// is under way: nothing of the pass is written.
func TestEngine_passOfAPipelineThatIsGone(t *testing.T) {
	checkGoroutines(t)
	storage := &tap{Store: newMemory(t, store.Budget{})}
	log := newRecordLog("main", "t", manyEvents(0, 300)...)
	lines := &logBuffer{}
	text := modelConfig(small)
	e, err := New(t.Context(), options(loadConfig(t, text), storage, map[string]*recordLog{"main": log}, lines))
	if err != nil {
		t.Fatal(err)
	}
	r := run(t, e)
	waitPosition(t, storage.Store, log)
	r.upload(modelFile{version: "v1", border: 50, low: 0.1, high: 0.2})
	before := dump(t, storage.Store)
	held, release := storage.holdAt("scan", "v/user-orders/r/")
	defer release()
	if err := e.TrainModel("user-orders"); err != nil {
		t.Fatal(err)
	}
	receive(t, "pass in the middle", held)
	gone := e.setup.pipelines[0].models
	if err := e.Reload(t.Context(), loadConfig(t, strings.Replace(text, "name: user-orders", "name: other-orders", 1))); err != nil {
		t.Fatal(err)
	}
	if left := len(gone.Set().Members); left != 0 {
		t.Errorf("the pipeline that is gone still has %d scorers", left)
	}
	release()
	waitFor(t, "end of the pass", func() bool { return len(lines.lines("left no result")) == 1 })
	checkDump(t, dump(t, storage.Store), before)
	if got := e.Counts().Pipelines; len(got) != 1 || got["other-orders"].Trainings != (TrainingCounts{}) {
		t.Errorf("the counters are %+v", got)
	}
	// Its models come back with it.
	if err := e.Reload(t.Context(), loadConfig(t, text)); err != nil {
		t.Fatal(err)
	}
	checkSet(t, e, "v1 champion")
	r.stop()
}
