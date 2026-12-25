package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"math/rand/v2"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/ml/gbdt"
	"github.com/MoloF/unifraud/internal/model"
	"github.com/MoloF/unifraud/internal/output"
	"github.com/MoloF/unifraud/internal/source"
	"github.com/MoloF/unifraud/internal/store"
)

// modelConfig is a config of one pipeline with two features and a label. more are the
// lines of the pipeline after the section model, such as its rules and its policy.
func modelConfig(section string, more ...string) string {
	return `engine: {workers: 4, max_batch: 100}
sources:
  - {name: main, type: kafka, brokers: ["127.0.0.1:1"], topics: [t]}
routes:
  - name: orders
    topics: [t]
    event:
      id: =body.id
      time: =body.at
      type: orders.created
      entity: {type: user, id: =body.user}
      attrs: {amount: =body.amount}
pipelines:
  - name: user-orders
    entity_type: user
    label: marked
    features:
      - {name: amount_1h, agg: sum, value: e.amount, window: 1h}
      - {name: orders_1h, agg: count, window: 1h}
    model: ` + section + "\n" + strings.Join(more, "")
}

// onRequest is a section model with training by request alone.
const onRequest = `{train: {every: 0}}`

// everyOrder stores the decision on every event and is not in the way of the scores: its
// own is 0.
const everyOrder = "    rules: [{name: every, when: 'true', score: 0}]\n"

// anEvent is an event of a user of its own, so amount_1h is its amount. The events go a
// second after another.
func anEvent(number int, amount float64) string {
	return fmt.Sprintf(`{"id": "o%d", "at": %q, "user": "u%d", "amount": %v}`,
		number, start.Add(time.Duration(number)*time.Second).Format(time.RFC3339Nano), number, amount)
}

// manyEvents are events with amounts from 0 to 99 in no order.
func manyEvents(from, count int) []string {
	bodies := make([]string, count)
	for i := range bodies {
		number := from + i
		bodies[i] = anEvent(number, float64(number*37%100)+float64(number%7)/8)
	}
	return bodies
}

// modelFile is a small bundle: a tree that asks whether amount_1h is under a border.
type modelFile struct {
	version   string
	border    float64
	low, high float64
	// usual are p01, p50 and p99 of the features, nil for a bundle without them.
	usual [][3]float64
}

func (m modelFile) weights() *gbdt.Model {
	logOdds := func(p float64) float64 { return math.Log(p / (1 - p)) }
	return &gbdt.Model{Objective: gbdt.Logloss, Trees: []gbdt.Tree{{
		Feature: []int{0, -1, -1}, Threshold: []float64{m.border, 0, 0}, Left: []int{1, 0, 0}, Right: []int{2, 0, 0},
		Value: []float64{0, logOdds(m.low), logOdds(m.high)},
	}}}
}

// score is what the model gives for an amount.
func (m modelFile) score(amount float64) float64 { return m.weights().Score([]float64{amount, 1}) }

type object = map[string]any

func (m modelFile) manifest(p model.Pipeline) object {
	var vectors []object
	for _, amount := range []float64{m.border - 1, m.border, m.border + 1} {
		vectors = append(vectors, object{"x": []float64{amount, 1}, "raw": m.score(amount), "calibrated": m.score(amount)})
	}
	manifest := object{
		"format": "unifraud-bundle/1", "name": "orders", "version": m.version, "algo": "gbdt", "pipeline": p.Name,
		"schema_hash": p.SchemaHash, "features": p.Features, "calibration": object{"kind": "identity"}, "selfcheck": object{"vectors": vectors},
	}
	if m.usual != nil {
		stats := object{}
		for i, name := range p.Features {
			u := m.usual[i]
			stats[name] = object{"p01": u[0], "p25": u[0], "p50": u[1], "p75": u[2], "p99": u[2]}
		}
		manifest["feature_stats"] = stats
	}
	return manifest
}

func (m modelFile) bundle(t testing.TB, p model.Pipeline) []byte {
	t.Helper()
	return encoded(t, object{"manifest": m.manifest(p), "model": m.weights()})
}

// remoteFile is a bundle of an external model whose raw scores are from 0 to 2: the
// calibration halves them.
func remoteFile(t testing.TB, p model.Pipeline, version, address string, raw float64) []byte {
	t.Helper()
	manifest := modelFile{version: version, border: 1, low: 0.5, high: 0.5}.manifest(p)
	manifest["algo"] = "remote"
	manifest["calibration"] = object{"kind": "ecdf", "quantiles": []float64{0, 2}}
	manifest["selfcheck"] = object{"vectors": []object{{"x": []float64{1, 1}, "raw": raw, "calibrated": raw / 2}}}
	return encoded(t, object{"manifest": manifest, "model": object{"url": address, "name": "m"}})
}

func encoded(t testing.TB, value any) []byte {
	t.Helper()
	text, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return text
}

// described is what the models know about the first pipeline of an engine.
func described(e *Engine) model.Pipeline { return setOf(e).Pipeline }

// setOf is what the first pipeline of an engine scores by. The models of a pipeline are
// the same as long as the config has it.
func setOf(e *Engine) *model.Set { return e.setup.pipelines[0].models.Set() }

// upload registers a bundle at an engine that works.
func (r *running) upload(m modelFile) {
	r.t.Helper()
	r.register(m.version, m.bundle(r.t, described(r.engine)))
}

func (r *running) register(version string, bundle []byte) {
	r.t.Helper()
	got, err := r.engine.RegisterModel(context.Background(), "user-orders", bundle)
	if err != nil || got != version {
		r.t.Fatalf("register %s: version %q, error %v", version, got, err)
	}
}

// train asks for a pass and waits for its end.
func (r *running) train() *model.LastTrain {
	r.t.Helper()
	before := setOf(r.engine).LastTrain
	if err := r.engine.TrainModel("user-orders"); err != nil {
		r.t.Fatal(err)
	}
	waitFor(r.t, "end of the pass", func() bool { return setOf(r.engine).LastTrain != before })
	waitIdle(r.t)
	return setOf(r.engine).LastTrain
}

// waitIdle waits until the trainer waits for work. A pass is still under way for a moment
// after its end is written: it is counted and told in the log then.
func waitIdle(t testing.TB) {
	t.Helper()
	waitFor(t, "rest of the trainer", func() bool {
		return slices.ContainsFunc(goroutines(), func(stack string) bool { return strings.Contains(stack, "internal/model.(*Trainer).sleep") })
	})
}

// registryIn is the registry of the pipeline in a storage.
func registryIn(t testing.TB, s store.Store) *model.Registry {
	t.Helper()
	registry, err := model.ReadRegistry(context.Background(), s, "user-orders")
	if err != nil {
		t.Fatal(err)
	}
	return registry
}

// checkVersions compares the versions of the registry with their roles, in the order they
// were registered in, and the bundles in the storage with them.
func checkVersions(t testing.TB, s store.Store, want ...string) {
	t.Helper()
	var got, bundles []string
	for _, v := range registryIn(t, s).Versions {
		got = append(got, v.Version+" "+v.Role)
		bundles = append(bundles, "mb/user-orders/"+v.Version)
	}
	if !slices.Equal(got, want) {
		t.Errorf("the registry has %q, want %q", got, want)
	}
	slices.Sort(bundles)
	if kept := slices.Sorted(maps.Keys(scan(t, s, store.KeyPrefix(store.PrefixBundle)))); !slices.Equal(kept, bundles) {
		t.Errorf("the storage has the bundles %q, want %q", kept, bundles)
	}
}

// checkSet compares what the pipeline scores by, such as "v1 champion".
func checkSet(t testing.TB, e *Engine, want ...string) {
	t.Helper()
	var got []string
	for _, member := range setOf(e).Members {
		text := member.Version + " " + member.Role
		if member.Failure != "" {
			text += " " + member.Failure
		}
		got = append(got, text)
	}
	if !slices.Equal(got, want) {
		t.Errorf("the pipeline scores by %q, want %q", got, want)
	}
}

// decisionsBy returns the stored decisions of the pipeline by the IDs of their events. No
// event has two.
func decisionsBy(t testing.TB, s store.Store) map[string]output.Decision {
	t.Helper()
	found := make(map[string]output.Decision)
	for key, value := range scan(t, s, store.KeyPrefix(store.PrefixDecision, "user-orders")) {
		var d output.Decision
		if err := store.DecodeJSON([]byte(value), &d); err != nil {
			t.Fatalf("decode %s: %v", key, err)
		}
		if _, ok := found[d.EventID]; ok {
			t.Errorf("the event %s has two decisions", d.EventID)
		}
		found[d.EventID] = d
	}
	return found
}

// said is what the models of a decision said, such as "v1 champion gbdt 0.42".
func said(d output.Decision) []string {
	var texts []string
	for _, m := range d.Models {
		text := m.Version + " " + m.Role + " " + m.Algo
		if m.Score != nil {
			text += fmt.Sprintf(" %.4g", *m.Score)
		}
		if m.RawScore != nil {
			text += fmt.Sprintf(" of %.4g", *m.RawScore)
		}
		if m.Error != "" {
			text += " " + m.Error
		}
		texts = append(texts, text)
	}
	return texts
}

// TestEngine_championScore goes over the ways the score of the champion meets the rules
// and the policy.
func TestEngine_championScore(t *testing.T) {
	const policy = "    policy: {mode: active, flag_at: 0.9, act_at: 0.99, action: review}\n"
	champion := modelFile{version: "v1", border: 50, low: 0.42, high: 0.95}
	sure := modelFile{version: "v1", border: 50, low: 0.42, high: 0.995}
	for _, tt := range []struct {
		name  string
		rules string
		file  modelFile
		// amount is under the border or above it.
		amount float64
		score  float64
		// raw is "none" for a decision that is not stored.
		raw, action string
		reasons     int
	}{
		{"a rule of flag is above the model", "{name: a, when: 'true'}", champion, 10, 0.9, "flag", "review", 1},
		{"a rule of act is above the model", "{name: a, when: 'true', level: act, action: hold}", champion, 90, 1, "act", "hold", 1},
		{"the model is above a rule", "{name: a, when: 'true', score: 0.5}", champion, 90, champion.score(90), "flag", "review", 1},
		{"the model alone says none", "{name: a, when: 'false'}", champion, 10, champion.score(10), "none", "", 0},
		{"the model alone says flag", "{name: a, when: 'false'}", champion, 90, champion.score(90), "flag", "review", 0},
		{"the model alone says act", "{name: a, when: 'false'}", sure, 90, sure.score(90), "act", "review", 0},
		{"a rule reads the score", "{name: a, when: score > 0.4 && score < 0.5, level: act, action: hold}", champion, 10, 1, "act", "hold", 1},
		{"a rule reads another score", "{name: a, when: score > 0.5}", champion, 10, champion.score(10), "none", "", 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			checkGoroutines(t)
			storage := newMemory(t, store.Budget{})
			// The answer has the decisions of every level.
			r := run(t, newEngine(t, loadConfig(t, modelConfig(onRequest, "    rules: ["+tt.rules+"]\n", policy)), storage, nil))
			r.upload(tt.file)
			status, text, err := post(serve(t, r.engine), "t?sync=1", anEvent(1, tt.amount))
			if err != nil || status != http.StatusOK {
				t.Fatalf("answer %d %s, error %v", status, text, err)
			}
			var reply syncReply
			if err := json.Unmarshal([]byte(text), &reply); err != nil || len(reply.Decisions) != 1 {
				t.Fatalf("answer %s, error %v", text, err)
			}
			d := reply.Decisions[0]
			if d.Score != tt.score || string(d.RawLevel) != tt.raw || d.Level != d.RawLevel || d.Action != tt.action || len(d.Reasons) != tt.reasons {
				t.Errorf("decision %+v, want the score %v, the level %s, the action %q and %d reasons", d, tt.score, tt.raw, tt.action, tt.reasons)
			}
			raw := fmt.Sprintf("%.4g", tt.file.score(tt.amount))
			if got, want := said(*d), []string{"v1 champion gbdt " + raw + " of " + raw}; !slices.Equal(got, want) {
				t.Errorf("the models said %q, want %q", got, want)
			}
			if stored := len(decisionsBy(t, storage)); stored != map[bool]int{true: 1}[tt.raw != "none"] {
				t.Errorf("%d decisions are stored at the level %s", stored, tt.raw)
			}
			r.stop()
		})
	}
}

// TestEngine_challengerIsSilent gives two engines the same records, one with a challenger
// and one without. The challenger says the opposite of the champion, and the decisions
// are the same in everything but models.
func TestEngine_challengerIsSilent(t *testing.T) {
	policy := "    policy: {mode: active, flag_at: 0.9, act_at: 0.99}\n"
	rules := "    rules: [{name: high, when: score > 0.9, score: 0.1}, {name: some, when: e.amount % 5 == 0, score: 0.2}]\n"
	cfg := loadConfig(t, modelConfig(onRequest, rules, policy))
	champion := modelFile{version: "v1", border: 50, low: 0.1, high: 0.95, usual: [][3]float64{{1, 40, 80}, {1, 1, 1}}}
	challenger := modelFile{version: "v2", border: 50, low: 0.999, high: 0.1, usual: [][3]float64{{0, 1, 2}, {2, 2, 2}}}
	log := newRecordLog("main", "t", manyEvents(0, 300)...)
	stream := func(files ...modelFile) (map[string]output.Decision, map[string]string, *model.Registry) {
		storage := newMemory(t, store.Budget{})
		r := run(t, newEngine(t, cfg, storage, map[string]*recordLog{}))
		for _, file := range files {
			r.upload(file)
		}
		r.stop()
		if err := feedAll(newEngine(t, cfg, storage, nil), storage, log, 40); err != nil {
			t.Fatal(err)
		}
		return decisionsBy(t, storage), dump(t, storage), registryIn(t, storage)
	}
	alone, want, _ := stream(champion)
	both, got, registry := stream(champion, challenger)
	if len(alone) < 100 {
		t.Fatalf("%d decisions are stored; the test checks too little", len(alone))
	}
	if len(both) != len(alone) {
		t.Fatalf("%d decisions with a challenger, %d without", len(both), len(alone))
	}
	for id, d := range both {
		if len(d.Models) != 2 || d.Models[1].Version != "v2" || d.Models[1].Role != model.RoleChallenger || d.Models[1].Score == nil {
			t.Fatalf("the models of %s are %+v, want the champion and the challenger", id, d.Models)
		}
		d.Models = d.Models[:1]
		if !reflect.DeepEqual(d, alone[id]) {
			t.Fatalf("decision with a challenger\n%+v, without\n%+v", d, alone[id])
		}
	}
	// Nothing else in the storage knows about the challenger.
	for _, all := range []map[string]string{got, want} {
		maps.DeleteFunc(all, func(key, _ string) bool {
			return strings.HasPrefix(key, "mb/") || strings.HasPrefix(key, "mr/") || strings.HasPrefix(key, "d/")
		})
	}
	checkDump(t, got, want)

	above := map[string]int64{}
	for i := range 300 {
		amount := float64(i*37%100) + float64(i%7)/8
		if champion.score(amount) >= 0.9 {
			above["v1"]++
		}
		if challenger.score(amount) >= 0.9 {
			above["v2"]++
		}
	}
	for _, v := range registry.Versions {
		if v.Scored != 300 || v.AboveFlag != above[v.Version] || v.AboveAct != map[string]int64{"v2": above["v2"]}[v.Version] {
			t.Errorf("the counters of %s are %d, %d and %d, want 300 and %d above the threshold", v.Version, v.Scored, v.AboveFlag, v.AboveAct, above[v.Version])
		}
	}
}

// TestEngine_changesUnderLoad promotes a challenger and rolls it back again and again while
// batches go on. A batch has one champion, and every event is scored once.
func TestEngine_changesUnderLoad(t *testing.T) {
	checkGoroutines(t)
	const size, changes = 100, 30
	storage := newMemory(t, store.Budget{})
	log := newRecordLog("main", "t")
	o := options(loadConfig(t, modelConfig(onRequest, everyOrder)), storage, map[string]*recordLog{"main": log}, &logBuffer{})
	// The log hears of the new roles in the middle of a change. Batches always wait here,
	// and none may go on until the change is over.
	o.Log = slog.New(slog.NewJSONHandler(writerFunc(func(line []byte) {
		if bytes.Contains(line, []byte("a model has a new role")) {
			before := position(t, storage, log)
			time.Sleep(time.Millisecond)
			if after := position(t, storage, log); after != before {
				t.Errorf("the loop went from %d to %d in the middle of a change", before, after)
			}
		}
	}), nil))
	e, err := New(t.Context(), o)
	if err != nil {
		t.Fatal(err)
	}
	r := run(t, e)
	r.upload(modelFile{version: "v1", border: 50, low: 0.1, high: 0.2})
	r.upload(modelFile{version: "v2", border: 50, low: 0.3, high: 0.4})

	stop, fed := make(chan struct{}), make(chan int)
	go func() {
		number := 0
		for {
			select {
			case <-stop:
				fed <- number
				return
			default:
			}
			// A batch is always whole: more than one of them waits.
			if next, _, err := positionOf(storage, log); err != nil || int64(number)-next < 3*size {
				log.add(manyEvents(number, size)...)
				number += size
			}
		}
	}()
	ctx := context.Background()
	champions := []string{"v1", "v2"}
	for i := range changes {
		var err error
		if i%3 == 0 {
			err = r.engine.PromoteModel(ctx, "user-orders", champions[1])
		} else {
			err = r.engine.RollbackModel(ctx, "user-orders")
		}
		if err != nil {
			t.Fatalf("change %d: %v", i, err)
		}
		champions[0], champions[1] = champions[1], champions[0]
		registry := registryIn(t, storage)
		if registry.Champion != champions[0] || registry.Previous != champions[1] {
			t.Fatalf("change %d: the champion is %s and the one before %s, want %v", i, registry.Champion, registry.Previous, champions)
		}
		// The next change comes after some batches.
		from := position(t, storage, log)
		waitFor(t, "batch by the new champion", func() bool { return position(t, storage, log) >= from+size })
	}
	close(stop)
	total := receive(t, "number of the events", fed)
	waitPosition(t, storage, log)
	r.stop()

	stored := decisionsBy(t, storage)
	if len(stored) != total {
		t.Fatalf("%d decisions on %d events", len(stored), total)
	}
	seen := map[string]int64{}
	for batch := 0; batch < total; batch += size {
		by := ""
		for number := batch; number < batch+size; number++ {
			d := stored[fmt.Sprintf("o%d", number)]
			var ruling []output.Model
			for _, m := range d.Models {
				seen[m.Version]++
				if m.Role == model.RoleChampion {
					ruling = append(ruling, m)
				}
			}
			if len(ruling) != 1 || ruling[0].Score == nil || *ruling[0].Score != d.Score {
				t.Fatalf("event %d has the models %q and the score %v, want it of the only champion", number, said(d), d.Score)
			}
			if by == "" {
				by = ruling[0].Version
			}
			if ruling[0].Version != by {
				t.Fatalf("the batch from %d has the champions %s and %s", batch, by, ruling[0].Version)
			}
		}
	}
	if seen["v1"] == 0 || seen["v2"] == 0 {
		t.Errorf("the versions have scored %v events; the test checks too little", seen)
	}
	for _, v := range registryIn(t, storage).Versions {
		if v.Scored != seen[v.Version] {
			t.Errorf("the registry counts %d scores of %s, the decisions have %d", v.Scored, v.Version, seen[v.Version])
		}
	}
}

type writerFunc func(line []byte)

func (w writerFunc) Write(line []byte) (int, error) {
	w(line)
	return len(line), nil
}

// badFiles are bundles that are refused, by what is wrong with them.
func badFiles(t testing.TB, p model.Pipeline) map[string]struct {
	bundle []byte
	want   string
} {
	good := modelFile{version: "v2", border: 50, low: 0.1, high: 0.9}
	edited := func(edit func(manifest object, weights *gbdt.Model)) []byte {
		manifest, weights := good.manifest(p), good.weights()
		edit(manifest, weights)
		return encoded(t, object{"manifest": manifest, "model": weights})
	}
	whole := good.bundle(t, p)
	return map[string]struct {
		bundle []byte
		want   string
	}{
		"cut off":          {whole[:len(whole)-9], "format: "},
		"another pipeline": {edited(func(m object, _ *gbdt.Model) { m["pipeline"] = "shop-orders" }), "schema: manifest.pipeline"},
		"another schema":   {edited(func(m object, _ *gbdt.Model) { m["schema_hash"] = strings.Repeat("0", 64) }), "schema: manifest.schema_hash"},
		"spoiled weights":  {edited(func(_ object, w *gbdt.Model) { w.Trees[0].Left[0] = 7 }), "structure: model: tree 0"},
		"a changed score": {edited(func(m object, _ *gbdt.Model) {
			m["selfcheck"].(object)["vectors"].([]object)[1]["raw"] = 0.5
		}), "selfcheck: vector 1"},
		"a version that is there": {edited(func(m object, _ *gbdt.Model) { m["version"] = "v1" }), "schema: manifest.version"},
	}
}

// TestEngine_badBundle uploads bundles that are not good. The storage keeps its models and
// its registry byte for byte, and the next batch is scored by the same champion.
func TestEngine_badBundle(t *testing.T) {
	checkGoroutines(t)
	storage := newMemory(t, store.Budget{})
	log := newRecordLog("main", "t")
	r := run(t, newEngine(t, loadConfig(t, modelConfig(onRequest, everyOrder)), storage, map[string]*recordLog{"main": log}))
	r.upload(modelFile{version: "v1", border: 50, low: 0.1, high: 0.2})
	number := 0
	for name, tt := range badFiles(t, described(r.engine)) {
		before := dump(t, storage)
		set := setOf(r.engine)
		version, err := r.engine.RegisterModel(context.Background(), "user-orders", tt.bundle)
		if err == nil || !strings.Contains(err.Error(), tt.want) || version != "" {
			t.Errorf("%s: version %q, error %v, want %q", name, version, err, tt.want)
		}
		checkDump(t, dump(t, storage), before)
		if setOf(r.engine) != set {
			t.Errorf("%s: the pipeline scores by another set", name)
		}
		log.add(anEvent(number, 90))
		waitPosition(t, storage, log)
		if got := said(decisionsBy(t, storage)[fmt.Sprintf("o%d", number)]); !slices.Equal(got, []string{"v1 champion gbdt 0.2 of 0.2"}) {
			t.Errorf("%s: the next event is scored by %q", name, got)
		}
		number++
	}
	if _, err := r.engine.RegisterModel(context.Background(), "nobody", nil); err == nil || !strings.Contains(err.Error(), `no pipeline "nobody"`) {
		t.Errorf("a bundle for a pipeline that is not there: %v", err)
	}
	r.stop()
}

// TestNew_spoiledChampion starts on a storage whose bundle of the champion is spoiled. The
// engine works, the version keeps its role and the reason, and the rules decide.
func TestNew_spoiledChampion(t *testing.T) {
	checkGoroutines(t)
	cfg := loadConfig(t, modelConfig(onRequest, "    rules: [{name: big, when: e.amount > 5, score: 0.3}, {name: scored, when: score > 0}]\n"))
	storage := newMemory(t, store.Budget{})
	r := run(t, newEngine(t, cfg, storage, nil))
	good := modelFile{version: "v1", border: 50, low: 0.8, high: 0.9}
	r.upload(good)
	r.upload(modelFile{version: "v2", border: 50, low: 0.5, high: 0.6})
	p := described(r.engine)
	r.stop()

	whole := good.bundle(t, p)
	changed := good.manifest(p)
	changed["selfcheck"].(object)["vectors"].([]object)[0]["raw"] = 0.5
	number := 0
	for name, tt := range map[string]struct {
		value  []byte
		reason string
	}{
		"cut off":         {whole[:len(whole)/2], "format: "},
		"a changed score": {encoded(t, object{"manifest": changed, "model": good.weights()}), "selfcheck: vector 0"},
		"gone":            {nil, "no bundle"},
	} {
		t.Run(name, func(t *testing.T) {
			writes := store.NewBatch()
			if tt.value == nil {
				writes.Delete([]byte("mb/user-orders/v1"))
			} else {
				writes.Put([]byte("mb/user-orders/v1"), tt.value)
			}
			if err := storage.Apply(context.Background(), writes); err != nil {
				t.Fatal(err)
			}
			log := newRecordLog("main", "t")
			lines := &logBuffer{}
			e, err := New(context.Background(), options(cfg, storage, map[string]*recordLog{"main": log}, lines))
			if err != nil {
				t.Fatalf("the engine does not start: %v", err)
			}
			checkSet(t, e, "v1 champion error", "v2 challenger")
			if reason := setOf(e).Members[0].LoadError; !strings.Contains(reason, tt.reason) {
				t.Errorf("the reason is %q, want %q", reason, tt.reason)
			}
			if got := lines.lines("a model is not loaded"); len(got) != 1 || !strings.Contains(got[0], `"WARN"`) || !strings.Contains(got[0], `"v1"`) {
				t.Errorf("the log has %q", got)
			}
			number++
			body := anEvent(number, 90)
			if err := e.process(context.Background(), batchOf(body, int64(number))); err != nil {
				t.Fatal(err)
			}
			d := decisionsBy(t, storage)[fmt.Sprintf("o%d", number)]
			if got := said(d); d.Score != 0.3 || len(d.Rules) != 1 || !slices.Equal(got, []string{"v1 champion gbdt error", "v2 challenger gbdt 0.6 of 0.6"}) {
				t.Errorf("the score is %v, the rules are %q and the models said %q; want 0.3 by the rule big alone", d.Score, d.Rules, got)
			}
			if counts := e.Counts().Pipelines["user-orders"]; counts.ModelErrors != 1 || counts.ModelTimeouts != 0 || counts.SchemaMismatches != 0 {
				t.Errorf("counters %+v, want one error of a model", counts)
			}
			checkVersionRoles(t, storage, "v1 champion", "v2 challenger")
		})
	}
}

// batchOf is a batch of one record.
func batchOf(body string, offset int64) *source.Batch {
	return source.NewBatch("main", nil, []event.Record{{Source: "main", Topic: "t", Offset: offset, Value: []byte(body), Time: start}})
}

func checkVersionRoles(t testing.TB, s store.Store, want ...string) {
	t.Helper()
	var got []string
	for _, v := range registryIn(t, s).Versions {
		got = append(got, v.Version+" "+v.Role)
	}
	if !slices.Equal(got, want) {
		t.Errorf("the registry has %q, want %q", got, want)
	}
}

// TestLoop_sampleOperations compares the chunks of a stream with a reservoir and without
// one. The reservoir adds the rows that have taken a slot and one value of its counters,
// and nothing for a decision that it has let go.
func TestLoop_sampleOperations(t *testing.T) {
	const size, records = 50, 400
	for _, tt := range []struct {
		name string
		seen int
	}{
		{"filling", 0},
		{"full", 1000},
		{"no slot at all", 1_000_000_000_000},
	} {
		t.Run(tt.name, func(t *testing.T) {
			log := newRecordLog("main", "t", manyEvents(0, records)...)
			feed := func(reservoir int) (storage *probe, ops int, bytes int64) {
				cfg := loadConfig(t, modelConfig(fmt.Sprintf(`{train: {every: 0, reservoir: %d}}`, reservoir)))
				storage = newProbe(newMemory(t, store.Budget{}))
				if tt.seen > 0 {
					hash := described(newEngine(t, cfg, storage, nil)).SchemaHash
					putValues(t, storage.Store, map[string]string{
						"vn/user-orders": fmt.Sprintf(`{"v":1,"schema_hash":%q,"reservoir":%d,"seen":%d,"labeled":{}}`, hash, size, tt.seen),
					})
				}
				storage.before = func(_ int, b *store.Batch) error {
					ops, bytes = ops+b.Len(), bytes+b.Size()
					return nil
				}
				if err := feedAll(newEngine(t, cfg, storage, nil), storage, log, records); err != nil {
					t.Fatal(err)
				}
				return storage, ops, bytes
			}
			_, plainOps, plainBytes := feed(0)
			sampled, ops, bytes := feed(size)
			// The storage had no row before.
			accepted := store.NewBatch()
			for key, value := range scan(t, sampled, store.KeyPrefix(store.PrefixSamples)) {
				accepted.Put([]byte(key), []byte(value))
			}
			rows := accepted.Len()
			for key, value := range scan(t, sampled, store.KeyPrefix(store.PrefixSampleCounts)) {
				accepted.Put([]byte(key), []byte(value))
			}
			t.Logf("%d of %d rows are taken", rows, records)
			if most := map[string]int{"filling": size, "full": size - 1, "no slot at all": 0}[tt.name]; rows > most || rows == 0 && most > 0 {
				t.Errorf("%d rows are taken, want up to %d", rows, most)
			}
			if ops-plainOps != accepted.Len() || bytes-plainBytes != accepted.Size() {
				t.Errorf("the reservoir adds %d operations and %d bytes, its rows and counters are %d and %d", ops-plainOps, bytes-plainBytes, accepted.Len(), accepted.Size())
			}
		})
	}
}

// TestEngine_keyThatIsNotText has records whose key is any bytes. As it is such a key names
// no entity: the storage would have it in the keys and other bytes in the samples, and the
// label of the entity would never be found. A record like that goes to the DLQ, and a hash
// of the same key is a key.
func TestEngine_keyThatIsNotText(t *testing.T) {
	for _, tt := range []struct {
		id          string
		failed      int
		wantSamples int
	}{{"=key", 1, 1}, {"=hash(key)", 0, 2}} {
		t.Run(tt.id, func(t *testing.T) {
			storage := newMemory(t, store.Budget{})
			log := newRecordLog("main", "t", anEvent(1, 1), anEvent(2, 2))
			log.records[0].Key, log.records[1].Key = "user-\xff\xfe", "user-1"
			cfg := loadConfig(t, strings.Replace(modelConfig(onRequest, everyOrder), "id: =body.user", "id: "+tt.id, 1))
			if err := feedAll(newEngine(t, cfg, storage, nil), storage, log, 10); err != nil {
				t.Fatal(err)
			}
			if failed := scan(t, storage, store.KeyPrefix(store.PrefixDLQ)); len(failed) != tt.failed {
				t.Errorf("%d records are in the DLQ, want %d", len(failed), tt.failed)
			}
			states := scan(t, storage, store.KeyPrefix(store.PrefixState))
			samples := scan(t, storage, store.KeyPrefix(store.PrefixSamples))
			if len(samples) != tt.wantSamples || len(states) != tt.wantSamples {
				t.Errorf("there are %d rows of the sample and %d states, want %d", len(samples), len(states), tt.wantSamples)
			}
			for at, value := range samples {
				var row struct{ Key string }
				if err := json.Unmarshal([]byte(value), &row); err != nil {
					t.Fatal(err)
				}
				if _, ok := states[string(store.Key(store.PrefixState, "user-orders", cfg.Pipelines[0].Key, row.Key))]; !ok {
					t.Errorf("the row %s is of the key %q, and there is no such state", at, row.Key)
				}
			}
		})
	}
}

// sampledConfig is ordersConfig with reservoirs so small that some hundred records take
// their slots many times over.
func sampledConfig(workers, maxBatch int) string {
	return strings.ReplaceAll(ordersConfig(workers, maxBatch), "model: {train: {every: 0}}", "model: {train: {every: 0, reservoir: 20}}")
}

// ordersModels gives the pipelines of ordersConfig their models: a champion that the engine
// has trained on a stream of its own, and a challenger from a file. It returns the bundles
// and the registries as they lie in the storage.
func ordersModels(t testing.TB) map[string]string {
	t.Helper()
	text := strings.ReplaceAll(ordersConfig(4, 100), "model: {train: {every: 0}}",
		"model: {iforest: {trees: 10, sample: 32}, train: {every: 0, min_samples: 100}}")
	memory := newMemory(t, store.Budget{})
	log := newRecordLog("main", "t", randomBodies(rand.New(rand.NewPCG(7, 7)), 400)...)
	r := run(t, newEngine(t, loadConfig(t, text), memory, map[string]*recordLog{"main": log}))
	waitPosition(t, memory, log)
	for _, p := range r.engine.setup.pipelines {
		if err := r.engine.TrainModel(p.file.Name); err != nil {
			t.Fatal(err)
		}
		waitFor(t, "end of the pass", func() bool { return p.models.Set().LastTrain != nil })
		if last := p.models.Set().LastTrain; last.Status != model.StatusDone {
			t.Fatalf("the pass of %s ended with %+v", p.file.Name, last)
		}
		described := p.models.Set().Pipeline
		weights := modelFile{version: "v2", border: 2, low: 0.2, high: 0.9995}
		manifest := weights.manifest(described)
		var vectors []object
		for _, first := range []float64{1, 3} {
			x := make([]float64, len(described.Features))
			x[0] = first
			vectors = append(vectors, object{"x": x, "raw": weights.weights().Score(x), "calibrated": weights.weights().Score(x)})
		}
		manifest["selfcheck"] = object{"vectors": vectors}
		if _, err := r.engine.RegisterModel(t.Context(), p.file.Name, encoded(t, object{"manifest": manifest, "model": weights.weights()})); err != nil {
			t.Fatal(err)
		}
	}
	r.stop()
	found := scan(t, memory, store.KeyPrefix(store.PrefixBundle))
	maps.Copy(found, scan(t, memory, store.KeyPrefix(store.PrefixRegistry)))
	return found
}

// withModels puts the models into an empty storage.
func withModels[S store.Store](t testing.TB, s S, models map[string]string) S {
	t.Helper()
	putValues(t, s, models)
	return s
}

// checkModelsAtWork checks that a stream over sampledConfig had both models of both
// pipelines score, and that some slots of the samples were taken more than once.
func checkModelsAtWork(t testing.TB, storage map[string]string) {
	t.Helper()
	for _, pipeline := range []string{"user-orders", "shop-orders"} {
		var counts struct{ Seen int64 }
		var registry struct {
			Versions []struct {
				Role   string
				Scored int64
			}
		}
		if err := errors.Join(json.Unmarshal([]byte(storage["vn/"+pipeline]), &counts), json.Unmarshal([]byte(storage["mr/"+pipeline]), &registry)); err != nil {
			t.Fatal(err)
		}
		if counts.Seen <= 20 {
			t.Errorf("%s: %d vectors are offered to 20 slots: no slot is taken twice", pipeline, counts.Seen)
		}
		if len(registry.Versions) != 2 {
			t.Fatalf("%s has %d versions, want 2", pipeline, len(registry.Versions))
		}
		for _, v := range registry.Versions {
			if v.Scored != counts.Seen {
				t.Errorf("%s: the %s has scored %d vectors of %d", pipeline, v.Role, v.Scored, counts.Seen)
			}
		}
	}
}
