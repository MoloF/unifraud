package model

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"testing"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/ml/gbdt"
	"github.com/MoloF/unifraud/internal/ml/iforest"
	"github.com/MoloF/unifraud/internal/store"
)

type object = map[string]any

// bundleOf is a small good bundle of an algorithm for a pipeline of two features. Its
// first feature parts the vectors at 4.5.
func bundleOf(t testing.TB, p *Pipeline, version, algo string) []byte {
	t.Helper()
	scale := calibration{Kind: calibrationIdentity}
	var raw func(x []float64) float64
	var weights any
	switch algo {
	case config.AlgoIForest:
		scale = calibration{Kind: calibrationECDF, Quantiles: []float64{0.2, 0.4, 0.6, 0.8}}
		forest := &iforest.Forest{Sample: 4, Trees: []iforest.Tree{{
			Feature: []int{0, -1, -1}, Threshold: []float64{4.5, 0, 0}, Left: []int{1, 0, 0}, Right: []int{2, 0, 0}, Size: []int{0, 3, 1},
		}}}
		raw, weights = forest.Score, forest
	case config.AlgoGBDT:
		model := &gbdt.Model{Objective: gbdt.Logloss, Base: -1, Trees: []gbdt.Tree{{
			Feature: []int{0, -1, -1}, Threshold: []float64{4.5, 0, 0}, Left: []int{1, 0, 0}, Right: []int{2, 0, 0}, Value: []float64{0, -2, 3},
		}}}
		raw, weights = model.Score, model
	}
	var vectors []object
	for _, x := range [][]float64{{1, 10}, {4.5, 10}, {9, 10}} {
		result, err := scale.result(raw(x))
		if err != nil {
			t.Fatal(err)
		}
		vectors = append(vectors, object{"x": x, "raw": result.Raw, "calibrated": result.Calibrated})
	}
	return encode(t, object{
		"manifest": object{
			"format": "unifraud-bundle/1", "name": "orders", "version": version, "algo": algo, "pipeline": p.Name,
			"schema_hash": p.SchemaHash, "features": p.Features, "calibration": scale, "selfcheck": object{"vectors": vectors},
			"feature_stats": object{
				p.Features[0]: object{"p01": 0, "p25": 1, "p50": 2, "p75": 3, "p99": 4},
				p.Features[1]: object{"p01": 10, "p25": 20, "p50": 30, "p75": 40, "p99": 50},
			},
			"trainer": object{"host": "a field of its own"},
		},
		"model": weights,
	})
}

func encode(t testing.TB, value any) []byte {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

// edit sets a value inside JSON by its path, or takes it out when the value is gone.
func edit(t testing.TB, data []byte, path string, value any) []byte {
	t.Helper()
	var root any
	if err := json.Unmarshal(data, &root); err != nil {
		t.Fatal(err)
	}
	at := root
	steps := strings.Split(path, ".")
	for i, step := range steps {
		last := i == len(steps)-1
		switch inside := at.(type) {
		case object:
			if last && value == gone {
				delete(inside, step)
			} else if last {
				inside[step] = value
			}
			at = inside[step]
		case []any:
			var place int
			if _, err := fmt.Sscan(step, &place); err != nil {
				t.Fatal(err)
			}
			if last {
				inside[place] = value
			}
			at = inside[place]
		default:
			t.Fatalf("there is no %s in the bundle", path)
		}
	}
	return encode(t, root)
}

// gone takes a value out.
var gone any = struct{}{}

func TestCheck_goodBundles(t *testing.T) {
	for _, algo := range []string{config.AlgoIForest, config.AlgoGBDT} {
		t.Run(algo, func(t *testing.T) {
			b := newBench(t, usual(t))
			data := bundleOf(t, b.pipeline(), "v1", algo)
			if err := b.upload(data); err != nil {
				t.Fatal(err)
			}
			b.checkRoles("v1:champion")
			b.checkMembers("v1:champion")
			// The bytes of the file are kept as they came.
			if got := dump(t, b.store, []byte("mb/")); got["mb/user-orders/v1"] != string(data) || len(got) != 1 {
				t.Errorf("the bundles in the storage are %v", got)
			}
			member := &b.models.Set().Members[0]
			low, high := member.Score(t.Context(), []float64{1, 10}), member.Score(t.Context(), []float64{9, 10})
			if low.Failure != "" || high.Failure != "" || low.Calibrated >= high.Calibrated {
				t.Errorf("the scores are %+v and %+v, want the second higher", low, high)
			}
			if typical := member.Typical(); len(typical) != 2 || typical[1] != (Range{P01: 10, P50: 30, P99: 50}) {
				t.Errorf("the usual ranges are %+v", typical)
			}
		})
	}
}

// What the manifest does not have to say may be missing.
func TestCheck_optionalFields(t *testing.T) {
	b := newBench(t, usual(t))
	data := edit(t, bundleOf(t, b.pipeline(), "v1", config.AlgoGBDT), "manifest.feature_stats", gone)
	if err := b.upload(data); err != nil {
		t.Fatal(err)
	}
	if typical := b.models.Set().Members[0].Typical(); typical != nil {
		t.Errorf("the usual ranges are %v, want none", typical)
	}
	// A trainer in another language allows for its own rounding.
	data = edit(t, bundleOf(t, b.pipeline(), "v2", config.AlgoGBDT), "manifest.selfcheck.vectors.1.raw", 0.88)
	if err := b.upload(data); err == nil {
		t.Error("a score that is far off has passed")
	}
	if err := b.upload(edit(t, data, "manifest.selfcheck.tolerance", 0.01)); err != nil {
		t.Errorf("a score within the tolerance has not passed: %v", err)
	}
}

// badBundles are the ways a bundle is spoiled, with the step that finds it and the place.
func badBundles(t testing.TB, p *Pipeline) []struct {
	name string
	data []byte
	want string
} {
	forest, boosting := bundleOf(t, p, "v2", config.AlgoIForest), bundleOf(t, p, "v2", config.AlgoGBDT)
	change := func(path string, value any) []byte { return edit(t, forest, path, value) }
	tree := func(rest object) object {
		one := object{"feature": []int{0, -1, -1}, "threshold": []float64{4.5, 0, 0}, "left": []int{1, 0, 0}, "right": []int{2, 0, 0}, "size": []int{0, 3, 1}}
		for name, value := range rest {
			one[name] = value
		}
		return one
	}
	return []struct {
		name string
		data []byte
		want string
	}{
		{"nothing", nil, "format: not JSON from byte 0 on"},
		{"cut off", forest[:len(forest)/2], "format: not JSON from byte "},
		{"data after the object", append(bytes.Clone(forest), "{}"...), "format: not JSON from byte "},
		{"null", []byte("null"), "format: manifest is missing"},
		{"a list", []byte("[1,2]"), "format: not an object"},
		{"a manifest of another type", []byte(`{"manifest":7,"model":{}}`), "format: manifest: not an object"},
		{"deep nesting", []byte(`{"manifest":` + strings.Repeat("[", 100_000)), "format: not JSON from byte "},
		{"no manifest", change("manifest", gone), "format: manifest is missing"},
		{"no weights", change("model", gone), "format: model is missing"},
		{"null for weights", change("model", nil), "format: model is missing"},
		{"another format", change("manifest.format", "unifraud-bundle/2"), "format: manifest.format is not unifraud-bundle/1"},
		{"no version", change("manifest.version", gone), "format: manifest.version is missing"},
		{"a version of a wrong form", change("manifest.version", "unlucky/1"), "format: manifest.version does not match"},
		{"a long version", change("manifest.version", strings.Repeat("v", 65)), "format: manifest.version does not match"},
		{"a version of another type", change("manifest.version", 2), "format: manifest: the field version has"},
		{"an unknown algorithm", change("manifest.algo", "unlucky"), "format: manifest.algo is not one of"},
		{"an algorithm of the config that is not one", change("manifest.algo", "auto"), "format: manifest.algo is not one of"},
		{"no features", change("manifest.features", gone), "format: manifest.features is missing"},
		{"features of another type", change("manifest.features", []any{1, 2}), "format: manifest: the field features has"},
		{"no calibration", change("manifest.calibration", gone), "format: manifest.calibration.kind is missing"},
		{"no selfcheck", change("manifest.selfcheck", gone), "format: manifest.selfcheck.vectors is missing"},
		{"a number out of range", bytes.Replace(forest, []byte(`"p99":50`), []byte(`"p99":1e999`), 1), "format: manifest: the field feature_stats.p99 has"},

		{"another pipeline", change("manifest.pipeline", "unlucky"), "schema: manifest.pipeline is not user-orders"},
		{"another schema", change("manifest.schema_hash", hashB), "schema: manifest.schema_hash is not " + hashA},
		{"other features", change("manifest.features", []string{"sum_30d", "orders_1h"}), "schema: manifest.features: feature 0 is not orders_1h"},
		{"fewer features", change("manifest.features", []string{"orders_1h"}), "schema: manifest.features has 1 names"},
		{"a version that is there", change("manifest.version", "v1"), "schema: manifest.version: the pipeline has this version already"},

		{"an unknown calibration", change("manifest.calibration.kind", "unlucky"), "structure: manifest.calibration: the kind is neither"},
		{"one point", change("manifest.calibration.quantiles", []float64{1}), "structure: manifest.calibration: 1 quantiles"},
		{"decreasing points", change("manifest.calibration.quantiles", []float64{1, 3, 2}), "structure: manifest.calibration: quantile 2 is below"},
		{"usual ranges of one feature", change("manifest.feature_stats.sum_30d", gone), "structure: manifest.feature_stats: feature 1 is missing"},
		{"a range without an end", change("manifest.feature_stats.sum_30d.p99", nil), "structure: manifest.feature_stats: feature 1 has not all"},
		{"a range that decreases", change("manifest.feature_stats.sum_30d.p50", 21000), "structure: manifest.feature_stats: feature 1: the quantiles decrease"},
		{"weights of another type", change("model", []int{1}), "structure: model: not an object"},
		{"no trees", change("model.trees", []int{}), "structure: model: the forest has no trees"},
		{"trees that are not there", change("model.trees", gone), "structure: model: trees is not a list"},
		{"null for trees", change("model.trees", nil), "structure: model: trees is not a list"},
		{"an object for trees", change("model.trees", object{}), "structure: model: trees is not a list"},
		{"a tree of another type", change("model.trees", []any{tree(nil), 7}), "structure: model: tree 1: not an object"},
		{"an empty tree", change("model.trees", []any{tree(nil), object{}}), "structure: model: tree 1: no nodes"},
		{"null for a tree", change("model.trees", []any{nil}), "structure: model: tree 0: no nodes"},
		{"lists of a wrong type", change("model.trees.0.left", []string{"a"}), "structure: model: tree 0: the field left has"},
		{"lists of different lengths", change("model.trees.0.left", []int{1, 0}), "structure: model: tree 0: arrays of different lengths"},
		{"a child out of the tree", change("model.trees.0.right", []int{3, 0, 0}), "structure: model: tree 0: node 0: child 3"},
		{"a child below zero", change("model.trees.0.left", []int{-1, 0, 0}), "structure: model: tree 0: node 0: child -1"},
		{"a cycle", change("model.trees.0", tree(object{"feature": []int{0, 0, -1}, "left": []int{1, 0, 0}, "right": []int{2, 2, 0}})), "structure: model: tree 0: node 1: child 0"},
		{"a node that is its own child", change("model.trees.0.left", []int{0, 0, 0}), "structure: model: tree 0: node 0: child 0"},
		{"a feature the pipeline does not have", change("model.trees.0.feature", []int{2, -1, -1}), "structure: model: tree 0: node 0: feature 2 of 2"},
		{"no sample", change("model.sample", 1), "structure: model: sample is 1"},
		{"another objective", edit(t, boosting, "model.objective", "unlucky"), "structure: model: the objective is not logloss"},
		{"boosting without trees", edit(t, boosting, "model.trees", []int{}), "structure: model: the model has no trees"},
		{"boosting with a cycle", edit(t, boosting, "model.trees.0.right", []int{0, 0, 0}), "structure: model: tree 0: node 0: child 0"},
		{"the weights of the other algorithm", edit(t, boosting, "manifest.algo", config.AlgoIForest), "structure: model: tree 0: arrays of different lengths"},

		{"a changed raw score", change("manifest.selfcheck.vectors.1.raw", 0.4131), "selfcheck: vector 1: raw "},
		{"a changed calibrated score", change("manifest.selfcheck.vectors.2.calibrated", 0), "selfcheck: vector 2: calibrated "},
		{"changed weights", edit(t, boosting, "model.base", -1.5), "selfcheck: vector 0: raw "},
		{"no vectors", change("manifest.selfcheck.vectors", []int{}), "selfcheck: there are no vectors"},
		{"an object for vectors", change("manifest.selfcheck.vectors", object{}), "selfcheck: vectors is not a list"},
		{"a short vector", change("manifest.selfcheck.vectors.0.x", []float64{1}), "selfcheck: vector 0: x has 1 values"},
		{"a vector without a score", change("manifest.selfcheck.vectors.0.raw", gone), "selfcheck: vector 0: raw or calibrated is missing"},
		{"null for a vector", change("manifest.selfcheck.vectors", []any{nil}), "selfcheck: vector 0: x has 0 values"},
		{"a tolerance below zero", change("manifest.selfcheck.tolerance", -1), "selfcheck: tolerance is below zero"},
	}
}

func TestCheck_badBundles(t *testing.T) {
	b := newBench(t, usual(t))
	if err := b.upload(bundleOf(t, b.pipeline(), "v1", config.AlgoIForest)); err != nil {
		t.Fatal(err)
	}
	b.decide(stream(20)...)
	before, set := dump(t, b.store, nil), b.models.Set()
	for _, tt := range badBundles(t, b.pipeline()) {
		t.Run(tt.name, func(t *testing.T) {
			err := b.upload(tt.data)
			if err == nil || !strings.Contains(err.Error(), tt.want) || !strings.HasPrefix(err.Error(), tt.want[:7]) {
				t.Fatalf("the error is %v, want %q", err, tt.want)
			}
			if strings.Contains(err.Error(), "unlucky") || strings.Contains(err.Error(), "21000") {
				t.Errorf("the error cites the bundle: %v", err)
			}
			checkDump(t, dump(t, b.store, nil), before)
			if b.models.Set() != set {
				t.Error("the set is another one")
			}
		})
	}
	// The next batch is scored by the same champion.
	b.checkMembers("v1:champion")
	b.decide(stream(1)...)
	registry, err := ReadRegistry(t.Context(), b.store, "user-orders")
	if err != nil {
		t.Fatal(err)
	}
	if scored := registry.find("v1").Scored; scored != 21 {
		t.Errorf("the champion has scored %d vectors, want 21", scored)
	}
}

func TestCheck_size(t *testing.T) {
	p := usual(t)
	b := newBench(t, p)
	data := bundleOf(t, &p, "v1", config.AlgoIForest)
	b.models.options.MaxBundle = len(data) - 1
	want := fmt.Sprintf("format: the bundle has %d bytes, the limit is %d", len(data), len(data)-1)
	if err := b.upload(data); err == nil || err.Error() != want {
		t.Errorf("the error is %v, want %q", err, want)
	}
	b.models.options.MaxBundle = len(data)
	if err := b.upload(data); err != nil {
		t.Errorf("a bundle of the biggest size is refused: %v", err)
	}
}

func TestCheck_tooManyVectors(t *testing.T) {
	p := usual(t)
	b := newBench(t, p)
	data := bundleOf(t, &p, "v1", config.AlgoGBDT)
	var file object
	if err := json.Unmarshal(data, &file); err != nil {
		t.Fatal(err)
	}
	vector := file["manifest"].(object)["selfcheck"].(object)["vectors"].([]any)[0]
	for count, want := range map[int]string{maxSelfcheck: "", maxSelfcheck + 1: "selfcheck: vector 1000: a bundle has 1000 vectors at most"} {
		vectors := make([]any, count)
		for i := range vectors {
			vectors[i] = vector
		}
		_, err := b.models.Check(t.Context(), edit(t, data, "manifest.selfcheck.vectors", vectors))
		if got := fmt.Sprint(err); want == "" && err != nil || want != "" && got != want {
			t.Errorf("%d vectors give the error %v, want %q", count, err, want)
		}
	}
}

// A file of rubbish must not take many times its size: an empty tree is three bytes of the
// file and more than a hundred in memory.
func TestCheck_memory(t *testing.T) {
	p := usual(t)
	b := newBench(t, p)
	const size = 4 << 20
	empty := []byte("[{}" + strings.Repeat(",{}", size/3) + "]")
	good := bundleOf(t, &p, "v1", config.AlgoGBDT)
	for path, marker := range map[string]string{"model.trees": `"trees":"HERE"`, "manifest.selfcheck.vectors": `"vectors":"HERE"`} {
		field := marker[:strings.Index(marker, ":")+1]
		data := bytes.Replace(edit(t, good, path, "HERE"), []byte(marker), append([]byte(field), empty...), 1)
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		_, err := b.models.Check(t.Context(), data)
		runtime.ReadMemStats(&after)
		if err == nil || !strings.Contains(err.Error(), " 0: ") {
			t.Fatalf("%s: the error is %v, want one about the first item", path, err)
		}
		if taken := after.TotalAlloc - before.TotalAlloc; taken > 10*size {
			t.Errorf("%s: a bundle of %d bytes took %d bytes of memory", path, len(data), taken)
		}
	}
}

// The check is long only as long as somebody waits for it.
func TestCheck_canceled(t *testing.T) {
	p := usual(t)
	b := newBench(t, p)
	data := bundleOf(t, &p, "v1", config.AlgoGBDT)
	// The storage answers, and then the context is over.
	ctx := &countdown{Context: t.Context(), left: 2}
	if _, err := b.models.Check(ctx, data); !errors.Is(err, errCountdown) || !strings.HasPrefix(err.Error(), "selfcheck: vector 1: ") {
		t.Errorf("the error is %v, want the one of the context at vector 1", err)
	}
}

// A bundle that was spoiled in the storage leaves the pipeline with its rules, and one that
// is made whole again is back after a new start.
func TestOpen_spoiledBundle(t *testing.T) {
	p := usual(t)
	for _, tt := range []struct{ name, want string }{
		{"cut off", "format: not JSON"},
		{"another raw score", "selfcheck: vector 0: raw"},
		{"a cycle in a tree", "structure: model: tree 0"},
		{"of another version", "not the one the registry tells about"},
		{"missing", "no bundle"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			b := newBench(t, p)
			good := bundleOf(t, &p, "v1", config.AlgoIForest)
			if err := b.upload(good); err != nil {
				t.Fatal(err)
			}
			key := bundleKey("user-orders", "v1")
			switch tt.name {
			case "cut off":
				b.put(key, string(good[:100]))
			case "another raw score":
				b.put(key, string(edit(t, good, "manifest.selfcheck.vectors.0.raw", 0.1)))
			case "a cycle in a tree":
				b.put(key, string(edit(t, good, "model.trees.0.left", []int{0, 0, 0})))
			case "of another version":
				b.put(key, string(edit(t, good, "manifest.version", "v2")))
			case "missing":
				b.apply(func(writes *store.Batch) error { writes.Delete(key); return nil })
			}
			b.open(p)
			b.checkRoles("v1:champion")
			b.checkMembers("v1:champion:error")
			member := &b.models.Set().Members[0]
			if !strings.Contains(member.LoadError, tt.want) {
				t.Errorf("the reason is %q, want it to hold %q", member.LoadError, tt.want)
			}
			if scored := member.Score(t.Context(), []float64{1, 2}); scored != (Scored{Failure: failureError}) || member.Typical() != nil {
				t.Errorf("the version said %+v, want an error", scored)
			}
			if text := b.log.text(); !strings.Contains(text, "a model is not loaded") || !strings.Contains(text, `"version":"v1"`) {
				t.Errorf("the log is %s", text)
			}
			if err := b.promote("v1"); err == nil {
				t.Error("the champion was promoted")
			}
			b.decide(stream(3)...)

			b.put(key, string(good))
			b.open(p)
			b.checkMembers("v1:champion")
		})
	}
}

// FuzzCheck: no input makes the check panic, hang or write.
func FuzzCheck(f *testing.F) {
	p := usual(f)
	b := newBench(f, p)
	if err := b.upload(bundleOf(f, &p, "v1", config.AlgoIForest)); err != nil {
		f.Fatal(err)
	}
	for _, algo := range []string{config.AlgoIForest, config.AlgoGBDT} {
		f.Add(bundleOf(f, &p, "v2", algo))
	}
	for _, bad := range badBundles(f, &p) {
		if len(bad.data) < 10_000 {
			f.Add(bad.data)
		}
	}
	b.models.options.MaxBundle = 1 << 20
	before := len(dump(f, b.store, nil))
	f.Fuzz(func(t *testing.T, data []byte) {
		if bytes.Contains(data, []byte(config.AlgoRemote)) {
			// A call of a service that the input names is not a matter of a test.
			t.Skip()
		}
		candidate, err := b.models.Check(t.Context(), data)
		if err != nil {
			step, _, _ := strings.Cut(err.Error(), ":")
			if step != "format" && step != "schema" && step != "structure" && step != "selfcheck" {
				t.Errorf("the error names no step: %v", err)
			}
			return
		}
		// What has passed scores any vector without a panic.
		member := Member{scorer: candidate.scorer}
		for _, x := range [][]float64{{0, 0}, {-1e308, 1e308}, {5, 5}} {
			if scored := member.Score(t.Context(), x); scored.Failure != "" || scored.Calibrated < 0 || scored.Calibrated > 1 {
				t.Errorf("the vector %v gives %+v", x, scored)
			}
		}
		if len(dump(t, b.store, nil)) != before {
			t.Error("the check has written")
		}
	})
}
