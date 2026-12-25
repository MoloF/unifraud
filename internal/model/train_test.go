package model

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/ml/metrics"
)

// marked is a vector of an entity that behaves as no usual one does.
func marked(i int) []float64 { return []float64{100 + float64(i%7), 900 + float64(i%11)} }

// manifestOf reads the manifest of a version from the storage.
func (b *bench) manifestOf(version string) *manifest {
	b.t.Helper()
	data, found, err := b.store.Get(b.t.Context(), bundleKey(b.pipeline().Name, version))
	if err != nil || !found {
		b.t.Fatalf("the bundle of %s: found %v, error %v", version, found, err)
	}
	parsed, err := parseBundle(data, 0)
	if err != nil {
		b.t.Fatal(err)
	}
	return &parsed.manifest
}

func (b *bench) checkTrained(last *LastTrain, status, reason string) {
	b.t.Helper()
	if last.Status != status || !strings.Contains(last.Reason, reason) || (last.Version != "") != (status == StatusDone) || last.At.IsZero() {
		b.t.Fatalf("the pass ended with %+v, want %s with %q", last, status, reason)
	}
	// The storage says the same.
	registry, err := ReadRegistry(b.t.Context(), b.store, b.pipeline().Name)
	if err != nil {
		b.t.Fatal(err)
	}
	if *registry.LastTrain != *last {
		b.t.Errorf("the storage has %+v as the last pass, want %+v", registry.LastTrain, last)
	}
}

// spread puts the times of snapshots evenly among the decisions of a stream.
func spread(snapshots, decisions int) func(i int) time.Time {
	step := time.Duration(decisions) * time.Second / time.Duration(snapshots)
	return func(i int) time.Time { return start.Add(time.Duration(i) * step) }
}

func TestPass_choosesTheAlgorithm(t *testing.T) {
	for _, tt := range []struct {
		name, algo     string
		positives      int
		status, reason string
		// trained is the algorithm of the version, for a pass that is done.
		trained string
	}{
		{"auto without labels", config.AlgoAuto, 0, StatusDone, "", config.AlgoIForest},
		{"auto below the number", config.AlgoAuto, 29, StatusDone, "", config.AlgoIForest},
		{"auto at the number", config.AlgoAuto, 30, StatusDone, "", config.AlgoGBDT},
		{"iforest whatever the number is", config.AlgoIForest, 60, StatusDone, "", config.AlgoIForest},
		{"gbdt below the number", config.AlgoGBDT, 29, StatusSkipped, "not enough positive samples: 29 of 30", ""},
		{"gbdt at the number", config.AlgoGBDT, 30, StatusDone, "", config.AlgoGBDT},
		{"remote", config.AlgoRemote, 30, StatusSkipped, "model.algo is remote", ""},
		{"none", config.AlgoNone, 30, StatusSkipped, "model.algo is none", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p := usual(t)
			p.Model.Algo = tt.algo
			b := newBench(t, p)
			b.decide(stream(1200)...)
			b.labeled(tt.positives, 1, spread(60, 1200), marked)
			last := b.train()
			b.checkTrained(last, tt.status, tt.reason)
			if tt.status != StatusDone {
				b.checkRoles()
				return
			}
			// The first version works at once, the second waits for a word.
			b.checkRoles(last.Version + ":champion")
			if algo := b.models.Set().Members[0].Algo; algo != tt.trained {
				t.Errorf("the pass has trained %s, want %s", algo, tt.trained)
			}
			second := b.train()
			b.checkTrained(second, StatusDone, "")
			b.checkRoles(last.Version+":champion", second.Version+":challenger")
			b.checkMembers(last.Version+":champion", second.Version+":challenger")
			if !strings.HasPrefix(second.Version, serverTime.Format("20060102T")) || !versionPattern.MatchString(second.Version) {
				t.Errorf("the version is %s", second.Version)
			}
		})
	}
}

func TestPass_skipped(t *testing.T) {
	same := func(count int) []Decided {
		decisions := stream(count)
		for i := range decisions {
			decisions[i].Vector = []float64{0, 7}
		}
		return decisions
	}
	oneMoment := func(count int) []Decided {
		decisions := stream(count)
		for i := range decisions {
			decisions[i].Time = start
		}
		return decisions
	}
	for _, tt := range []struct {
		name   string
		fill   func(b *bench)
		change func(p *Pipeline)
		reason string
	}{
		{"few samples", func(b *bench) { b.decide(stream(412)...) }, nil, "not enough samples: 412 of 1000"},
		{"no samples at all", func(*bench) {}, func(p *Pipeline) { p.Model.Train.MinSamples = 0 }, "the 0 samples do not part by time"},
		{"no features", func(*bench) {}, func(p *Pipeline) { p.Features = nil }, "the pipeline has no features"},
		{"every row is the same", func(b *bench) { b.decide(same(2000)...) }, nil, "all the rows of the training have the same score"},
		{"every row is of one moment", func(b *bench) { b.decide(oneMoment(2000)...) }, nil, "the 2000 samples do not part by time"},
		{"a holdout of everything", func(b *bench) { b.decide(stream(1000)...) }, func(p *Pipeline) { p.Model.Train.Holdout = 0.9999 }, "the 1000 samples do not part by time"},
		{"no usual stream", func(b *bench) {
			b.labeled(1000, 0, spread(1000, 1000), marked)
		}, nil, "no rows of the reservoir are left"},
		{"gbdt with the positive ones in the holdout", func(b *bench) {
			b.decide(stream(1000)...)
			b.labeled(40, 1, func(int) time.Time { return start.Add(990 * time.Second) }, marked)
		}, func(p *Pipeline) { p.Model.Algo = config.AlgoGBDT }, "no positive samples are left"},
		{"nothing but positive ones", func(b *bench) { b.labeled(1000, 1, spread(1000, 1000), marked) }, nil, "all the samples left for the training are positive"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p := usual(t)
			if tt.change != nil {
				tt.change(&p)
			}
			b := newBench(t, p)
			tt.fill(b)
			b.checkTrained(b.train(), StatusSkipped, tt.reason)
			b.checkRoles()
			b.checkMembers()
			if len(dump(t, b.store, []byte("mb/"))) != 0 {
				t.Error("a bundle is in the storage")
			}
		})
	}
}

// A pass that has nothing to give leaves the versions that are there.
func TestPass_skippedKeepsTheChampion(t *testing.T) {
	b := newBench(t, usual(t))
	b.decide(stream(1200)...)
	first := b.train()
	b.checkTrained(first, StatusDone, "")
	p := *b.pipeline()
	p.Model.Train.MinSamples = 5000
	b.follow(p)
	b.checkTrained(b.train(), StatusSkipped, "not enough samples: 1200 of 5000")
	b.checkMembers(first.Version + ":champion")
}

// With the only positive samples in the holdout, auto falls back on the usual stream and
// still has the labels for the metrics.
func TestPass_autoFallsBack(t *testing.T) {
	b := newBench(t, usual(t))
	b.decide(stream(1000)...)
	b.labeled(40, 1, func(i int) time.Time { return start.Add(990*time.Second + time.Duration(i)*time.Millisecond) }, marked)
	last := b.train()
	b.checkTrained(last, StatusDone, "")
	m := b.manifestOf(last.Version)
	if m.Algo != config.AlgoIForest || m.Metrics.HoldoutPositives != 40 || m.Metrics.PRAUC == nil {
		t.Errorf("%s was trained with the metrics %+v, want iforest with 40 positive rows held out", m.Algo, m.Metrics)
	}
}

// The share of the training that reaches 0.99 is one per cent, whatever the scale of the
// model is.
func TestPass_calibration(t *testing.T) {
	b := newBench(t, usual(t))
	b.decide(stream(6000)...)
	last := b.train()
	b.checkTrained(last, StatusDone, "")
	m := b.manifestOf(last.Version)
	if m.Algo != config.AlgoIForest || m.Calibration.Kind != calibrationECDF || len(m.Calibration.Quantiles) != 1001 {
		t.Fatalf("%s has the calibration %s of %d points, want iforest with ecdf of 1001", m.Algo, m.Calibration.Kind, len(m.Calibration.Quantiles))
	}
	rows, err := gather(t.Context(), b.store, b.pipeline())
	if err != nil {
		t.Fatal(err)
	}
	training, _ := splitByTime(rows, 0.2)
	member := &b.models.Set().Members[0]
	passed, lowest, highest := 0, math.Inf(1), math.Inf(-1)
	for _, row := range only(training, background) {
		scored := member.Score(t.Context(), row.vector)
		if scored.Calibrated >= 0.99 {
			passed++
		}
		lowest, highest = min(lowest, scored.Raw), max(highest, scored.Raw)
	}
	if share := float64(passed) / float64(len(training)); len(training) != 4800 || share < 0.005 || share > 0.015 {
		t.Errorf("%v of %d rows of the training reach 0.99, want about 0.01 of 4800", share, len(training))
	}
	if q := m.Calibration.Quantiles; q[0] != lowest || q[1000] != highest {
		t.Errorf("the calibration goes from %v to %v, want the lowest score %v and the highest %v", q[0], q[1000], lowest, highest)
	}
}

// shuffled is a stream whose rows lie in the storage in another order than their times.
func shuffled(count int) []Decided {
	decisions := stream(count)
	newRandom(4).Shuffle(count, func(i, k int) { decisions[i], decisions[k] = decisions[k], decisions[i] })
	return decisions
}

func TestSplitByTime(t *testing.T) {
	b := newBench(t, usual(t))
	b.decide(shuffled(1000)...)
	rows, err := gather(t.Context(), b.store, b.pipeline())
	if err != nil {
		t.Fatal(err)
	}
	for _, share := range []float64{0.2, 0.01, 0.5, 0.999} {
		older, heldOut := splitByTime(rows, share)
		if want := int(math.Round(1000 * share)); len(heldOut) != want || len(older) != 1000-want {
			t.Errorf("%v holds out %d rows of 1000, want %d", share, len(heldOut), want)
		}
		newest := int64(math.MinInt64)
		for _, row := range older {
			newest = max(newest, row.at)
		}
		for _, row := range heldOut {
			if row.at <= newest {
				t.Fatalf("%v holds out a row of %d, and the training has one of %d", share, row.at, newest)
			}
		}
	}

	for _, tt := range []struct {
		name  string
		times []int64
		share float64
		older int
	}{
		{"to the nearest number", []int64{1, 2, 3, 4, 5, 6, 7}, 0.2, 6},
		{"half goes up", []int64{1, 2, 3, 4, 5}, 0.5, 2},
		{"a moment is not parted", []int64{1, 2, 3, 3, 3, 4}, 0.5, 5},
		{"the last moment is not parted", []int64{1, 2, 2, 2}, 0.5, 4},
		{"too few to hold out", []int64{1, 2}, 0.2, 2},
		{"everything", []int64{1, 2}, 0.9, 0},
		{"nothing", nil, 0.2, 0},
	} {
		rows := make([]example, len(tt.times))
		for i := range rows {
			rows[i].at = tt.times[i]
		}
		if older, heldOut := splitByTime(rows, tt.share); len(older) != tt.older || len(older)+len(heldOut) != len(rows) {
			t.Errorf("%s: %d rows are older and %d held out, want %d older", tt.name, len(older), len(heldOut), tt.older)
		}
	}
}

// The metrics of the manifest are the ones of the newest fifth of the rows, by the scores
// a decision would have. The counts of the positive rows would be other ones after a
// random split.
func TestPass_metrics(t *testing.T) {
	for _, algo := range []string{config.AlgoIForest, config.AlgoGBDT} {
		t.Run(algo, func(t *testing.T) {
			p := usual(t)
			p.Model.Algo = algo
			b := newBench(t, p)
			b.decide(shuffled(1960)...)
			// 300 rows before the border and 40 after it; some of them look like the usual ones.
			b.labeled(300, 1, spread(300, 1000), func(i int) []float64 {
				if i%5 == 0 {
					return []float64{3, 20}
				}
				return marked(i)
			})
			b.labeled(200, 0, spread(200, 1000), func(i int) []float64 { return []float64{float64(i % 9), 30} })
			for i := range 40 {
				key := fmt.Sprintf("late-%d", i)
				b.snapshot(key, start.Add(1950*time.Second+time.Duration(i)*time.Millisecond), 0, marked(i*(i%4)), hashA)
				b.truth(key, 1)
			}
			last := b.train()
			b.checkTrained(last, StatusDone, "")
			m := b.manifestOf(last.Version)
			// 2500 rows, a fifth of them held out: 40 positive ones and 460 decisions.
			if m.Algo != algo || m.Metrics.HoldoutRows != 500 || m.Metrics.HoldoutPositives != 40 {
				t.Fatalf("%s has the metrics %+v, want 500 rows held out with 40 positive ones", m.Algo, m.Metrics)
			}
			if m.Training.Rows != 2500 || m.Training.Positives != 340 {
				t.Errorf("the manifest tells about %+v, want 2500 rows and 340 positive ones", m.Training)
			}
			if w := m.Training.Window; w.From != "2026-03-14T09:26:53.120Z" || w.To != "2026-03-14T09:59:32.120Z" {
				t.Errorf("the window is %+v", w)
			}

			rows, err := gather(t.Context(), b.store, b.pipeline())
			if err != nil {
				t.Fatal(err)
			}
			_, holdout := splitByTime(rows, 0.2)
			var scores []float64
			flagged := 0
			for _, row := range holdout {
				scored := b.models.Set().Members[0].Score(t.Context(), row.vector)
				scores = append(scores, scored.Calibrated)
				if scored.Calibrated >= 0.99 {
					flagged++
				}
			}
			are := positivesOf(holdout)
			precision, recall := metrics.AtThreshold(scores, are, 0.99)
			for _, tt := range []struct {
				name string
				got  *float64
				want float64
			}{
				{"pr_auc", m.Metrics.PRAUC, metrics.PRAUC(scores, are)},
				{"roc_auc", m.Metrics.ROCAUC, metrics.ROCAUC(scores, are)},
				{"precision_at_k", m.Metrics.PrecisionAtK, metrics.PrecisionAtK(scores, are, 100)},
				{"flag_rate", m.Metrics.FlagRate, float64(flagged) / 500},
				{"flag_at", m.Metrics.FlagAt, 0.99},
				{"precision", m.Metrics.Precision, precision},
				{"recall", m.Metrics.Recall, recall},
			} {
				if math.IsNaN(tt.want) {
					if tt.got != nil {
						t.Errorf("%s is %v, want none", tt.name, *tt.got)
					}
				} else if tt.got == nil || *tt.got != tt.want {
					t.Errorf("%s is %v, want %v", tt.name, tt.got, tt.want)
				}
			}
			if m.Metrics.K != 100 || len(m.Metrics.ScoreQuantiles) != 3 || (algo == config.AlgoGBDT) != (len(m.Metrics.Importance) == 2) {
				t.Errorf("the metrics are %+v", m.Metrics)
			}
			if auc := *m.Metrics.ROCAUC; auc < 0.7 {
				t.Errorf("ROC-AUC is %v: the model tells nothing", auc)
			}
		})
	}
}

// The model comes out the same whatever the rows held out are: neither the training nor
// its early stop has seen them.
func TestPass_holdoutIsNotSeen(t *testing.T) {
	for _, algo := range []string{config.AlgoIForest, config.AlgoGBDT} {
		p := usual(t)
		p.Model.Algo = algo
		made := func(value int, vector func(i int) []float64) ([]byte, *modelMetrics) {
			b := newBench(t, p)
			b.decide(stream(1200)...)
			b.labeled(60, 1, spread(60, 900), marked)
			for i := range 40 {
				key := fmt.Sprintf("late-%d", i)
				b.snapshot(key, start.Add(1190*time.Second), value, vector(i), hashA)
				b.truth(key, value)
			}
			pass, err := runPass(t.Context(), &b.models.options, &Job{Pipeline: p, FlagAt: 0.99})
			if err != nil || pass.Status != StatusDone {
				t.Fatalf("the pass ended with %s %s and the error %v", pass.Status, pass.Reason, err)
			}
			parsed, err := parseBundle(pass.Bundle, 0)
			if err != nil {
				t.Fatal(err)
			}
			return parsed.weights, parsed.manifest.Metrics
		}
		first, good := made(1, marked)
		second, bad := made(1, func(i int) []float64 { return []float64{float64(i % 9), 30} })
		third, _ := made(0, marked)
		if !bytes.Equal(first, second) || !bytes.Equal(first, third) {
			t.Errorf("%s: other rows held out gave another model", algo)
		}
		if *good.ROCAUC <= *bad.ROCAUC {
			t.Errorf("%s: ROC-AUC is %v and %v, want the rows held out in the metrics", algo, *good.ROCAUC, *bad.ROCAUC)
		}
	}
}

// A score that is equal to the threshold reaches it.
func TestPass_metricsAtTheThreshold(t *testing.T) {
	p := usual(t)
	pass := &training{job: &Job{Pipeline: p, FlagAt: 0.5}, settings: &p.Model.Train}
	made := &trained{raw: func(x []float64) float64 { return x[0] }, calibration: calibration{Kind: calibrationIdentity}}
	m, err := pass.measure(t.Context(), made, []example{
		{vector: []float64{0.25}, class: positive}, {vector: []float64{0.5}, class: positive}, {vector: []float64{0.5}}, {vector: []float64{0.75}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if *m.FlagRate != 0.75 || *m.Precision != 1.0/3 || *m.Recall != 0.5 || m.K != 4 {
		t.Errorf("the flag rate is %v, the precision %v, the recall %v and k %d, want 0.75, a third, 0.5 and 4", *m.FlagRate, *m.Precision, *m.Recall, m.K)
	}
}

// Without positive rows in the holdout there is nothing to compare the scores with.
func TestPass_metricsWithoutLabels(t *testing.T) {
	b := newBench(t, usual(t))
	b.decide(stream(1200)...)
	b.labeled(40, 1, func(i int) time.Time { return start.Add(time.Duration(i) * 10 * time.Second) }, marked)
	last := b.train()
	b.checkTrained(last, StatusDone, "")
	text, err := json.Marshal(b.manifestOf(last.Version).Metrics)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	if err := json.Unmarshal(text, &fields); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"pr_auc", "roc_auc", "k", "precision_at_k", "precision", "recall"} {
		if _, ok := fields[name]; ok {
			t.Errorf("the metrics have %s without positive rows held out: %s", name, text)
		}
	}
	for _, name := range []string{"holdout_rows", "holdout_positives", "flag_rate", "score_quantiles"} {
		if _, ok := fields[name]; !ok {
			t.Errorf("the metrics have no %s: %s", name, text)
		}
	}
}

// The label in force counts: not the one a snapshot was made with, and also for the rows
// of the reservoir.
func TestPass_labelInForce(t *testing.T) {
	b := newBench(t, usual(t))
	b.decide(stream(2000)...)
	b.labeled(50, 1, spread(50, 2000), marked)
	for i := range 20 {
		b.truth(fmt.Sprintf("marked-1-%05d", i), 0)
	}
	// Two of the hundred entities of the stream, twenty decisions each. Neither has a
	// snapshot.
	b.truth("u-0007", 1)
	b.truth("u-0008", 1)
	b.truth("u-0009", 0)
	last := b.train()
	b.checkTrained(last, StatusDone, "")
	m := b.manifestOf(last.Version)
	if m.Training.Rows != 2000-40+50 || m.Training.Positives != 30 {
		t.Errorf("the training had %d rows and %d positive ones, want 2010 and 30", m.Training.Rows, m.Training.Positives)
	}
	rows, err := gather(t.Context(), b.store, b.pipeline())
	if err != nil {
		t.Fatal(err)
	}
	if usual, negatives := countOf(rows, background), countOf(rows, negative); usual != 1960 || negatives != 20 {
		t.Errorf("%d rows are the usual stream and %d negative, want 1960 and 20", usual, negatives)
	}
}

// The same sample, parameters and moment give the same file, and another seed another one.
func TestPass_repeats(t *testing.T) {
	for _, algo := range []string{config.AlgoIForest, config.AlgoGBDT} {
		p := usual(t)
		p.Model.Algo = algo
		b := newBench(t, p)
		b.decide(stream(1200)...)
		b.labeled(60, 1, spread(60, 1200), marked)
		bundle := func(seed int) []byte {
			options := b.options()
			options.Now = func() time.Time { return serverTime }
			job := &Job{Pipeline: p, FlagAt: 0.99}
			job.Pipeline.Model.Train.Seed = seed
			pass, err := runPass(t.Context(), &options, job)
			if err != nil || pass.Status != StatusDone {
				t.Fatalf("the pass ended with %s %s and the error %v", pass.Status, pass.Reason, err)
			}
			return pass.Bundle
		}
		first := bundle(1)
		if !bytes.Equal(first, bundle(1)) {
			t.Errorf("%s: two passes gave different bundles", algo)
		}
		if bytes.Equal(first, bundle(2)) {
			t.Errorf("%s: another seed gave the same bundle", algo)
		}
	}
}

func TestPass_bundle(t *testing.T) {
	p := usual(t)
	b := newBench(t, p)
	b.decide(stream(1500)...)
	last := b.train()
	m := b.manifestOf(last.Version)
	if m.Name != p.Name || m.Version != last.Version || len(m.FeatureStats) != 2 {
		t.Errorf("the manifest is %+v", m)
	}
	if want := `{"trees":100,"sample":256,"seed":1}`; string(m.Training.Params) != want {
		t.Errorf("the parameters are %s, want %s", m.Training.Params, want)
	}
	var vectors []checkVector
	if err := json.Unmarshal(m.Selfcheck.Vectors, &vectors); err != nil {
		t.Fatal(err)
	}
	if len(vectors) != 8 || *vectors[0].Calibrated != 0 || *vectors[7].Calibrated != 1 {
		t.Errorf("the selfcheck has %d vectors, want 8 from the lowest score to the highest", len(vectors))
	}
	for i := range vectors[1:] {
		// The scores lie at equal steps of the quantiles.
		if step := *vectors[i+1].Calibrated - *vectors[i].Calibrated; math.Abs(step-1.0/7) > 0.02 {
			t.Errorf("the vectors %d and %d are %v apart, want 1/7", i, i+1, step)
		}
	}
	rows, err := gather(t.Context(), b.store, &p)
	if err != nil {
		t.Fatal(err)
	}
	training, _ := splitByTime(rows, 0.2)
	below := 0
	for _, row := range training {
		if row.vector[1] < *m.FeatureStats["sum_30d"].P75 {
			below++
		}
	}
	if share := float64(below) / float64(len(training)); math.Abs(share-0.75) > 0.01 {
		t.Errorf("%v of the training is below p75", share)
	}
}

// Without a reservoir there is no usual stream to describe, and boosting learns from the
// snapshots alone.
func TestPass_snapshotsAlone(t *testing.T) {
	p := usual(t)
	p.Model.Train.Reservoir = 0
	b := newBench(t, p)
	b.labeled(300, 1, spread(300, 1000), marked)
	b.labeled(900, 0, spread(900, 1000), func(i int) []float64 { return []float64{float64(i % 9), 30} })
	last := b.train()
	b.checkTrained(last, StatusDone, "")
	if m := b.manifestOf(last.Version); m.Algo != config.AlgoGBDT || m.FeatureStats != nil {
		t.Errorf("%s has the usual ranges %v, want gbdt without them", m.Algo, m.FeatureStats)
	}
	if typical := b.models.Set().Members[0].Typical(); typical != nil {
		t.Errorf("the usual ranges are %v, want none", typical)
	}
}

// The engine does not trust its own training either: a bundle over the limit fails the
// pass at the same check a file goes through.
func TestPass_tooBigBundle(t *testing.T) {
	b := newBench(t, usual(t))
	b.decide(stream(1200)...)
	first := b.train()
	b.checkTrained(first, StatusDone, "")
	data, _, err := b.store.Get(t.Context(), bundleKey("user-orders", first.Version))
	if err != nil {
		t.Fatal(err)
	}
	second := b.train()
	b.checkTrained(second, StatusDone, "")
	bundles, roles := dump(t, b.store, []byte("mb/")), b.roles()

	b.models.options.MaxBundle = len(data) / 2
	last := b.train()
	b.checkTrained(last, StatusFailed, fmt.Sprintf("bytes, the limit is %d", len(data)/2))
	if !strings.HasPrefix(last.Reason, "format: the bundle has ") {
		t.Errorf("the reason is %q, want the one of the common check", last.Reason)
	}
	checkDump(t, dump(t, b.store, []byte("mb/")), bundles)
	b.checkRoles(roles...)
	b.checkMembers(first.Version+":champion", second.Version+":challenger")
}

// No number of the config, however big, may take the process down.
func TestPass_hugeNumbers(t *testing.T) {
	const huge = 1 << 60
	for _, tt := range []struct {
		name   string
		algo   string
		change func(m *config.Model)
		status string
		reason string
	}{
		{"iforest.trees", config.AlgoIForest, func(m *config.Model) { m.IForest.Trees = huge }, StatusFailed, "a bundle may have 1048576 bytes"},
		{"iforest.sample", config.AlgoIForest, func(m *config.Model) { m.IForest.Sample = huge }, StatusFailed, "the limit is 1048576"},
		{"calibration_points", config.AlgoIForest, func(m *config.Model) { m.Train.CalibrationPoints = huge }, StatusFailed, "a bundle of 1048576 bytes"},
		{"calibration_points that would just fit", config.AlgoIForest, func(m *config.Model) { m.Train.CalibrationPoints = 1 << 19 }, StatusFailed, "the limit is 1048576"},
		{"selfcheck_vectors", config.AlgoIForest, func(m *config.Model) { m.Train.SelfcheckVectors = huge }, StatusDone, ""},
		{"top_k", config.AlgoIForest, func(m *config.Model) { m.Train.TopK = huge }, StatusDone, ""},
		{"min_samples", config.AlgoIForest, func(m *config.Model) { m.Train.MinSamples = huge }, StatusSkipped, "not enough samples"},
		{"gbdt.trees", config.AlgoGBDT, func(m *config.Model) { m.GBDT.Trees, m.GBDT.EarlyStop = huge, huge }, StatusFailed, "a bundle may have 1048576 bytes"},
		{"gbdt.depth", config.AlgoGBDT, func(m *config.Model) { m.GBDT.Depth = huge }, StatusDone, ""},
		{"gbdt.bins", config.AlgoGBDT, func(m *config.Model) { m.GBDT.Bins = huge }, StatusDone, ""},
		{"gbdt.min_leaf", config.AlgoGBDT, func(m *config.Model) { m.GBDT.MinLeaf = huge }, StatusDone, ""},
		{"gbdt.learning_rate", config.AlgoGBDT, func(m *config.Model) { m.GBDT.LearningRate = math.MaxFloat64 }, "", ""},
		{"gbdt.lambda", config.AlgoGBDT, func(m *config.Model) { m.GBDT.Lambda = math.MaxFloat64 }, StatusDone, ""},
		{"gbdt.max_pos_weight", config.AlgoGBDT, func(m *config.Model) { m.GBDT.MaxPosWeight = math.MaxFloat64 }, StatusDone, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p := usual(t)
			p.Model.Algo = tt.algo
			tt.change(&p.Model)
			b := newBench(t, p)
			b.models.options.MaxBundle = 1 << 20
			b.decide(stream(1500)...)
			b.labeled(60, 1, spread(60, 1500), marked)
			last := b.train()
			if tt.status == "" {
				// Any end is good that is one.
				t.Logf("the pass ended with %+v", last)
				return
			}
			b.checkTrained(last, tt.status, tt.reason)
		})
	}
}

// A pass that is interrupted at any moment has no end to tell about.
func TestPass_canceled(t *testing.T) {
	for _, algo := range []string{config.AlgoIForest, config.AlgoGBDT} {
		p := usual(t)
		p.Model.Algo = algo
		b := newBench(t, p)
		b.decide(stream(1200)...)
		b.labeled(60, 1, spread(60, 1200), marked)
		options, done := b.options(), 0
		for left := 1; done == 0; left = left*3/2 + 1 {
			ctx := &countdown{Context: t.Context(), left: left}
			pass, err := runPass(ctx, &options, &Job{Pipeline: p, FlagAt: 0.99})
			switch {
			case err == nil && pass.Status == StatusDone:
				done = left
			case !errors.Is(err, errCountdown) || pass.Status != "":
				t.Fatalf("%s: after %d looks at the context the pass is %+v with the error %v", algo, left, pass, err)
			}
		}
		if done < 1000 {
			t.Errorf("%s: a pass looks at the context %d times at most, want it between the rows too", algo, done)
		}
	}
}
