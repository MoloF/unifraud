package config

import (
	"reflect"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/event"
)

// row is one line of a "defaults" table of the spec: the key, the value the
// config holds after the defaults and the value of the table. The values of
// the tables are written out here by hand: a default changed in the code
// without its line here turns the test red.
type row struct {
	key  string
	got  any
	want any
}

func checkRows(t *testing.T, rows []row) {
	t.Helper()
	for _, r := range rows {
		if !reflect.DeepEqual(r.got, r.want) {
			t.Errorf("%s = %#v, want %#v", r.key, r.got, r.want)
		}
	}
}

func withDefaults(t *testing.T, text string) *Config {
	t.Helper()
	doc, err := parse([]byte(text))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	applyDefaults(doc)
	return &doc.config
}

// topLevelRows are the defaults of the sections that are not lists: they
// hold for an empty file and for any other.
func topLevelRows(c *Config) []row {
	return []row{
		// The HTTP server.
		{"server.listen", c.Server.Listen, ":8080"},
		{"server.admin_token", c.Server.AdminToken, ""},
		// The storage.
		{"storage.path", c.Storage.Path, "./data"},
		{"storage.in_memory", c.Storage.InMemory, false},
		{"storage.fsync", c.Storage.Fsync, true},
		{"storage.decision_ttl", c.Storage.DecisionTTL, 72 * time.Hour},
		{"storage.dlq_ttl", c.Storage.DLQTTL, 72 * time.Hour},
		{"storage.memtable_mb", c.Storage.MemtableMB, 64},
		{"storage.block_cache_mb", c.Storage.BlockCacheMB, 128},
		{"storage.gc_every", c.Storage.GCEvery, 10 * time.Minute},
		// The cache of entity states.
		{"storage.cache_entities", c.Storage.CacheEntities, 200000},
		// The processing loop.
		{"engine.workers", c.Engine.Workers, 0},
		{"engine.max_batch", c.Engine.MaxBatch, 2000},
		{"engine.linger", c.Engine.Linger, 5 * time.Millisecond},
		{"engine.watchdog", c.Engine.Watchdog, 10 * time.Second},
	}
}

func TestApplyDefaults_emptyConfig(t *testing.T) {
	c := withDefaults(t, "")
	checkRows(t, topLevelRows(c))
	// A section that is left out is an empty list.
	checkRows(t, []row{
		{"sources", len(c.Sources), 0},
		{"routes", len(c.Routes), 0},
		{"pipelines", len(c.Pipelines), 0},
		{"outputs", len(c.Outputs), 0},
	})
}

// The config below has one smallest item in every list: each item sets only
// what it cannot do without.
const smallestItems = `
sources:
  - name: main
    type: kafka
    brokers: [localhost:9092]
routes:
  - name: orders
    topics: [orders.created]
    event:
      type: orders.created
      entity: {type: user, id: =body.user_id}
    label:
      name: marked
      entity: {type: user, id: =body.user_id}
      value: 1
pipelines:
  - name: user-orders
    entity_type: user
    features:
      - {name: orders_1h, agg: count, window: 1h}
      - {name: orders_gap_cv, agg: interval_cv, window: 1h}
      - {name: orders_doubled, expr: f.orders_1h * 2}
    rules:
      - {name: many-orders, when: f.orders_1h >= 10}
outputs:
  - name: results
    type: stdout
`

func TestApplyDefaults_smallestItems(t *testing.T) {
	c := withDefaults(t, smallestItems)
	checkRows(t, topLevelRows(c))

	source := c.Sources[0]
	checkRows(t, []row{
		// Sources.
		{"sources[].group", source.Group, "unifraud"},
		// The topics of the routes of the source: the list stays empty, and
		// the source subscribes by its routes.
		{"sources[].topics", len(source.Topics), 0},
		{"sources[].start", source.Start, "earliest"},
		{"sources[].dlq_topic", source.DLQTopic, ""},
		{"sources[].sasl", source.SASL, (*SASL)(nil)},
		{"sources[].tls", source.TLS, (*TLS)(nil)},
	})

	route := c.Routes[0]
	checkRows(t, []row{
		// Routes: the engine puts these in when it builds an event or a
		// label, so the config keeps them as not set.
		{"routes[].source", route.Source, ""},
		{"routes[].when", route.When, ""},
		{"routes[].foreach", route.Foreach, ""},
		{"routes[].event.id", route.Event.ID, Value{}},
		{"routes[].event.time", route.Event.Time, Value{}},
		{"routes[].event.attrs", len(route.Event.Attrs), 0},
		{"routes[].event.links", len(route.Event.Links), 0},
		{"routes[].label.time", route.Label.Time, Value{}},
		{"routes[].label.reason", route.Label.Reason, Value{}},
	})

	pipeline := c.Pipelines[0]
	checkRows(t, []row{
		// The pipeline and the state of its key.
		{"pipelines[].key", pipeline.Key, "entity"},
		{"pipelines[].on", len(pipeline.On), 0},
		{"pipelines[].when", pipeline.When, ""},
		{"pipelines[].score_on", len(pipeline.ScoreOn), 0},
		{"pipelines[].history", pipeline.History, 30},
		{"pipelines[].dedup", pipeline.Dedup, 64},
		// What goes to the outputs.
		{"pipelines[].emit", pipeline.Emit, "flagged"},
		// The label of the pipeline.
		{"pipelines[].label", pipeline.Label, ""},
	})

	count, intervalCV, derived := pipeline.Features[0], pipeline.Features[1], pipeline.Features[2]
	checkRows(t, []row{
		// Aggregations.
		{"features[].on", len(count.On), 0},
		{"features[].when", count.When, ""},
		{"features[].default", count.Default, 0.0},
		{"features[].default of interval_cv", intervalCV.Default, 1.0},
		{"features[].default of a derived feature", derived.Default, 0.0},
		{"features[].transform", count.Transform, ""},
		// Windows: 0 buckets means the number follows from the window.
		{"features[].window", derived.Window, Window{}},
		{"features[].buckets", count.Buckets, 0},
	})

	rule := pipeline.Rules[0]
	checkRows(t, []row{
		// Rules.
		{"rules[].level", rule.Level, event.LevelFlag},
		{"rules[].score", rule.Score, (*float64)(nil)},
		{"rules[].action", rule.Action, ""},
		{"rules[].reason", rule.Reason, ""},
		{"rules[].disabled", rule.Disabled, false},
	})

	model := pipeline.Model
	checkRows(t, []row{
		// Training.
		{"model.algo", model.Algo, "auto"},
		{"model.train.every", model.Train.Every, time.Hour},
		{"model.train.min_samples", model.Train.MinSamples, 1000},
		{"model.train.min_positives", model.Train.MinPositives, 30},
		{"model.train.holdout", model.Train.Holdout, 0.2},
		{"model.train.top_k", model.Train.TopK, 100},
		{"model.train.seed", model.Train.Seed, 1},
		// The registry of models.
		{"model.auto_promote_first", model.AutoPromoteFirst, true},
		{"model.max_challengers", model.MaxChallengers, 2},
		{"model.max_archived", model.MaxArchived, 10},
		// Scoring.
		{"model.remote.timeout", model.Remote.Timeout, 100 * time.Millisecond},
		{"model.train.calibration_points", model.Train.CalibrationPoints, 1001},
		// Samples.
		{"model.train.reservoir", model.Train.Reservoir, 50000},
		{"model.train.max_labeled", model.Train.MaxLabeled, 50000},
		// The bundle of a model.
		{"model.train.selfcheck_vectors", model.Train.SelfcheckVectors, 8},
		// Algorithms.
		{"model.iforest.trees", model.IForest.Trees, 100},
		{"model.iforest.sample", model.IForest.Sample, 256},
		{"model.gbdt.trees", model.GBDT.Trees, 200},
		{"model.gbdt.depth", model.GBDT.Depth, 4},
		{"model.gbdt.learning_rate", model.GBDT.LearningRate, 0.1},
		{"model.gbdt.min_leaf", model.GBDT.MinLeaf, 20},
		{"model.gbdt.lambda", model.GBDT.Lambda, 1.0},
		{"model.gbdt.subsample", model.GBDT.Subsample, 0.8},
		{"model.gbdt.colsample", model.GBDT.Colsample, 0.8},
		{"model.gbdt.bins", model.GBDT.Bins, 64},
		{"model.gbdt.max_pos_weight", model.GBDT.MaxPosWeight, 50.0},
		{"model.gbdt.early_stop", model.GBDT.EarlyStop, 20},
	})

	policy := pipeline.Policy
	checkRows(t, []row{
		// The policy and the cases.
		{"policy.mode", policy.Mode, event.ModeAdvisory},
		{"policy.flag_at", policy.FlagAt, 0.99},
		{"policy.act_at", policy.ActAt, 0.999},
		{"policy.action", policy.Action, "review"},
		{"policy.case_cooldown", policy.CaseCooldown, 24 * time.Hour},
		{"policy.max_open_cases", policy.MaxOpenCases, 5000},
	})

	sweep := pipeline.Sweep
	checkRows(t, []row{
		// The sweep.
		{"sweep.every", sweep.Every, time.Duration(0)},
		{"sweep.idle_for", sweep.IdleFor, time.Duration(0)},
		{"sweep.batch", sweep.Batch, 5000},
	})

	suggestions := pipeline.Suggestions
	checkRows(t, []row{
		// Suggestions.
		{"suggestions.min_precision", suggestions.MinPrecision, 0.8},
		{"suggestions.min_support", suggestions.MinSupport, 20},
		{"suggestions.max_open", suggestions.MaxOpen, 5},
		{"suggestions.overload_window", suggestions.OverloadWindow, 24 * time.Hour},
		{"suggestions.overload_ratio", suggestions.OverloadRatio, 2.0},
		{"suggestions.overload_min_open", suggestions.OverloadMinOpen, 100},
	})

	output := c.Outputs[0]
	checkRows(t, []row{
		// Outputs.
		{"outputs[].timeout", output.Timeout, 5 * time.Second},
		{"outputs[].sasl", output.SASL, (*SASL)(nil)},
		{"outputs[].tls", output.TLS, (*TLS)(nil)},
		{"outputs[].secret", output.Secret, ""},
		// The relay of an output.
		{"outputs[].kinds", len(output.Kinds), 0},
		{"outputs[].pipelines", len(output.Pipelines), 0},
		{"outputs[].batch", output.Batch, 100},
		{"outputs[].retry.min", output.Retry.Min, time.Second},
		{"outputs[].retry.max", output.Retry.Max, 5 * time.Minute},
		{"outputs[].retry.jitter", output.Retry.Jitter, 0.2},
	})
}

// A tls block turns TLS on unless it says otherwise, for a source and for an
// output alike.
func TestApplyDefaults_tls(t *testing.T) {
	cases := []struct {
		block string
		want  TLS
	}{
		{"{}", TLS{Enabled: true}},
		{"{ca_file: ca.pem}", TLS{Enabled: true, CAFile: "ca.pem"}},
		{"{enabled: true}", TLS{Enabled: true}},
		{"{enabled: false}", TLS{}},
		{"{enabled: false, ca_file: ca.pem}", TLS{CAFile: "ca.pem"}},
	}
	for _, tc := range cases {
		t.Run(tc.block, func(t *testing.T) {
			c := withDefaults(t, "sources:\n  - {name: a, tls: "+tc.block+"}\noutputs:\n  - {name: a, tls: "+tc.block+"}\n")
			for at, got := range map[string]*TLS{"sources[0].tls": c.Sources[0].TLS, "outputs[0].tls": c.Outputs[0].TLS} {
				if got == nil || *got != tc.want {
					t.Errorf("%s = %+v, want %+v", at, got, tc.want)
				}
			}
		})
	}
}

// The threshold of silence of a sweep follows its period.
func TestApplyDefaults_sweepIdleFor(t *testing.T) {
	cases := []struct {
		name  string
		sweep string
		want  time.Duration
	}{
		{"follows every", "{every: 1h}", time.Hour},
		{"set by the file", "{every: 1h, idle_for: 7d}", 7 * 24 * time.Hour},
		{"set to zero by the file", "{every: 1h, idle_for: 0}", 0},
		{"sweep is off", "{}", 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := withDefaults(t, "pipelines:\n  - name: a\n    sweep: "+tc.sweep+"\n")
			if got := c.Pipelines[0].Sweep.IdleFor; got != tc.want {
				t.Errorf("sweep.idle_for = %s, want %s", got, tc.want)
			}
		})
	}
}

// A value of the file that equals the zero value of its type is a value: the
// default does not replace it.
func TestApplyDefaults_zeroInFile(t *testing.T) {
	text := `
storage: {fsync: false, gc_every: 0}
engine: {watchdog: 0}
pipelines:
  - name: a
    history: 0
    dedup: 0
    features:
      - {name: gap_cv, agg: interval_cv, window: 1h, default: 0}
    model: {auto_promote_first: false, train: {every: 0, reservoir: 0}}
    policy: {case_cooldown: 0}
`
	c := withDefaults(t, text)
	pipeline := c.Pipelines[0]
	checkRows(t, []row{
		{"storage.fsync", c.Storage.Fsync, false},
		{"storage.gc_every", c.Storage.GCEvery, time.Duration(0)},
		{"engine.watchdog", c.Engine.Watchdog, time.Duration(0)},
		{"pipelines[].history", pipeline.History, 0},
		{"pipelines[].dedup", pipeline.Dedup, 0},
		{"features[].default", pipeline.Features[0].Default, 0.0},
		{"model.auto_promote_first", pipeline.Model.AutoPromoteFirst, false},
		{"model.train.every", pipeline.Model.Train.Every, time.Duration(0)},
		{"model.train.reservoir", pipeline.Model.Train.Reservoir, 0},
		{"policy.case_cooldown", pipeline.Policy.CaseCooldown, time.Duration(0)},
	})
}

func TestRead_emptyFile(t *testing.T) {
	for _, text := range []string{"", "# nothing is set\n"} {
		config, warnings, problems := read([]byte(text), lookup(nil))
		if len(problems) > 0 {
			t.Fatalf("read(%q): %+v", text, problems)
		}
		checkRows(t, topLevelRows(config))
		if len(warnings) != 1 || !containsAll(warnings[0], "no pipelines") {
			t.Errorf("read(%q) warnings = %q, want one about pipelines", text, warnings)
		}
	}
}

func TestRead_smallestItems(t *testing.T) {
	_, warnings, problems := read([]byte(smallestItems), lookup(nil))
	if len(problems) > 0 {
		t.Fatalf("read: %+v", problems)
	}
	if len(warnings) > 0 {
		t.Errorf("read warns: %q", warnings)
	}
}
