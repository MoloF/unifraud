package config

import (
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/event"
)

func TestParse_error(t *testing.T) {
	cases := []struct {
		name   string
		text   string
		line   int
		reason string
	}{
		{"unknown field at the top", "server:\n  listen: \":8080\"\nlistn: \":8080\"\n", 3, "unknown field listn"},
		{"unknown field in a section", "server:\n  listn: \":8080\"\n", 2, "unknown field server.listn"},
		{"unknown field in an item", "pipelines:\n  - name: a\n    featurs: []\n", 3, "unknown field pipelines[0].featurs"},
		{"unknown field in a block", "pipelines:\n  - name: a\n    model:\n      train:\n        evry: 1h\n", 5, "unknown field pipelines[0].model.train.evry"},
		{"unknown field in the second item", "outputs:\n  - {name: a, type: stdout}\n  - {name: b, kind: stdout}\n", 3, "unknown field outputs[1].kind"},
		{"unknown field in a mapping of a route", "routes:\n  - name: a\n    event:\n      entity: {type: user, key: 1}\n", 4, "unknown field routes[0].event.entity.key"},
		{"unknown field without a value", "server:\n  listn:\n", 2, "unknown field server.listn"},

		{"repeated key at the top", "server:\n  listen: \":1\"\nserver:\n  listen: \":2\"\n", 3, "repeated key server"},
		{"repeated key in a section", "engine:\n  workers: 1\n  max_batch: 10\n  workers: 2\n", 4, "repeated key engine.workers"},
		{"repeated key in a flow mapping", "outputs:\n  - {name: a, type: stdout, name: b}\n", 2, "repeated key outputs[0].name"},
		{"repeated attribute", "routes:\n  - name: a\n    event:\n      attrs:\n        amount: 1\n        amount: 2\n", 6, "repeated key routes[0].event.attrs.amount"},

		{"string where an integer is expected", "engine:\n  max_batch: many\n", 2, "engine.max_batch: expected an integer"},
		{"fraction where an integer is expected", "engine:\n  max_batch: 1.5\n", 2, "engine.max_batch: expected an integer"},
		{"quoted number where an integer is expected", "engine:\n  max_batch: \"10\"\n", 2, "engine.max_batch: expected an integer"},
		{"number where a boolean is expected", "storage:\n  fsync: 3\n", 2, "storage.fsync: expected true or false"},
		{"string where a number is expected", "pipelines:\n  - name: a\n    policy:\n      flag_at: high\n", 4, "pipelines[0].policy.flag_at: expected a number"},
		{"list where a string is expected", "server:\n  listen: [a, b]\n", 2, "server.listen: expected a string"},
		{"mapping where a string is expected", "server:\n  admin_token: {a: b}\n", 2, "server.admin_token: expected a string"},
		{"string where a list is expected", "sources:\n  - name: a\n    brokers: localhost:9092\n", 3, "sources[0].brokers: expected a list"},
		{"mapping inside a list of strings", "sources:\n  - name: a\n    brokers: [{a: b}]\n", 3, "sources[0].brokers[0]: expected a string"},
		{"mapping where a list is expected", "sources:\n  name: a\n", 2, "sources: expected a list"},
		{"list where a mapping is expected", "server:\n  - listen\n", 2, "server: expected a mapping"},
		{"string where an item is expected", "pipelines:\n  - first\n", 2, "pipelines[0]: expected a mapping"},
		{"list where a duration is expected", "engine:\n  linger: [5ms]\n", 2, "engine.linger: expected a duration"},
		{"list where a window is expected", "pipelines:\n  - name: a\n    features:\n      - {name: f, window: [1h]}\n", 4, "pipelines[0].features[0].window: expected a duration"},
		{"list where a field of a mapping is expected", "routes:\n  - name: a\n    event:\n      type: [a]\n", 4, "routes[0].event.type: expected a string, a number or a boolean"},
		{"list at the top", "- server\n", 1, "expected a mapping"},
		{"string at the top", "server\n", 1, "expected a mapping"},

		// The line of a syntax error is where the broken block starts or
		// where the problem is.
		{"quote that is not closed", "server:\n  listen: \":8080\n", 2, "invalid YAML at or below this line"},
		{"quote inside quotes", "server:\n  listen: \":8080\"\n  admin_token: \"a\"b\"\n", 2, "invalid YAML at or below this line"},
		{"quote inside quotes at the top", "engine: {}\nname: \"a\"b\"\n", 2, "invalid YAML at or below this line"},
		{"bad indentation", "server:\n  listen: a\n server: b\n", 3, "invalid YAML at or below this line"},
		{"bracket that is not closed", "engine: {}\nlist: [1, 2\nother: 3\n", 2, "invalid YAML at or below this line"},
		{"tab on the first line", "\tserver: 1\n", 1, "invalid YAML at or below this line"},
		{"colon inside a plain value", "engine: {}\nserver:\n  listen: a: b\n", 3, "invalid YAML at or below this line"},
		{"two documents", "server: {}\n---\nengine: {}\n", 2, "more than one YAML document"},
		{"word where a boolean is expected", "storage:\n  fsync: yes\n", 2, "storage.fsync: expected true or false"},
		{"quoted word where a boolean is expected", "storage:\n  fsync: \"true\"\n", 2, "storage.fsync: expected true or false"},
		{"quoted number where a number is expected", "outputs:\n  - name: a\n    retry: {jitter: \"0.2\"}\n", 3, "outputs[0].retry.jitter: expected a number"},

		// YAML reads .nan and .inf as numbers; no key of the config takes one.
		{"not a number as a threshold", "pipelines:\n  - name: a\n    policy:\n      flag_at: .nan\n", 4, "pipelines[0].policy.flag_at: expected a finite number"},
		{"infinity as a threshold", "pipelines:\n  - name: a\n    policy:\n      act_at: .inf\n", 4, "pipelines[0].policy.act_at: expected a finite number"},
		{"not a number as a default of a feature", "pipelines:\n  - name: a\n    features:\n      - {name: n, default: .NaN}\n", 4, "pipelines[0].features[0].default: expected a finite number"},
		{"negative infinity as a jitter", "outputs:\n  - name: a\n    retry: {jitter: -.inf}\n", 3, "outputs[0].retry.jitter: expected a finite number"},
		{"not a number as a literal of a mapping", "routes:\n  - name: a\n    event:\n      attrs: {weight: .nan}\n", 4, "routes[0].event.attrs.weight: expected a finite number"},
		{"infinity as a literal of a mapping", "routes:\n  - name: a\n    label:\n      value: .Inf\n", 4, "routes[0].label.value: expected a finite number"},

		// A list that holds itself is read as far as the keys of the config
		// go, and that is not far.
		{"list that holds itself", "sources: &all [*all]\n", 1, "sources[0]: expected a mapping"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parse([]byte(tc.text))
			if err == nil {
				t.Fatalf("parse accepted the text, want an error")
			}
			var located *lineError
			if !errors.As(err, &located) {
				t.Fatalf("parse error is %T, want *lineError: %v", err, err)
			}
			if located.line != tc.line {
				t.Errorf("parse error line = %d, want %d (%s)", located.line, tc.line, located.reason)
			}
			if !strings.Contains(located.reason, tc.reason) {
				t.Errorf("parse error reason = %q, want it to contain %q", located.reason, tc.reason)
			}
		})
	}
}

func TestParse_emptyFile(t *testing.T) {
	cases := []struct {
		name string
		text string
	}{
		{"no bytes", ""},
		{"spaces and new lines", "\n  \n"},
		{"comment only", "# nothing is set\n"},
		{"document without content", "---\n"},
		{"null", "~\n"},
		{"empty mapping", "{}\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			doc, err := parse([]byte(tc.text))
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			if !reflect.DeepEqual(doc.config, Config{}) {
				t.Errorf("parse gave %+v, want the zero config", doc.config)
			}
			if len(doc.set) != 0 {
				t.Errorf("parse marked %d keys as set, want none", len(doc.set))
			}
		})
	}
}

// A key written without a value is not set: its default applies.
func TestParse_keyWithoutValue(t *testing.T) {
	text := "server:\n  listen:\nstorage:\nsources:\npipelines:\n  - name: a\n    history: ~\n    model:\n    features:\n"
	doc, err := parse([]byte(text))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	for _, key := range []string{"server.listen", "pipelines[0].history"} {
		if doc.set[key] {
			t.Errorf("key %s is marked as set", key)
		}
	}
	if !doc.set["pipelines[0].name"] {
		t.Error("key pipelines[0].name is not marked as set")
	}
	applyDefaults(doc)
	if got := doc.config.Server.Listen; got != ":8080" {
		t.Errorf("server.listen = %q, want the default", got)
	}
	if got := doc.config.Pipelines[0].History; got != 30 {
		t.Errorf("pipelines[0].history = %d, want the default", got)
	}
}

func TestParse_scalars(t *testing.T) {
	text := `
server:
  listen: 8080
  admin_token: 12345
sources:
  - name: true
    brokers: [9092, "b:9092"]
routes:
  - name: orders
    event:
      id: =body.id
      time: 2026-03-03
      type: orders.created
      entity: {type: user, id: 1042}
      attrs: {weight: 1.5, first: true, note: "", code: "7"}
`
	doc, err := parse([]byte(text))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	c := doc.config
	// A string takes any scalar as its text: a value that came from the
	// environment may look like a number or a boolean.
	if c.Server.Listen != "8080" || c.Server.AdminToken != "12345" || c.Sources[0].Name != "true" {
		t.Errorf("strings = %q, %q, %q", c.Server.Listen, c.Server.AdminToken, c.Sources[0].Name)
	}
	if !reflect.DeepEqual(c.Sources[0].Brokers, []string{"9092", "b:9092"}) {
		t.Errorf("brokers = %q", c.Sources[0].Brokers)
	}
	mapping := c.Routes[0].Event
	want := []struct {
		name  string
		value Value
		raw   any
	}{
		{"id", mapping.ID, "=body.id"},
		{"time", mapping.Time, "2026-03-03"},
		{"type", mapping.Type, "orders.created"},
		{"entity.id", mapping.Entity.ID, int64(1042)},
		{"attrs.weight", mapping.Attrs[0].Value, 1.5},
		{"attrs.first", mapping.Attrs[1].Value, true},
		{"attrs.note", mapping.Attrs[2].Value, ""},
		{"attrs.code", mapping.Attrs[3].Value, "7"},
	}
	for _, tc := range want {
		if !tc.value.Set || tc.value.Raw != tc.raw {
			t.Errorf("%s = %#v, want it set to %#v", tc.name, tc.value, tc.raw)
		}
	}
	names := []string{mapping.Attrs[0].Name, mapping.Attrs[1].Name, mapping.Attrs[2].Name, mapping.Attrs[3].Name}
	if !reflect.DeepEqual(names, []string{"weight", "first", "note", "code"}) {
		t.Errorf("attributes are in the order %q, want the order of the file", names)
	}
}

func TestParse_alias(t *testing.T) {
	text := "sources:\n  - {name: a, type: kafka, brokers: &brokers [b-1:9092, b-2:9092]}\noutputs:\n  - {name: out, type: kafka, topic: results, brokers: *brokers}\n"
	doc, err := parse([]byte(text))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	want := []string{"b-1:9092", "b-2:9092"}
	if got := doc.config.Outputs[0].Brokers; !reflect.DeepEqual(got, want) {
		t.Errorf("outputs[0].brokers = %q, want %q", got, want)
	}
}

// aliasedBrokersNodes is how many nodes one alias of aliasedBrokers repeats:
// the list and its 99 items.
const aliasedBrokersNodes = 100

// aliasedBrokers is a config where a list of brokers is written once, on line
// 2, and is repeated by one alias on each of the lines after it.
func aliasedBrokers(aliases int) string {
	var text strings.Builder
	text.WriteString("sources:\n  - {name: a, brokers: &brokers [b" + strings.Repeat(", b", aliasedBrokersNodes-2) + "]}\n")
	for i := 0; i < aliases; i++ {
		text.WriteString("  - {name: a, brokers: *brokers}\n")
	}
	return text.String()
}

// The aliases of a file may repeat maxAliasedNodes nodes and not one more.
func TestParse_aliasLimit(t *testing.T) {
	if maxAliasedNodes%aliasedBrokersNodes != 0 {
		t.Fatalf("the test needs a limit that %d divides, the limit is %d", aliasedBrokersNodes, maxAliasedNodes)
	}
	fits := maxAliasedNodes / aliasedBrokersNodes

	t.Run("at the limit", func(t *testing.T) {
		doc, err := parse([]byte(aliasedBrokers(fits)))
		if err != nil {
			t.Fatalf("parse: %v", err)
		}
		sources := doc.config.Sources
		if len(sources) != fits+1 {
			t.Fatalf("parse gave %d sources, want %d", len(sources), fits+1)
		}
		if got := len(sources[fits].Brokers); got != aliasedBrokersNodes-1 {
			t.Errorf("the last source has %d brokers, want %d", got, aliasedBrokersNodes-1)
		}
	})

	t.Run("one alias over the limit", func(t *testing.T) {
		_, err := parse([]byte(aliasedBrokers(fits + 1)))
		var located *lineError
		if !errors.As(err, &located) {
			t.Fatalf("parse error = %v, want *lineError", err)
		}
		// The list is on line 2, so the alias that goes over the limit is on
		// the line after the lines of the aliases that fit.
		if want := 2 + fits + 1; located.line != want {
			t.Errorf("parse error line = %d, want %d, the line of the alias over the limit", located.line, want)
		}
		if !strings.Contains(located.reason, "aliases") || strings.Contains(located.reason, "\n") {
			t.Errorf("parse error reason = %q, want one line about the aliases", located.reason)
		}
	})
}

// The aliases of a file may repeat maxAliasedBytes bytes of text and not one
// more, however few the nodes are: an alias of a long scalar repeats one node.
// The text of a key counts as the text of a value does, and the text under an
// alias inside an aliased block counts for every alias of the block.
func TestParse_aliasTextLimit(t *testing.T) {
	// length is how many bytes of text one line of aliases repeats in every
	// case.
	const length = 1000
	if maxAliasedBytes%length != 0 {
		t.Fatalf("the test needs a limit that %d divides, the limit is %d", length, maxAliasedBytes)
	}
	fits := maxAliasedBytes / length
	long := strings.Repeat("x", length)

	cases := []struct {
		name string
		// head is the top of the file, where the anchor stands. alias is a
		// line that repeats length bytes of text.
		head  string
		alias string
		// headRepeats is how many times the head repeats that much itself.
		headRepeats int
	}{
		{
			name:  "value",
			head:  "sources:\n  - {name: a, group: &long " + long + "}\n",
			alias: "  - {name: a, group: *long}\n",
		},
		{
			// The key and its value of one byte make the length together.
			name:  "key of a mapping",
			head:  "routes:\n  - {name: a, event: {attrs: &long {" + long[1:] + ": 1}}}\n",
			alias: "  - {name: a, event: {attrs: *long}}\n",
		},
		{
			// The list holds two aliases of a half of the length, and the
			// head reads it once before the aliases of the list do.
			name:        "alias inside an aliased block",
			head:        "sources:\n  - {name: a, group: &half " + long[:length/2] + ", topics: &pair [*half, *half]}\n",
			alias:       "  - {name: a, topics: *pair}\n",
			headRepeats: 1,
		},
	}
	for _, tc := range cases {
		// text is a file whose aliases repeat the length the given number of
		// times; the last of them stands on the last line.
		text := func(repeats int) string {
			return tc.head + strings.Repeat(tc.alias, repeats-tc.headRepeats)
		}

		t.Run(tc.name, func(t *testing.T) {
			t.Run("at the limit", func(t *testing.T) {
				if _, err := parse([]byte(text(fits))); err != nil {
					t.Fatalf("parse: %v", err)
				}
			})

			t.Run("one alias over the limit", func(t *testing.T) {
				over := text(fits + 1)
				_, err := parse([]byte(over))
				var located *lineError
				if !errors.As(err, &located) {
					t.Fatalf("parse error = %v, want *lineError", err)
				}
				if want := strings.Count(over, "\n"); located.line != want {
					t.Errorf("parse error line = %d, want %d, the line of the alias over the limit", located.line, want)
				}
				if !strings.Contains(located.reason, "aliases") || !strings.Contains(located.reason, "bytes of text") || strings.Contains(located.reason, "\n") {
					t.Errorf("parse error reason = %q, want one line about the text the aliases repeat", located.reason)
				}
			})
		})
	}
}

// The file of testdata holds every key of the list of keys of the spec, and
// each with a value that differs from its default. The test reads it through
// all four steps, so it shows three things at once: the config with every
// key passes the check, each key lands in its own field, and a default never
// replaces a value of the file.
func TestRead_everyKey(t *testing.T) {
	text, err := os.ReadFile("testdata/full.yaml")
	if err != nil {
		t.Fatalf("read testdata: %v", err)
	}
	env := lookup(map[string]string{
		"TEST_ADMIN_TOKEN":    "token-of-the-test",
		"TEST_KAFKA_PASSWORD": "password-of-the-test",
		"TEST_WEBHOOK_SECRET": "secret-of-the-test",
	})
	got, warnings, problems := read(text, env)
	if len(problems) > 0 {
		t.Fatalf("read: %+v", problems)
	}
	if len(warnings) > 0 {
		t.Errorf("read warns: %q", warnings)
	}

	score := 0.9
	sasl := func(mechanism string) *SASL {
		return &SASL{Mechanism: mechanism, Username: "scoring", Password: "password-of-the-test"}
	}
	tls := &TLS{Enabled: true, CAFile: "/etc/unifraud/ca.pem"}
	want := &Config{
		Server: Server{Listen: ":9090", AdminToken: "token-of-the-test"},
		Storage: Storage{
			Path:          "./state",
			InMemory:      true,
			Fsync:         false,
			DecisionTTL:   48 * time.Hour,
			DLQTTL:        7 * 24 * time.Hour,
			MemtableMB:    32,
			BlockCacheMB:  96,
			GCEvery:       5 * time.Minute,
			CacheEntities: 1000,
		},
		Engine: Engine{Workers: 2, MaxBatch: 500, Linger: 2 * time.Millisecond, Watchdog: 30 * time.Second},
		Sources: []Source{{
			Name:     "main",
			Type:     "kafka",
			Brokers:  []string{"broker-1:9092", "broker-2:9092"},
			Group:    "scoring",
			Topics:   []string{"orders.created", "users.*"},
			Start:    "latest",
			DLQTopic: "scoring.dlq",
			SASL:     sasl("scram-sha-512"),
			TLS:      tls,
		}},
		Routes: []Route{{
			Name:    "orders",
			Source:  "main",
			Topics:  []string{"orders.created"},
			When:    `body.kind == "created"`,
			Foreach: "body.items",
			Event: &EventMapping{
				ID:     Value{Set: true, Raw: `=headers["x-event-id"]`},
				Time:   Value{Set: true, Raw: "=body.created_at"},
				Type:   Value{Set: true, Raw: "orders.created"},
				Entity: EntityMapping{Type: Value{Set: true, Raw: "user"}, ID: Value{Set: true, Raw: "=body.user_id"}},
				Attrs: []NamedValue{
					{Name: "amount", Value: Value{Set: true, Raw: "=num(item.amount)"}},
					{Name: "channel", Value: Value{Set: true, Raw: "web"}},
				},
				Links: []NamedValue{
					{Name: "device", Value: Value{Set: true, Raw: "=hash(body.device_id)"}},
				},
			},
			Label: &LabelMapping{
				Name:   Value{Set: true, Raw: "marked"},
				Entity: EntityMapping{Type: Value{Set: true, Raw: "user"}, ID: Value{Set: true, Raw: "=body.user_id"}},
				Value:  Value{Set: true, Raw: int64(1)},
				Reason: Value{Set: true, Raw: "=body.reason"},
				Time:   Value{Set: true, Raw: "=body.marked_at"},
			},
		}},
		Pipelines: []Pipeline{{
			Name:       "user-orders",
			EntityType: "user",
			Key:        "links.device",
			On:         []string{"orders.*"},
			When:       "e.amount > 0",
			ScoreOn:    []string{"orders.created"},
			History:    10,
			Dedup:      32,
			Features: []Feature{
				{
					Name:      "orders_1h",
					Agg:       "count",
					On:        []string{"orders.created"},
					When:      "e.amount > 0",
					Window:    Window{Length: time.Hour},
					Buckets:   60,
					Default:   -1,
					Transform: "log1p",
				},
				{Name: "amount_sum_24h", Agg: "sum", Value: "e.amount", Window: Window{Length: 24 * time.Hour}},
				{Name: "amount_per_order", Expr: "div(f.amount_sum_24h, f.orders_1h)"},
			},
			Rules: []Rule{{
				Name:     "many-orders",
				When:     "f.orders_1h >= 10 && score > 0.5",
				Level:    event.LevelAct,
				Score:    &score,
				Action:   "hold",
				Reason:   "10 or more orders in an hour",
				Disabled: true,
			}},
			Model: Model{
				Algo:             "gbdt",
				AutoPromoteFirst: false,
				MaxChallengers:   3,
				MaxArchived:      5,
				Remote:           Remote{Timeout: 50 * time.Millisecond},
				Train: Train{
					Every:             2 * time.Hour,
					MinSamples:        500,
					MinPositives:      10,
					Holdout:           0.25,
					TopK:              50,
					Seed:              7,
					Reservoir:         10000,
					MaxLabeled:        20000,
					CalibrationPoints: 501,
					SelfcheckVectors:  4,
				},
				IForest: IForest{Trees: 50, Sample: 128},
				GBDT: GBDT{
					Trees:        150,
					Depth:        3,
					LearningRate: 0.05,
					MinLeaf:      10,
					Lambda:       2,
					Subsample:    0.7,
					Colsample:    0.9,
					Bins:         32,
					MaxPosWeight: 25,
					EarlyStop:    15,
				},
			},
			Label: "marked",
			Policy: Policy{
				Mode:         event.ModeShadow,
				FlagAt:       0.9,
				ActAt:        0.95,
				Action:       "hold",
				CaseCooldown: 12 * time.Hour,
				MaxOpenCases: 100,
			},
			Emit:  "all",
			Sweep: Sweep{Every: time.Hour, IdleFor: 7 * 24 * time.Hour, Batch: 1000},
			Suggestions: Suggestions{
				MinPrecision:    0.9,
				MinSupport:      10,
				MaxOpen:         3,
				OverloadWindow:  6 * time.Hour,
				OverloadRatio:   3,
				OverloadMinOpen: 50,
			},
		}},
		Outputs: []Output{
			{
				Name:      "results",
				Type:      "kafka",
				Brokers:   []string{"broker-1:9092"},
				Topic:     "scoring.results",
				SASL:      sasl("plain"),
				TLS:       tls,
				Kinds:     []string{"verdict", "case"},
				Pipelines: []string{"user-orders"},
				Timeout:   3 * time.Second,
				Batch:     50,
				Retry:     Retry{Min: 2 * time.Second, Max: time.Minute, Jitter: 0.1},
			},
			{
				Name:    "hook",
				Type:    "webhook",
				URL:     "https://hooks.example/scoring",
				Secret:  "secret-of-the-test",
				Timeout: 5 * time.Second,
				Batch:   100,
				Retry:   Retry{Min: time.Second, Max: 5 * time.Minute, Jitter: 0.2},
			},
			{
				Name:    "audit",
				Type:    "file",
				Path:    "/var/lib/unifraud/out/decisions.jsonl",
				Timeout: 5 * time.Second,
				Batch:   100,
				Retry:   Retry{Min: time.Second, Max: 5 * time.Minute, Jitter: 0.2},
			},
		},
	}
	compareConfigs(t, got, want)
}

// compareConfigs reports the sections that differ, so that a failure points
// at a part of the config and not at the whole of it.
func compareConfigs(t *testing.T, got *Config, want *Config) {
	t.Helper()
	sections := []struct {
		name string
		got  any
		want any
	}{
		{"server", got.Server, want.Server},
		{"storage", got.Storage, want.Storage},
		{"engine", got.Engine, want.Engine},
		{"sources", got.Sources, want.Sources},
		{"routes", got.Routes, want.Routes},
		{"pipelines", got.Pipelines, want.Pipelines},
		{"outputs", got.Outputs, want.Outputs},
	}
	for _, section := range sections {
		if !reflect.DeepEqual(section.got, section.want) {
			t.Errorf("%s:\n got  %+v\n want %+v", section.name, section.got, section.want)
		}
	}
}

// The list below repeats the list of keys of the spec: a key that is added
// there is added here and to the file of testdata.
func TestParse_everyKeyIsInTestdata(t *testing.T) {
	text, err := os.ReadFile("testdata/full.yaml")
	if err != nil {
		t.Fatalf("read testdata: %v", err)
	}
	expanded, err := expandEnv(string(text), lookup(nil))
	if err != nil {
		t.Fatalf("expandEnv: %v", err)
	}
	doc, err := parse([]byte(expanded))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	keys := []string{
		"server.listen", "server.admin_token",

		"storage.path", "storage.in_memory", "storage.fsync", "storage.decision_ttl", "storage.dlq_ttl",
		"storage.memtable_mb", "storage.block_cache_mb", "storage.gc_every",
		"storage.cache_entities",

		"engine.workers", "engine.max_batch", "engine.linger", "engine.watchdog",

		"sources[0].name", "sources[0].type", "sources[0].brokers", "sources[0].group", "sources[0].topics",
		"sources[0].start", "sources[0].dlq_topic",
		"sources[0].sasl.mechanism", "sources[0].sasl.username", "sources[0].sasl.password",
		"sources[0].tls.enabled", "sources[0].tls.ca_file",

		"routes[0].name", "routes[0].source", "routes[0].topics", "routes[0].when", "routes[0].foreach",
		"routes[0].event.id", "routes[0].event.time", "routes[0].event.type",
		"routes[0].event.entity.type", "routes[0].event.entity.id",
		"routes[0].event.attrs.amount", "routes[0].event.links.device",
		"routes[0].label.name", "routes[0].label.entity.type", "routes[0].label.entity.id",
		"routes[0].label.value", "routes[0].label.reason", "routes[0].label.time",

		"pipelines[0].name", "pipelines[0].on", "pipelines[0].when", "pipelines[0].score_on",
		"pipelines[0].entity_type", "pipelines[0].key", "pipelines[0].history", "pipelines[0].dedup",

		"pipelines[0].features[0].name", "pipelines[0].features[0].agg", "pipelines[0].features[2].expr",
		"pipelines[0].features[1].value", "pipelines[0].features[0].on", "pipelines[0].features[0].when",
		"pipelines[0].features[0].default", "pipelines[0].features[0].transform",
		"pipelines[0].features[0].window", "pipelines[0].features[0].buckets",

		"pipelines[0].rules[0].name", "pipelines[0].rules[0].when", "pipelines[0].rules[0].level",
		"pipelines[0].rules[0].score", "pipelines[0].rules[0].action", "pipelines[0].rules[0].reason",
		"pipelines[0].rules[0].disabled",

		"pipelines[0].model.algo",
		"pipelines[0].model.auto_promote_first", "pipelines[0].model.max_challengers", "pipelines[0].model.max_archived",
		"pipelines[0].model.remote.timeout",
		"pipelines[0].model.train.every", "pipelines[0].model.train.min_samples", "pipelines[0].model.train.min_positives",
		"pipelines[0].model.train.holdout", "pipelines[0].model.train.top_k", "pipelines[0].model.train.seed",
		"pipelines[0].model.train.reservoir", "pipelines[0].model.train.max_labeled",
		"pipelines[0].model.train.calibration_points",
		"pipelines[0].model.train.selfcheck_vectors",
		"pipelines[0].model.iforest.trees", "pipelines[0].model.iforest.sample",
		"pipelines[0].model.gbdt.trees", "pipelines[0].model.gbdt.depth", "pipelines[0].model.gbdt.learning_rate",
		"pipelines[0].model.gbdt.min_leaf", "pipelines[0].model.gbdt.lambda", "pipelines[0].model.gbdt.subsample",
		"pipelines[0].model.gbdt.colsample", "pipelines[0].model.gbdt.bins", "pipelines[0].model.gbdt.max_pos_weight",
		"pipelines[0].model.gbdt.early_stop",

		"pipelines[0].label",
		"pipelines[0].policy.mode", "pipelines[0].policy.flag_at", "pipelines[0].policy.act_at", "pipelines[0].policy.action",
		"pipelines[0].policy.case_cooldown", "pipelines[0].policy.max_open_cases",
		"pipelines[0].emit",
		"pipelines[0].sweep.every", "pipelines[0].sweep.idle_for", "pipelines[0].sweep.batch",
		"pipelines[0].suggestions.min_precision", "pipelines[0].suggestions.min_support", "pipelines[0].suggestions.max_open",
		"pipelines[0].suggestions.overload_window", "pipelines[0].suggestions.overload_ratio",
		"pipelines[0].suggestions.overload_min_open",

		"outputs[0].name", "outputs[0].type", "outputs[0].timeout",
		"outputs[0].brokers", "outputs[0].topic",
		"outputs[0].sasl.mechanism", "outputs[0].sasl.username", "outputs[0].sasl.password",
		"outputs[0].tls.enabled", "outputs[0].tls.ca_file",
		"outputs[1].url", "outputs[1].secret", "outputs[2].path",
		"outputs[0].kinds", "outputs[0].pipelines", "outputs[0].batch",
		"outputs[0].retry.min", "outputs[0].retry.max", "outputs[0].retry.jitter",
	}
	for _, key := range keys {
		if !doc.set[key] {
			t.Errorf("testdata/full.yaml does not set %s", key)
		}
	}
}
