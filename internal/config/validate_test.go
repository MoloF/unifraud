package config

import (
	"fmt"
	"strings"
	"testing"
)

func containsAll(text string, parts ...string) bool {
	for _, part := range parts {
		if !strings.Contains(text, part) {
			return false
		}
	}
	return true
}

// Each config below has exactly one thing wrong with it. The place of the
// problem is a line of the file for the substitution and the parse, and the
// path to a key for the check.
func TestRead_oneProblem(t *testing.T) {
	cases := []struct {
		name   string
		text   string
		line   int
		key    string
		reason string
	}{
		// The substitution of environment variables.
		{
			name:   "variable that is not set",
			text:   "server:\n  admin_token: \"${UNSET_TOKEN}\"\n",
			line:   2,
			reason: "environment variable UNSET_TOKEN is not set",
		},
		{
			name:   "variable that is not set, in a comment",
			text:   "server: {}\n# the token comes from ${UNSET_TOKEN}\n",
			line:   2,
			reason: "environment variable UNSET_TOKEN is not set",
		},

		// The strict parse.
		{
			name:   "unknown field at the top",
			text:   "server: {}\nlistn: \":8080\"\n",
			line:   2,
			reason: "unknown field listn",
		},
		{
			name:   "unknown field inside",
			text:   "pipelines:\n  - name: user-orders\n    entity_type: user\n    polcy: {mode: shadow}\n",
			line:   4,
			reason: "unknown field pipelines[0].polcy",
		},
		{
			name:   "repeated key",
			text:   "server:\n  listen: \":8080\"\n  listen: \":9090\"\n",
			line:   3,
			reason: "repeated key server.listen",
		},
		{
			name:   "value of a wrong type",
			text:   "engine:\n  max_batch: many\n",
			line:   2,
			reason: "engine.max_batch: expected an integer",
		},

		// Names.
		{
			name:   "pipeline name off the pattern",
			text:   "pipelines:\n  - {name: User_Orders, entity_type: user}\n",
			key:    "pipelines[0].name",
			reason: `"User_Orders" does not match [a-z][a-z0-9_-]{0,62}`,
		},
		{
			name:   "pipeline name too long",
			text:   "pipelines:\n  - {name: " + strings.Repeat("a", 64) + ", entity_type: user}\n",
			key:    "pipelines[0].name",
			reason: "does not match",
		},
		{
			name:   "pipeline without a name",
			text:   "pipelines:\n  - {entity_type: user}\n",
			key:    "pipelines[0].name",
			reason: "is required",
		},
		{
			name:   "repeated pipeline name",
			text:   "pipelines:\n  - {name: a, entity_type: user}\n  - {name: a, entity_type: user}\n",
			key:    "pipelines[1].name",
			reason: `"a" is already the name of pipelines[0]`,
		},
		{
			name:   "repeated route name",
			text:   "routes:\n  - {name: orders, topics: [a], event: {type: t, entity: {type: user, id: =body.id}}}\n  - {name: users, topics: [b], event: {type: t, entity: {type: user, id: =body.id}}}\n  - {name: orders, topics: [c], event: {type: t, entity: {type: user, id: =body.id}}}\n",
			key:    "routes[2].name",
			reason: `"orders" is already the name of routes[0]`,
		},
		{
			name:   "route name off the pattern",
			text:   "routes:\n  - {name: 1st, topics: [a], event: {type: t, entity: {type: user, id: =body.id}}}\n",
			key:    "routes[0].name",
			reason: "does not match",
		},
		{
			name:   "source named http",
			text:   "sources:\n  - {name: http, type: kafka, brokers: [b:9092], topics: [t]}\n",
			key:    "sources[0].name",
			reason: `"http" is the name of the built-in HTTP intake`,
		},
		{
			name:   "repeated source name",
			text:   "sources:\n  - {name: a, type: kafka, brokers: [b:9092], topics: [t]}\n  - {name: a, type: kafka, brokers: [b:9092], topics: [t]}\n",
			key:    "sources[1].name",
			reason: "already the name of sources[0]",
		},
		{
			name:   "repeated output name",
			text:   "outputs:\n  - {name: a, type: stdout}\n  - {name: a, type: stdout}\n",
			key:    "outputs[1].name",
			reason: "already the name of outputs[0]",
		},
		{
			name:   "output name off the pattern",
			text:   "outputs:\n  - {name: \"to kafka\", type: stdout}\n",
			key:    "outputs[0].name",
			reason: "does not match",
		},
		{
			name:   "feature named label",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: label, agg: count, window: 1h}\n",
			key:    "pipelines[0].features[0].name",
			reason: `"label" is a column of the export of samples`,
		},
		{
			name:   "feature named schema_hash",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: schema_hash, agg: count, window: 1h}\n",
			key:    "pipelines[0].features[0].name",
			reason: `"schema_hash" is a column of the export of samples`,
		},
		{
			name:   "feature name off the pattern",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: orders-1h, agg: count, window: 1h}\n",
			key:    "pipelines[0].features[0].name",
			reason: `"orders-1h" does not match [a-zA-Z_][a-zA-Z0-9_]{0,62}`,
		},
		{
			name:   "repeated feature name",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: n, agg: count, window: 1h}\n      - {name: n, agg: count, window: 2h}\n",
			key:    "pipelines[0].features[1].name",
			reason: "already the name of pipelines[0].features[0]",
		},
		{
			name:   "rule name off the pattern",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    rules:\n      - {name: Many, when: score > 0.5}\n",
			key:    "pipelines[0].rules[0].name",
			reason: "does not match",
		},
		{
			name:   "repeated rule name",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    rules:\n      - {name: many, when: score > 0.5}\n      - {name: many, when: score > 0.6}\n",
			key:    "pipelines[0].rules[1].name",
			reason: "already the name of pipelines[0].rules[0]",
		},

		// Required keys.
		{
			name:   "source without a type",
			text:   "sources:\n  - {name: a, brokers: [b:9092], topics: [t]}\n",
			key:    "sources[0].type",
			reason: "is required",
		},
		{
			name:   "source without brokers",
			text:   "sources:\n  - {name: a, type: kafka, topics: [t]}\n",
			key:    "sources[0].brokers",
			reason: "is required",
		},
		{
			name:   "source with an empty list of brokers",
			text:   "sources:\n  - {name: a, type: kafka, brokers: [], topics: [t]}\n",
			key:    "sources[0].brokers",
			reason: "is required",
		},
		{
			name:   "route without topics",
			text:   "routes:\n  - {name: orders, event: {type: t, entity: {type: user, id: =body.id}}}\n",
			key:    "routes[0].topics",
			reason: "is required",
		},
		{
			name:   "event without a type",
			text:   "routes:\n  - name: orders\n    topics: [a]\n    event:\n      entity: {type: user, id: =body.id}\n",
			key:    "routes[0].event.type",
			reason: "is required",
		},
		{
			name:   "event without the type of its entity",
			text:   "routes:\n  - name: orders\n    topics: [a]\n    event:\n      type: orders.created\n      entity: {id: =body.id}\n",
			key:    "routes[0].event.entity.type",
			reason: "is required",
		},
		{
			name:   "event without the id of its entity",
			text:   "routes:\n  - name: orders\n    topics: [a]\n    event:\n      type: orders.created\n      entity: {type: user}\n",
			key:    "routes[0].event.entity.id",
			reason: "is required",
		},
		{
			name:   "label without a name",
			text:   "routes:\n  - name: marks\n    topics: [a]\n    label:\n      entity: {type: user, id: =body.id}\n      value: 1\n",
			key:    "routes[0].label.name",
			reason: "is required",
		},
		{
			name:   "label without a value",
			text:   "routes:\n  - name: marks\n    topics: [a]\n    label:\n      name: marked\n      entity: {type: user, id: =body.id}\n",
			key:    "routes[0].label.value",
			reason: "is required",
		},
		{
			name:   "rule without a condition",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    rules:\n      - {name: many}\n",
			key:    "pipelines[0].rules[0].when",
			reason: "is required",
		},
		{
			name:   "output without a type",
			text:   "outputs:\n  - {name: a}\n",
			key:    "outputs[0].type",
			reason: "is required",
		},
		{
			name:   "key entity without entity_type",
			text:   "pipelines:\n  - {name: a, key: entity}\n",
			key:    "pipelines[0].entity_type",
			reason: `is required when key is "entity"`,
		},
		{
			name:   "default key without entity_type",
			text:   "pipelines:\n  - {name: a}\n",
			key:    "pipelines[0].entity_type",
			reason: `is required when key is "entity"`,
		},

		// Closed sets of values.
		{
			name:   "unknown mode",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    policy: {mode: passive}\n",
			key:    "pipelines[0].policy.mode",
			reason: `unknown value "passive": expected one of shadow, advisory, active`,
		},
		{
			name:   "unknown level",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    rules:\n      - {name: many, when: score > 0.5, level: block}\n",
			key:    "pipelines[0].rules[0].level",
			reason: `unknown value "block": expected one of flag, act`,
		},
		{
			name:   "level none in a rule",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    rules:\n      - {name: many, when: score > 0.5, level: none}\n",
			key:    "pipelines[0].rules[0].level",
			reason: `unknown value "none"`,
		},
		{
			name:   "unknown agg",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: n, agg: median, window: 1h}\n",
			key:    "pipelines[0].features[0].agg",
			reason: `unknown value "median"`,
		},
		{
			name:   "unknown output type",
			text:   "outputs:\n  - {name: a, type: email}\n",
			key:    "outputs[0].type",
			reason: `unknown value "email": expected one of kafka, webhook, file, stdout`,
		},
		{
			name:   "unknown source type",
			text:   "sources:\n  - {name: a, type: nats, brokers: [b:9092], topics: [t]}\n",
			key:    "sources[0].type",
			reason: `unknown value "nats": expected one of kafka`,
		},
		{
			name:   "unknown start",
			text:   "sources:\n  - {name: a, type: kafka, brokers: [b:9092], topics: [t], start: newest}\n",
			key:    "sources[0].start",
			reason: `unknown value "newest": expected one of earliest, latest`,
		},
		{
			name:   "unknown sasl mechanism of a source",
			text:   "sources:\n  - name: a\n    type: kafka\n    brokers: [b:9092]\n    topics: [t]\n    sasl: {mechanism: gssapi, username: u, password: p}\n",
			key:    "sources[0].sasl.mechanism",
			reason: `unknown value "gssapi": expected one of plain, scram-sha-256, scram-sha-512`,
		},
		{
			name:   "unknown sasl mechanism of an output",
			text:   "outputs:\n  - name: a\n    type: kafka\n    brokers: [b:9092]\n    topic: t\n    sasl: {mechanism: gssapi, username: u, password: p}\n",
			key:    "outputs[0].sasl.mechanism",
			reason: `unknown value "gssapi"`,
		},
		{
			name:   "unknown algo",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    model: {algo: forest}\n",
			key:    "pipelines[0].model.algo",
			reason: `unknown value "forest": expected one of auto, iforest, gbdt, remote, none`,
		},
		{
			name:   "unknown emit",
			text:   "pipelines:\n  - {name: a, entity_type: user, emit: none}\n",
			key:    "pipelines[0].emit",
			reason: `unknown value "none": expected one of flagged, all`,
		},
		{
			name:   "unknown transform",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: n, agg: count, window: 1h, transform: sqrt}\n",
			key:    "pipelines[0].features[0].transform",
			reason: `unknown value "sqrt": expected one of log1p`,
		},
		{
			name:   "key that is neither entity nor a link",
			text:   "pipelines:\n  - {name: a, key: device}\n",
			key:    "pipelines[0].key",
			reason: `expected "entity" or "links.<name>"`,
		},
		{
			name:   "key with an empty link name",
			text:   "pipelines:\n  - {name: a, key: links.}\n",
			key:    "pipelines[0].key",
			reason: `expected "entity" or "links.<name>"`,
		},
		{
			name:   "literal value of a label that is neither 1 nor 0",
			text:   "routes:\n  - name: marks\n    topics: [a]\n    label:\n      name: marked\n      entity: {type: user, id: =body.id}\n      value: 2\n",
			key:    "routes[0].label.value",
			reason: "1 or 0",
		},

		// Durations.
		{
			name:   "duration without a unit",
			text:   "engine:\n  linger: 5\n",
			key:    "engine.linger",
			reason: "duration without a unit",
		},
		{
			name:   "negative duration",
			text:   "storage:\n  decision_ttl: -72h\n",
			key:    "storage.decision_ttl",
			reason: "negative duration",
		},
		{
			name:   "duration with an unknown unit",
			text:   "outputs:\n  - {name: a, type: stdout, timeout: 5sec}\n",
			key:    "outputs[0].timeout",
			reason: "invalid duration",
		},
		{
			name:   "duration inside a pipeline",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    policy: {case_cooldown: 24}\n",
			key:    "pipelines[0].policy.case_cooldown",
			reason: "duration without a unit",
		},
		{
			name:   "window without a unit",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: n, agg: count, window: 60}\n",
			key:    "pipelines[0].features[0].window",
			reason: "duration without a unit",
		},

		// Limits of single keys.
		{
			name:   "window below the range",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: n, agg: count, window: 500ms}\n",
			key:    "pipelines[0].features[0].window",
			reason: "out of range: expected from 1s to 366d",
		},
		{
			name:   "window of zero",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: n, agg: count, window: 0}\n",
			key:    "pipelines[0].features[0].window",
			reason: "out of range",
		},
		{
			name:   "window above the range",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: n, agg: count, window: 367d}\n",
			key:    "pipelines[0].features[0].window",
			reason: "out of range: expected from 1s to 366d",
		},
		{
			name:   "window that is not a whole number of seconds",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: n, agg: count, window: 1500ms}\n",
			key:    "pipelines[0].features[0].window",
			reason: "whole number of seconds",
		},
		{
			name:   "buckets below the range",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: n, agg: count, window: 1h, buckets: 0}\n",
			key:    "pipelines[0].features[0].buckets",
			reason: "out of range: expected from 1 to 240",
		},
		{
			name:   "buckets above the range",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: n, agg: count, window: 1h, buckets: 241}\n",
			key:    "pipelines[0].features[0].buckets",
			reason: "out of range: expected from 1 to 240",
		},
		{
			name:   "history above the range",
			text:   "pipelines:\n  - {name: a, entity_type: user, history: 501}\n",
			key:    "pipelines[0].history",
			reason: "out of range: expected from 0 to 500",
		},
		{
			name:   "history below the range",
			text:   "pipelines:\n  - {name: a, entity_type: user, history: -1}\n",
			key:    "pipelines[0].history",
			reason: "out of range: expected from 0 to 500",
		},
		{
			name:   "dedup above the range",
			text:   "pipelines:\n  - {name: a, entity_type: user, dedup: 1025}\n",
			key:    "pipelines[0].dedup",
			reason: "out of range: expected from 0 to 1024",
		},
		{
			name:   "score of a rule above the range",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    rules:\n      - {name: many, when: score > 0.5, score: 1.5}\n",
			key:    "pipelines[0].rules[0].score",
			reason: "out of range: expected from 0 to 1",
		},
		{
			// YAML reads .nan as a number. The parse turns it down, so it
			// never comes to the check of the range.
			name:   "score of a rule that is not a number",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    rules:\n      - {name: many, when: score > 0.5, score: .nan}\n",
			line:   5,
			reason: "pipelines[0].rules[0].score: expected a finite number",
		},

		// References by name.
		{
			name:   "unknown pipeline in an output",
			text:   "pipelines:\n  - {name: a, entity_type: user}\noutputs:\n  - {name: out, type: stdout, pipelines: [a, b]}\n",
			key:    "outputs[0].pipelines[1]",
			reason: `unknown pipeline "b"`,
		},
		{
			name:   "unknown feature in a rule",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: orders_1h, agg: count, window: 1h}\n    rules:\n      - name: many\n        when: f.orders_7d > 20\n",
			key:    "pipelines[0].rules[0].when",
			reason: "unknown feature orders_7d (1:1)",
		},
		{
			name:   "feature of another pipeline in a rule",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: orders_1h, agg: count, window: 1h}\n  - name: b\n    entity_type: user\n    rules:\n      - name: many\n        when: f.orders_1h > 20\n",
			key:    "pipelines[1].rules[0].when",
			reason: "unknown feature orders_1h",
		},
		{
			name:   "unknown feature in a derived feature",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: ratio, expr: \"div(f.paid, f.total)\"}\n      - {name: total, agg: count, window: 1h}\n",
			key:    "pipelines[0].features[0].expr",
			reason: "unknown feature paid",
		},

		// Expressions.
		{
			name:   "syntax error in an expression",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    rules:\n      - name: many\n        when: score >\n",
			key:    "pipelines[0].rules[0].when",
			reason: "unexpected token EOF (1:7)",
		},
		{
			name:   "empty expression",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    rules:\n      - name: many\n        when: \"\"\n",
			key:    "pipelines[0].rules[0].when",
			reason: "empty expression",
		},
		{
			name:   "now in a rule",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    rules:\n      - name: fresh\n        when: now().Unix() - t < 60\n",
			key:    "pipelines[0].rules[0].when",
			reason: "unknown name now (1:1)",
		},
		{
			name:   "now in a mapping",
			text:   "routes:\n  - name: orders\n    topics: [a]\n    event:\n      time: =now()\n      type: orders.created\n      entity: {type: user, id: =body.id}\n",
			key:    "routes[0].event.time",
			reason: "unknown name now",
		},
		{
			name:   "empty condition of a route",
			text:   "routes:\n  - name: orders\n    topics: [a]\n    when: \"\"\n    event: {type: t, entity: {type: user, id: =body.id}}\n",
			key:    "routes[0].when",
			reason: "empty expression",
		},
		{
			name:   "features in the condition of a route",
			text:   "routes:\n  - name: orders\n    topics: [a]\n    when: f.orders_1h > 1\n    event: {type: t, entity: {type: user, id: =body.id}}\n",
			key:    "routes[0].when",
			reason: "unknown name f",
		},
		{
			name:   "syntax error in foreach",
			text:   "routes:\n  - name: orders\n    topics: [a]\n    foreach: body.items[\n    event: {type: t, entity: {type: user, id: =body.id}}\n",
			key:    "routes[0].foreach",
			reason: "unexpected token",
		},
		{
			name:   "error in an attribute",
			text:   "routes:\n  - name: orders\n    topics: [a]\n    event:\n      type: orders.created\n      entity: {type: user, id: =body.id}\n      attrs:\n        amount: =num(body.amount\n",
			key:    "routes[0].event.attrs.amount",
			reason: "unexpected token",
		},
		{
			name:   "error in a link",
			text:   "routes:\n  - name: orders\n    topics: [a]\n    event:\n      type: orders.created\n      entity: {type: user, id: =body.id}\n      links:\n        device: =topic + 1\n",
			key:    "routes[0].event.links.device",
			reason: "mismatched types string and int",
		},
		{
			name:   "empty expression in a mapping",
			text:   "routes:\n  - name: marks\n    topics: [a]\n    label:\n      name: marked\n      entity: {type: user, id: \"=\"}\n      value: 1\n",
			key:    "routes[0].label.entity.id",
			reason: "empty expression",
		},
		{
			name:   "features in the condition of a pipeline",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    when: f.orders_1h > 1\n",
			key:    "pipelines[0].when",
			reason: "unknown name f",
		},
		{
			name:   "record in the value of a feature",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: total, agg: sum, value: body.amount, window: 1h}\n",
			key:    "pipelines[0].features[0].value",
			reason: "unknown name body",
		},
		{
			name:   "score in the condition of a feature",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: total, agg: count, when: score > 0.5, window: 1h}\n",
			key:    "pipelines[0].features[0].when",
			reason: "unknown name score",
		},
		{
			name:   "event in a derived feature",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: doubled, expr: e.amount * 2}\n",
			key:    "pipelines[0].features[0].expr",
			reason: "unknown name e",
		},

		// The definitions of features.
		{
			name:   "feature with neither agg nor expr",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: n}\n",
			key:    "pipelines[0].features[0].agg",
			reason: `either agg or expr`,
		},
		{
			name:   "feature with both agg and expr",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: a, agg: count, window: 1h}\n      - {name: n, agg: count, window: 1h, expr: f.a}\n",
			key:    "pipelines[0].features[1].expr",
			reason: `either agg or expr, not both`,
		},
		{
			name:   "aggregation without its window",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: n, agg: count}\n",
			key:    "pipelines[0].features[0].window",
			reason: `is required for agg count`,
		},
		{
			name:   "aggregation without its value",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: n, agg: sum, window: 1h}\n",
			key:    "pipelines[0].features[0].value",
			reason: `is required for agg sum`,
		},
		{
			name:   "aggregation without a window that has no value",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: n, agg: last}\n",
			key:    "pipelines[0].features[0].value",
			reason: `is required for agg last`,
		},
		{
			name:   "value of an aggregation that takes none",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: n, agg: count, window: 1h, value: e.amount}\n",
			key:    "pipelines[0].features[0].value",
			reason: `agg count does not take it`,
		},
		{
			name:   "window of an aggregation that takes none",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: n, agg: last, value: e.amount, window: 1h}\n",
			key:    "pipelines[0].features[0].window",
			reason: `agg last does not take it`,
		},
		{
			name:   "buckets of an aggregation without a window",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: n, agg: age, buckets: 10}\n",
			key:    "pipelines[0].features[0].buckets",
			reason: `agg age does not take it`,
		},
		{
			name:   "buckets of a window of all",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: n, agg: count, window: all, buckets: 10}\n",
			key:    "pipelines[0].features[0].buckets",
			reason: `a window "all" has one bucket`,
		},
		{
			name:   "buckets that do not divide the window",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: n, agg: count, window: 1h, buckets: 7}\n",
			key:    "pipelines[0].features[0].buckets",
			reason: `the window of 3600 seconds does not divide into 7 buckets`,
		},
		{
			name:   "more buckets than seconds",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: n, agg: count, window: 10s, buckets: 20}\n",
			key:    "pipelines[0].features[0].buckets",
			reason: `does not divide`,
		},
		{
			name:   "derived feature with a value",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: n, expr: 1 + 1, value: e.amount}\n",
			key:    "pipelines[0].features[0].value",
			reason: `a derived feature does not take it`,
		},
		{
			name:   "derived feature with types of events",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: n, expr: 1 + 1, on: [orders.created]}\n",
			key:    "pipelines[0].features[0].on",
			reason: `a derived feature does not take it`,
		},
		{
			name:   "derived feature with a condition",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: n, expr: 1 + 1, when: e.amount > 1}\n",
			key:    "pipelines[0].features[0].when",
			reason: `a derived feature does not take it`,
		},
		{
			name:   "derived feature with a window",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: n, expr: 1 + 1, window: 1h}\n",
			key:    "pipelines[0].features[0].window",
			reason: `a derived feature does not take it`,
		},
		{
			name:   "derived feature with buckets",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: n, expr: 1 + 1, buckets: 2}\n",
			key:    "pipelines[0].features[0].buckets",
			reason: `a derived feature does not take it`,
		},
		{
			name:   "derived feature that reads itself",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: n, expr: f.n + 1}\n",
			key:    "pipelines[0].features[0].expr",
			reason: `feature n reads itself (1:1)`,
		},
		{
			name:   "derived feature that reads a feature below",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: doubled, expr: 2 * f.n}\n      - {name: n, agg: count, window: 1h}\n",
			key:    "pipelines[0].features[0].expr",
			reason: `feature n stands below in the list: a derived feature reads only the features above it (1:5)`,
		},
		{
			name:   "features read by a computed name",
			text:   "pipelines:\n  - name: a\n    entity_type: user\n    features:\n      - {name: n, agg: count, window: 1h}\n      - {name: all, expr: len(f)}\n",
			key:    "pipelines[0].features[1].expr",
			reason: `a feature is read by a constant name`,
		},

		// Numbers the storage needs.
		{
			name:   "memtable of zero",
			text:   "storage: {memtable_mb: 0}\n",
			key:    "storage.memtable_mb",
			reason: "expected 1 or more",
		},
		{
			name:   "negative block cache",
			text:   "storage: {block_cache_mb: -1}\n",
			key:    "storage.block_cache_mb",
			reason: "expected 1 or more",
		},
		{
			name:   "cache of no states",
			text:   "storage: {cache_entities: 0}\n",
			key:    "storage.cache_entities",
			reason: "expected 1 or more",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, problems := read([]byte(tc.text), lookup(nil))
			if len(problems) != 1 {
				t.Fatalf("read gave %d problems, want 1: %+v", len(problems), problems)
			}
			problem := problems[0]
			if problem.Line != tc.line || problem.Key != tc.key {
				t.Errorf("place = line %d, key %q; want line %d, key %q (%s)", problem.Line, problem.Key, tc.line, tc.key, problem.Reason)
			}
			if problem.Line == 0 && problem.Key == "" {
				t.Errorf("the problem has no place: %s", problem.Reason)
			}
			if !strings.Contains(problem.Reason, tc.reason) {
				t.Errorf("reason = %q, want it to contain %q", problem.Reason, tc.reason)
			}
			if strings.Contains(problem.Reason, "\n") {
				t.Errorf("reason takes more than one line: %q", problem.Reason)
			}
		})
	}
}

// A pipeline has at most 256 features, and that many are accepted.
func TestRead_numberOfFeatures(t *testing.T) {
	for count, want := range map[int]int{256: 0, 257: 1} {
		var text strings.Builder
		text.WriteString("pipelines:\n  - name: a\n    entity_type: user\n    features:\n")
		for i := range count {
			fmt.Fprintf(&text, "      - {name: n%d, agg: count, window: 1h}\n", i)
		}
		_, _, problems := read([]byte(text.String()), lookup(nil))
		if len(problems) != want {
			t.Fatalf("read gave %d problems for %d features, want %d: %+v", len(problems), count, want, problems)
		}
		if want == 1 && (problems[0].Key != "pipelines[0].features" || !containsAll(problems[0].Reason, "256", "257")) {
			t.Errorf("the problem is %+v, want it at pipelines[0].features with both numbers", problems[0])
		}
	}
}

// Every aggregation is accepted with exactly the keys it needs.
func TestRead_everyAggregation(t *testing.T) {
	value, window := ", value: e.amount", ", window: 1h, buckets: 60"
	keys := map[string]string{
		"count": window, "sum": value + window, "avg": value + window, "min": value + window, "max": value + window,
		"stddev": value + window, "distinct": value + window, "entropy": value + window,
		"interval_mean": window, "interval_cv": window,
		"last": value, "value": value, "since_last": "", "age": "",
	}
	if len(keys) != len(aggregations) {
		t.Fatalf("the test knows %d aggregations, the config %d", len(keys), len(aggregations))
	}
	for name, with := range keys {
		text := "pipelines:\n  - name: a\n    entity_type: user\n    features:\n" +
			"      - {name: n, agg: " + name + with + ", on: [orders.created], when: e.amount > 0, default: 2, transform: log1p}\n"
		if _, _, problems := read([]byte(text), lookup(nil)); len(problems) > 0 {
			t.Errorf("agg %s: %+v", name, problems)
		}
	}
}

// The check reports every problem it finds, one line for each.
func TestRead_everyProblemOfTheCheck(t *testing.T) {
	text := `
engine:
  linger: 5
sources:
  - {name: http, type: kafka, brokers: [b:9092], topics: [t]}
pipelines:
  - name: User_Orders
    entity_type: user
    policy: {mode: passive}
    rules:
      - {name: many, when: f.orders_7d > 20, level: block}
outputs:
  - {name: out, type: stdout, pipelines: [nope]}
`
	_, _, problems := read([]byte(text), lookup(nil))
	want := []string{
		"engine.linger",
		"sources[0].name",
		"pipelines[0].name",
		"pipelines[0].rules[0].when",
		"pipelines[0].rules[0].level",
		"pipelines[0].policy.mode",
		"outputs[0].pipelines[0]",
	}
	if len(problems) != len(want) {
		t.Fatalf("read gave %d problems, want %d: %+v", len(problems), len(want), problems)
	}
	for i, key := range want {
		if problems[i].Key != key {
			t.Errorf("problem %d is of %q, want %q", i, problems[i].Key, key)
		}
		if problems[i].Line != 0 {
			t.Errorf("problem %d has line %d, want the path to its key only", i, problems[i].Line)
		}
	}
}

func TestRead_twoProblemsOfTheCheck(t *testing.T) {
	text := "pipelines:\n  - {name: User_Orders, entity_type: user, emit: sometimes}\n"
	_, _, problems := read([]byte(text), lookup(nil))
	if len(problems) != 2 {
		t.Fatalf("read gave %d problems, want 2: %+v", len(problems), problems)
	}
	if problems[0].Key != "pipelines[0].name" || problems[1].Key != "pipelines[0].emit" {
		t.Errorf("problems are of %q and %q", problems[0].Key, problems[1].Key)
	}
	lines := (&Error{Path: "config.yaml", Problems: problems}).Lines()
	if len(lines) != 2 {
		t.Fatalf("the error has %d lines, want 2: %q", len(lines), lines)
	}
}

// A problem of the substitution or of the parse stops the reading at once:
// the problems of the check, which the same file has, are not reported.
func TestRead_stopsAtTheFirstStepThatFails(t *testing.T) {
	broken := "pipelines:\n  - {name: User_Orders, emit: sometimes}\n"
	cases := []struct {
		name   string
		text   string
		line   int
		reason string
	}{
		{"variable that is not set", broken + "server:\n  listen: ${UNSET_LISTEN}\n", 4, "UNSET_LISTEN is not set"},
		{"two variables that are not set", "a: ${UNSET_A}\nb: ${UNSET_B}\n" + broken, 1, "UNSET_A is not set"},
		{"unknown field", broken + "listn: 1\n", 3, "unknown field listn"},
		{"two unknown fields", "listn: 1\nlstn: 2\n" + broken, 1, "unknown field listn"},
		{"value of a wrong type", broken + "engine:\n  workers: many\n", 4, "expected an integer"},
		{"substitution comes before the parse", "listn: ${UNSET_LISTEN}\n", 1, "UNSET_LISTEN is not set"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, problems := read([]byte(tc.text), lookup(nil))
			if len(problems) != 1 {
				t.Fatalf("read gave %d problems, want 1: %+v", len(problems), problems)
			}
			if problems[0].Line != tc.line || problems[0].Key != "" {
				t.Errorf("place = line %d, key %q; want line %d", problems[0].Line, problems[0].Key, tc.line)
			}
			if !strings.Contains(problems[0].Reason, tc.reason) {
				t.Errorf("reason = %q, want it to contain %q", problems[0].Reason, tc.reason)
			}
		})
	}
}

// A value of a variable that breaks YAML gives a parse error with the line,
// when the substitution lets the value through: outside of quotes a value is
// read as YAML.
func TestRead_valueOfVariableBreaksYAML(t *testing.T) {
	const value = "to: ken"
	text := "server:\n  listen: \":8080\"\n  admin_token: ${TOKEN}\nengine:\n  workers: 1\n"
	config, _, problems := read([]byte(text), lookup(map[string]string{"TOKEN": value}))
	if len(problems) != 1 {
		t.Fatalf("read gave %d problems, want 1: config %+v, problems %+v", len(problems), config, problems)
	}
	problem := problems[0]
	if problem.Line != 3 || problem.Key != "" {
		t.Errorf("place = line %d, key %q; want line 3 (%s)", problem.Line, problem.Key, problem.Reason)
	}
	if strings.Contains(problem.Reason, value) {
		t.Errorf("reason quotes the value of the variable: %q", problem.Reason)
	}
}

// A value the substitution lets through stays one string inside quotes,
// whatever is in it.
func TestRead_valueOfVariableInQuotes(t *testing.T) {
	for _, quote := range []string{"'", `"`} {
		text := "server:\n  admin_token: " + quote + "${TOKEN}" + quote + "\n"
		for _, value := range []string{
			"plain", "with: colon", "# hash", "{braces}", "[brackets]", "*star", "12345", "true", "",
			"a #b", "a: b", "*x", "[a]", "a, b", "&x", "!x", "~", "null", "- a", "${TOKEN}", "%2F", "ключ",
		} {
			config, _, problems := read([]byte(text), lookup(map[string]string{"TOKEN": value}))
			if len(problems) > 0 {
				t.Errorf("read of %s with the value %q: %+v", text, value, problems)
				continue
			}
			if config.Server.AdminToken != value {
				t.Errorf("read of %s: server.admin_token = %q, want %q", text, config.Server.AdminToken, value)
			}
		}
	}
}

// The rules of an output, each broken alone, and the edges that still pass. A
// problem never quotes the addresses and the secrets: they may come from the
// environment.
func TestValidate_outputs(t *testing.T) {
	const secret = "s3cr3t-value"
	kafka := func(keys string) string {
		return "{name: out, type: kafka, topic: results, brokers: [b:9092]" + keys + "}"
	}
	stdout := func(keys string) string { return "{name: out, type: stdout" + keys + "}" }
	webhook := func(address string) string { return "{name: out, type: webhook, url: '" + address + "'}" }
	brokers := func(list string) string { return "{name: out, type: kafka, topic: results, brokers: " + list + "}" }
	cases := []struct {
		name   string
		output string
		// key is empty for an output that is right.
		key    string
		reason string
	}{
		{"no name", "{type: stdout}", "name", "is required"},
		{"no type", "{name: out}", "type", "is required: one of kafka, webhook, file, stdout"},
		{"unknown type", "{name: out, type: email}", "type", "unknown value"},

		{"kafka", kafka(""), "", ""},
		{"no brokers", "{name: out, type: kafka, topic: results}", "brokers", "is required"},
		{"empty list of brokers", brokers("[]"), "brokers", "is required"},
		{"empty address of a broker", brokers("[b:9092, '']"), "brokers[1]", "is empty"},
		{"two addresses in one item", brokers("['" + secret + ":1,b:2']"), "brokers[0]", "holds a comma"},
		{"address without its closing bracket", brokers("['[" + secret + "']"), "brokers[0]", "closing bracket"},
		{"port of a broker is 0", brokers("['" + secret + ":0']"), "brokers[0]", "the port is not a number from 1 to 65535"},
		{"port of a broker is too large", brokers("['" + secret + ":65536']"), "brokers[0]", "the port is not a number from 1 to 65535"},
		{"no topic", "{name: out, type: kafka, brokers: [b:9092]}", "topic", "is required"},
		{"longest topic", "{name: out, type: kafka, brokers: [b:9092], topic: " + strings.Repeat("t", 249) + "}", "", ""},
		{"topic too long", "{name: out, type: kafka, brokers: [b:9092], topic: " + strings.Repeat("t", 250) + "}", "topic", "too long: it takes 250 bytes, the limit is 249"},
		{"sasl", kafka(", sasl: {mechanism: plain, username: u, password: p}"), "", ""},
		{"unknown mechanism", kafka(", sasl: {mechanism: gssapi, username: u, password: p}"), "sasl.mechanism", "unknown value"},
		{"no mechanism", kafka(", sasl: {username: u, password: " + secret + "}"), "sasl.mechanism", "is required"},
		{"no username", kafka(", sasl: {mechanism: plain, password: " + secret + "}"), "sasl.username", "is required"},
		{"empty username", kafka(", sasl: {mechanism: plain, username: '', password: " + secret + "}"), "sasl.username", "is required"},
		{"no password", kafka(", sasl: {mechanism: plain, username: u}"), "sasl.password", "is required"},
		{"empty password", kafka(", sasl: {mechanism: plain, username: u, password: ''}"), "sasl.password", "is required"},

		{"webhook", webhook("https://example.com:8443/hook?token=1"), "", ""},
		{"webhook to an IPv6 address", webhook("http://[::1]:8080/"), "", ""},
		{"webhook with an empty secret", "{name: out, type: webhook, url: 'http://example.com', secret: ''}", "", ""},
		{"no url", "{name: out, type: webhook}", "url", "is required"},
		{"url that does not parse", webhook("http://example.com/%zz" + secret), "url", "is not a URL"},
		{"url without a scheme", webhook("example.com/" + secret), "url", "neither http nor https"},
		{"url of another scheme", webhook("ftp://example.com/" + secret), "url", "neither http nor https"},
		{"url without a host", webhook("http:///" + secret), "url", "has no host"},
		{"url with a port only", webhook("http://:8080/" + secret), "url", "has no host"},

		{"file", "{name: out, type: file, path: out.jsonl}", "", ""},
		{"no path", "{name: out, type: file}", "path", "is required"},
		{"keys of other types have no effect", "{name: out, type: stdout, url: '::', topic: '', brokers: [''], path: '', sasl: {mechanism: x}}", "", ""},

		{"every kind", stdout(", kinds: [decision, case, verdict]"), "", ""},
		{"unknown kind", stdout(", kinds: [decision, event]"), "kinds[1]", "unknown value \"event\": expected one of decision, case, verdict"},
		{"known pipeline", stdout(", pipelines: [a]"), "", ""},
		{"unknown pipeline", stdout(", pipelines: [a, b]"), "pipelines[1]", "unknown pipeline \"b\""},

		{"smallest batch", stdout(", batch: 1"), "", ""},
		{"no batch", stdout(", batch: 0"), "batch", "expected 1 or more"},
		{"shortest timeout", stdout(", timeout: 1ns"), "", ""},
		{"no timeout", stdout(", timeout: 0"), "timeout", "expected more than 0"},
		{"timeout that does not read", stdout(", timeout: 5sec"), "timeout", "the units are"},
		{"no pause after a failure", stdout(", retry: {min: 0}"), "retry.min", "expected more than 0"},
		{"one pause", stdout(", retry: {min: 5s, max: 5s}"), "", ""},
		{"pauses the other way round", stdout(", retry: {min: 6s, max: 5s}"), "retry.min", "expected no more than retry.max"},
		{"shortest pause over the default longest one", stdout(", retry: {min: 6m}"), "retry.min", "expected no more than retry.max"},
		{"longest pause that does not read", stdout(", retry: {min: 6m, max: 5sec}"), "retry.max", "the units are"},
		{"no jitter", stdout(", retry: {jitter: 0}"), "", ""},
		{"jitter below 0", stdout(", retry: {jitter: -0.1}"), "retry.jitter", "expected 0 or more and less than 1"},
		{"jitter of 1", stdout(", retry: {jitter: 1}"), "retry.jitter", "expected 0 or more and less than 1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			text := "pipelines:\n  - {name: a, entity_type: user}\noutputs:\n  - " + tc.output + "\n"
			_, _, problems := read([]byte(text), lookup(nil))
			if tc.key == "" {
				if len(problems) > 0 {
					t.Errorf("read: %+v", problems)
				}
				return
			}
			if len(problems) != 1 {
				t.Fatalf("read gave %d problems, want 1: %+v", len(problems), problems)
			}
			if want := "outputs[0]." + tc.key; problems[0].Key != want {
				t.Errorf("key = %q, want %q", problems[0].Key, want)
			}
			if !strings.Contains(problems[0].Reason, tc.reason) {
				t.Errorf("reason = %q, want it to contain %q", problems[0].Reason, tc.reason)
			}
			if strings.Contains(problems[0].Reason, secret) {
				t.Errorf("the reason quotes the value: %q", problems[0].Reason)
			}
		})
	}
}

// A whole config written the short way: flow mappings, expressions in them
// and variables with defaults.
func TestRead_wholeConfig(t *testing.T) {
	text := `
server:
  listen: ":8080"
  admin_token: "${UNIFRAUD_ADMIN_TOKEN:-}"

sources:
  - name: main
    type: kafka
    brokers: ["${UNIFRAUD_KAFKA_BROKERS:-localhost:9092}"]
    topics: [orders.created, users.marked]

routes:
  - name: orders
    topics: [orders.created]
    when: body.kind == "created"
    event:
      id: =headers["x-event-id"]
      time: =body.created_at
      type: orders.created
      entity: {type: user, id: =body.user_id}
      attrs: {amount: =num(body.amount)}
      links: {device: =hash(body.device_id)}
  - name: marks
    topics: [users.marked]
    label:
      name: marked
      entity: {type: user, id: =body.user_id}
      value: 1
      reason: manual

pipelines:
  - name: user-orders
    entity_type: user
    key: entity
    on: ["orders.*"]
    features:
      - {name: orders_1h, agg: count, on: [orders.created], window: 1h}
      - {name: amount_sum_24h, agg: sum, value: e.amount, on: [orders.created], window: 24h, transform: log1p}
    rules:
      - {name: many-orders, when: "f.orders_1h >= 10", level: flag}
    model: {algo: auto}
    label: marked
    policy: {mode: advisory, flag_at: 0.99, act_at: 0.999, action: review}
    emit: flagged

outputs:
  - name: results
    type: kafka
    brokers: ["${UNIFRAUD_KAFKA_BROKERS:-localhost:9092}"]
    topic: unifraud.results
    kinds: [verdict, case]
`
	config, warnings, problems := read([]byte(text), lookup(nil))
	if len(problems) > 0 {
		t.Fatalf("read: %+v", problems)
	}
	if len(warnings) > 0 {
		t.Errorf("read warns: %q", warnings)
	}
	if got := config.Sources[0].Brokers; len(got) != 1 || got[0] != "localhost:9092" {
		t.Errorf("sources[0].brokers = %q", got)
	}
}
