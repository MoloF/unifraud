package feature

import (
	"encoding/hex"
	"strings"
	"testing"
)

// The test vector of the spec: its bytes are fixed there, so its names stay.
const vectorPipeline = `  - name: payments
    entity_type: account
    on: ["payment.*", "account.updated"]
    when: 'e.channel != "internal"'
`

const vectorFeatures = `    features:
      - {name: paid_sum_24h, agg: sum, value: e.amount, on: [payment.completed], when: "e.amount > 0", window: 24h, transform: log1p}
      - {name: paid_sqrt, expr: "sqrt(f.paid_sum_24h)"}
`

func newTestSchema(t *testing.T, pipelines string) Schema {
	t.Helper()
	schema, err := NewSchema(loadPipeline(t, pipelines))
	if err != nil {
		t.Fatalf("schema: %v", err)
	}
	return schema
}

func TestNewSchema_testVector(t *testing.T) {
	schema := newTestSchema(t, vectorPipeline+vectorFeatures)
	wantPipeline := `{"entity_type":"account","key":"entity","on":["account.updated","payment.*"],"when":"e.channel != \"internal\""}`
	if schema.Pipeline != wantPipeline {
		t.Errorf("definition of the pipeline:\n%s\nwant:\n%s", schema.Pipeline, wantPipeline)
	}
	if want := "698eec89eec97ca2a4c1086b960af3177f07e65fe42e330b9398f6a91fcfb32d"; schema.Hash != want {
		t.Errorf("hash = %s, want %s", schema.Hash, want)
	}
	want := []struct{ name, text, hash string }{
		{
			name: "paid_sum_24h",
			text: `{"agg":"sum","expr":null,"value":"e.amount","on":["payment.completed"],"when":"e.amount > 0","window":86400,"width":3600,"default":0,"transform":"log1p"}`,
			hash: "a0c2dd0888af9ae5",
		},
		{
			name: "paid_sqrt",
			text: `{"agg":null,"expr":"sqrt(f.paid_sum_24h)","value":null,"on":null,"when":null,"window":null,"width":null,"default":0,"transform":null}`,
			hash: "12789e621c4ec813",
		},
	}
	if len(schema.Features) != len(want) {
		t.Fatalf("%d features, want %d", len(schema.Features), len(want))
	}
	for i, definition := range schema.Features {
		if definition.Name != want[i].name || definition.Text != want[i].text {
			t.Errorf("feature %d: %s\n%s\nwant %s\n%s", i, definition.Name, definition.Text, want[i].name, want[i].text)
		}
		if got := hex.EncodeToString(definition.Hash[:]); got != want[i].hash {
			t.Errorf("hash of feature %s = %s, want %s", definition.Name, got, want[i].hash)
		}
	}
}

func TestNewSchema_noFeatures(t *testing.T) {
	schema := newTestSchema(t, vectorPipeline)
	if want := "fc5ad0ef67ca9a1fc2dd308cabfd19b3f6908a758916e635df5bbb3110d53871"; schema.Hash != want || len(schema.Features) != 0 {
		t.Errorf("hash = %s with %d features, want %s with none", schema.Hash, len(schema.Features), want)
	}
}

func TestNewSchema_windowOfAllTime(t *testing.T) {
	schema := newTestSchema(t, withFeatures("      - {name: orders, agg: count, window: all}\n"))
	want := `{"agg":"count","expr":null,"value":null,"on":["*"],"when":null,"window":"all","width":null,"default":0,"transform":null}`
	if got := schema.Features[0].Text; got != want {
		t.Errorf("definition:\n%s\nwant:\n%s", got, want)
	}
}

// Every pair is a base and the same config with one thing written in another
// way.
func TestNewSchema_whatChangesTheHash(t *testing.T) {
	const base = `  - name: user-orders
    entity_type: user
    key: entity
    on: [orders.created, "orders.p*"]
    when: e.amount > 0
    features:
      - {name: sum_1h, agg: sum, value: e.amount, on: [orders.created, orders.paid], when: e.amount > 1, window: 1h, transform: log1p}
      - {name: orders_1h, agg: count, window: 1h}
      - {name: ratio, expr: "div(f.sum_1h, f.orders_1h)"}
`
	cases := []struct {
		name string
		// old is a piece of base, new stands in its place.
		old, new string
		changes  bool
	}{
		// The left column of the table.
		{"feature added", `      - {name: ratio`, "      - {name: age, agg: age}\n      - {name: ratio", true},
		{"feature removed", `      - {name: ratio, expr: "div(f.sum_1h, f.orders_1h)"}` + "\n", "", true},
		{"feature moved", "", "", true},
		{"feature renamed", "name: ratio", "name: share", true},
		{"agg", "agg: count, window: 1h}", "agg: interval_mean, window: 1h}", true},
		{"value", "value: e.amount", "value: e.amount * 1", true},
		{"when of a feature", "when: e.amount > 1", "when: e.amount > 2", true},
		{"when of a feature removed", "when: e.amount > 1, ", "", true},
		{"expr", "div(f.sum_1h, f.orders_1h)", "div(f.sum_1h , f.orders_1h)", true},
		{"default", "agg: count, window: 1h}", "agg: count, window: 1h, default: 1}", true},
		{"transform", ", transform: log1p", "", true},
		{"window", "agg: count, window: 1h}", "agg: count, window: 2h}", true},
		{"width of a bucket", "agg: count, window: 1h}", "agg: count, window: 1h, buckets: 60}", true},
		{"on of a feature", "on: [orders.created, orders.paid]", "on: [orders.created]", true},
		{"key", "key: entity", "key: links.device", true},
		{"entity type", "entity_type: user", "entity_type: shop", true},
		{"on of the pipeline", `on: [orders.created, "orders.p*"]`, "on: [orders.created]", true},
		{"when of the pipeline", "when: e.amount > 0", "when: e.amount > 5", true},

		// The right column.
		{"order of the keys and the form of YAML", `      - {name: orders_1h, agg: count, window: 1h}`, "      - window: 1h\n        agg: \"count\"\n        name: orders_1h", false},
		{"order and repeats in on of a feature", "on: [orders.created, orders.paid]", "on: [orders.paid, orders.created, orders.paid]", false},
		{"order and repeats in on of the pipeline", `on: [orders.created, "orders.p*"]`, `on: ["orders.p*", orders.created, "orders.p*"]`, false},
		{"another form of a duration", "agg: count, window: 1h}", "agg: count, window: 60m}", false},
		{"default written out", "agg: count, window: 1h}", "agg: count, window: 1h, default: 0}", false},
		{"minus zero for the default", "agg: count, window: 1h}", "agg: count, window: 1h, default: -0.0}", false},
		{"key left out", "    key: entity\n", "", false},
		{"buckets that give the same width", "agg: count, window: 1h}", "agg: count, window: 1h, buckets: 12}", false},
		{"score_on", "    features:", "    score_on: [orders.paid]\n    features:", false},
		{"name of the pipeline", "name: user-orders", "name: other", false},
		{"other fields of the pipeline", "    features:", "    history: 5\n    dedup: 7\n    emit: all\n    policy: {mode: advisory}\n    features:", false},
		{"every type written out", "agg: count, window: 1h}", `agg: count, on: ["*"], window: 1h}`, false},
		{"sign of an expression and the spaces around it", "when: e.amount > 0", "when: '=  e.amount > 0 '", false},
	}
	before := newTestSchema(t, base).Hash
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			changed := strings.Replace(base, tc.old, tc.new, 1)
			if tc.name == "feature moved" {
				first := "      - {name: orders_1h, agg: count, window: 1h}\n"
				changed = strings.Replace(base, first, "", 1)
				changed = strings.Replace(changed, "    features:\n", "    features:\n"+first, 1)
			}
			if changed == base {
				t.Fatal("the case changes nothing in the config")
			}
			after := newTestSchema(t, changed).Hash
			if (after != before) != tc.changes {
				t.Errorf("the hash changed: %t, want %t", after != before, tc.changes)
			}
		})
	}
}
