package rule

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"
	"testing"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/model"
	"github.com/MoloF/unifraud/internal/store"
)

const (
	thisSchema  = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
	otherSchema = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
)

// sampled is a pipeline with two features and a label.
func sampled() *model.Pipeline {
	return &model.Pipeline{
		Name: "user-orders", KeyType: "user", Label: "marked", SchemaHash: thisSchema, Features: []string{"amount_1h", "orders_1h"},
		Model: config.Model{Train: config.Train{Reservoir: 100, MaxLabeled: 100}},
	}
}

// snapshot is a row that was made when the entity got its label. The label may have
// changed since.
func snapshot(key string, ms, value int, vector, schema string) (at, text string) {
	return fmt.Sprintf("v/user-orders/l/marked/%d/%012x/%s", value, ms, key),
		fmt.Sprintf(`{"v":1,"time":%d,"key":%q,"label":"marked","value":%d,"vector":%s,"schema_hash":%q}`, ms, key, value, vector, schema)
}

// truth is what the label of an entity says now.
func truth(key string, value int) (at, text string) {
	return "lc/marked/user/" + key, fmt.Sprintf(`{"v":1,"value":%d,"time":1}`, value)
}

// decided are rows of the reservoir, by which nothing is known about the entities.
func decided(schema string, vectors ...string) map[string]string {
	values := map[string]string{
		"vn/user-orders": fmt.Sprintf(`{"v":1,"schema_hash":%q,"reservoir":100,"seen":%d,"labeled":{}}`, schema, len(vectors)),
	}
	for i, vector := range vectors {
		values[fmt.Sprintf("v/user-orders/r/%010d", i+1)] = fmt.Sprintf(`{"v":1,"time":%d,"key":"r-%d","vector":%s}`, i, i, vector)
	}
	return values
}

func fill(t *testing.T, s store.Store, values map[string]string) {
	t.Helper()
	writes := store.NewBatch()
	for key, value := range values {
		writes.Put([]byte(key), []byte(value))
	}
	apply(t, s, writes)
}

func everything(t *testing.T, s store.Store) map[string]string {
	t.Helper()
	found := map[string]string{}
	err := s.Scan(context.Background(), nil, nil, func(key, value []byte) (bool, error) {
		found[string(key)] = string(value)
		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return found
}

// answer is a result as a client reads it.
func answer(t *testing.T, result *BacktestResult) string {
	t.Helper()
	encoded, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	return string(encoded)
}

// labeledSample are eight snapshots, five of entities with the label 1, and four rows of
// the reservoir. Two snapshots more were made with other features.
func labeledSample() map[string]string {
	values := decided(thisSchema, "[500,1]", "[5,1]", "[101,1]", "[100,1]")
	for i, row := range []struct {
		// made is the value the snapshot was made with, and now the one in force.
		made, now    int
		vector, hash string
	}{
		{1, 1, "[200,1]", thisSchema},
		{1, 1, "[300,2]", thisSchema},
		{1, 1, "[50,9]", thisSchema},
		{1, 1, "[100,9]", thisSchema},
		// Two that were corrected later.
		{0, 1, "[400,1]", thisSchema},
		{1, 0, "[250,1]", thisSchema},
		{0, 0, "[10,1]", thisSchema},
		{0, 0, "[20,1]", thisSchema},
		{1, 1, "[900,1]", otherSchema},
		{0, 0, "[900]", otherSchema},
	} {
		key := fmt.Sprintf("u-%d", i)
		at, text := snapshot(key, 1000+i, row.made, row.vector, row.hash)
		values[at] = text
		at, text = truth(key, row.now)
		values[at] = text
	}
	return values
}

// TestBacktest compares the numbers with the ones counted by hand.
func TestBacktest(t *testing.T) {
	const zeros = `"positives":0,"negatives":0,"matched_positives":0,"matched_negatives":0`
	for _, tt := range []struct {
		name, when string
		values     map[string]string
		want       string
	}{
		{
			// Of the five positive rows 200, 300 and 400 match, of the three negative
			// ones 250, and of the reservoir 500 and 101.
			"some of every kind", "f.amount_1h > 100", labeledSample(),
			`{"rows":12,"matched":6,"positives":5,"negatives":3,"matched_positives":3,"matched_negatives":1,"precision":0.75,"recall":0.6,"skipped":2}`,
		},
		{
			"two features", "f.amount_1h > 100 && f.orders_1h >= 2", labeledSample(),
			`{"rows":12,"matched":1,"positives":5,"negatives":3,"matched_positives":1,"matched_negatives":0,"precision":1,"recall":0.2,"skipped":2}`,
		},
		{
			"everything", "true", labeledSample(),
			`{"rows":12,"matched":12,"positives":5,"negatives":3,"matched_positives":5,"matched_negatives":3,"precision":0.625,"recall":1,"skipped":2}`,
		},
		{
			// A share of nothing is not there.
			"nothing", "false", labeledSample(),
			`{"rows":12,"matched":0,"positives":5,"negatives":3,"matched_positives":0,"matched_negatives":0,"recall":0,"skipped":2}`,
		},
		{
			// An event the condition does not evaluate on would not fire the rule.
			"does not evaluate", "[1, 2][int(f.orders_1h)] == 2", labeledSample(),
			`{"rows":12,"matched":9,"positives":5,"negatives":3,"matched_positives":2,"matched_negatives":3,"precision":0.4,"recall":0.4,"skipped":2}`,
		},
		{
			"no labels", "f.amount_1h > 100", decided(thisSchema, "[500,1]", "[5,1]", "[101,1]"),
			`{"rows":3,"matched":2,` + zeros + `,"skipped":0}`,
		},
		{"no sample", "true", nil, `{"rows":0,"matched":0,` + zeros + `,"skipped":0}`},
		// The next decision starts such a reservoir anew: what is in it is no sample.
		{"a reservoir of other features", "true", decided(otherSchema, "[1]", "[2]"), `{"rows":0,"matched":0,` + zeros + `,"skipped":0}`},
		// The rule itself never fires either.
		{"a number", "f.amount_1h + 1", decided(thisSchema, "[500,1]"), `{"rows":1,"matched":0,` + zeros + `,"skipped":0}`},
		{"nil", "nil", decided(thisSchema, "[500,1]"), `{"rows":1,"matched":0,` + zeros + `,"skipped":0}`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			memory := newMemory(t)
			fill(t, memory, tt.values)
			result, err := Backtest(t.Context(), memory, sampled(), tt.when)
			if err != nil {
				t.Fatal(err)
			}
			if got := answer(t, result); got != tt.want {
				t.Errorf("the result is\n%s, want\n%s", got, tt.want)
			}
			// A trial changes nothing.
			if got := everything(t, memory); !maps.Equal(got, tt.values) {
				t.Errorf("the storage has %q, want %q", got, tt.values)
			}
		})
	}
}

// TestBacktest_noLabel tries a rule of a pipeline without a label: the snapshots are not
// its own.
func TestBacktest_noLabel(t *testing.T) {
	memory := newMemory(t)
	fill(t, memory, labeledSample())
	p := sampled()
	p.Label = ""
	result, err := Backtest(t.Context(), memory, p, "true")
	if err != nil || result.Rows != 4 || result.Positives != 0 || result.Precision != nil || result.Recall != nil || result.Skipped != 0 {
		t.Errorf("the result is %+v, error %v", result, err)
	}
}

// TestBacktest_refused has conditions that the sample has nothing for, and ones that do not
// compile at all. The error names what is wrong, and the storage is not even read.
func TestBacktest_refused(t *testing.T) {
	broken := closedStore{t}
	for _, tt := range []struct{ name, when, want string }{
		{"attributes", "e.amount > 100", "unknown name e"},
		{"attributes beside features", "f.amount_1h > 100 && e.amount > 100", "unknown name e"},
		{"hour", "hour < 6", "unknown name hour"},
		{"day", "weekday == 1", "unknown name weekday"},
		{"score", "score > 0.5", "unknown name score"},
		// Without an event type is a function of the language.
		{"type", `type == "orders.created"`, "the sample has only the features"},
		{"entity", `entity == "u-1"`, "unknown name entity"},
		{"links", `links.device == "d-1"`, "unknown name links"},
		{"no such feature", "f.amount_9h > 1", "amount_9h"},
		{"empty", "", "when"},
		{"broken", "f.amount_1h >", "when"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			result, err := Backtest(t.Context(), broken, sampled(), tt.when)
			if err == nil || result != nil || !strings.HasPrefix(err.Error(), "when: ") || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("result %+v, error %v, want %q", result, err, tt.want)
			}
		})
	}
}

// closedStore is a storage that nobody may use.
type closedStore struct{ t *testing.T }

func (s closedStore) fail() error {
	s.t.Error("the storage is used")
	return errors.New("the storage is closed")
}

func (s closedStore) Get(context.Context, []byte) ([]byte, bool, error) { return nil, false, s.fail() }
func (s closedStore) Scan(context.Context, []byte, []byte, func(key, value []byte) (bool, error)) error {
	return s.fail()
}
func (s closedStore) Apply(context.Context, *store.Batch) error { return s.fail() }
func (s closedStore) Sync(context.Context) error                { return s.fail() }
func (s closedStore) Budget() store.Budget                      { return store.Budget{} }
func (s closedStore) Close() error                              { return nil }

// TestBacktest_wrongSample has a sample that cannot be trusted: a snapshot of an entity
// without a label in force, and a row that does not read. The error has the key and not
// the value.
func TestBacktest_wrongSample(t *testing.T) {
	for _, tt := range []struct{ name, key, value, want string }{
		{"snapshot without a label", "lc/marked/user/u-3", "", "lc/marked/user/u-3"},
		{"label is broken", "lc/marked/user/u-3", `{"v":1,"value":7,"time":1,"by":"do-not-show"}`, "lc/marked/user/u-3"},
		{"row is broken", "v/user-orders/r/0000000002", `{"v":1,"key":"do-not-show"`, "v/user-orders/r/0000000002"},
		{"counters are broken", "vn/user-orders", `{"v":1,"schema_hash":"do-not-show"`, "vn/user-orders"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			memory := newMemory(t)
			values := labeledSample()
			if values[tt.key] = tt.value; tt.value == "" {
				delete(values, tt.key)
			}
			fill(t, memory, values)
			result, err := Backtest(t.Context(), memory, sampled(), "true")
			if err == nil || result != nil || !strings.Contains(err.Error(), tt.want) || strings.Contains(err.Error(), "do-not-show") {
				t.Errorf("result %+v, error %v, want one with %s", result, err, tt.want)
			}
		})
	}
}

// TestBacktest_canceled stops with the request that asked for it.
func TestBacktest_canceled(t *testing.T) {
	memory := newMemory(t)
	fill(t, memory, labeledSample())
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if result, err := Backtest(ctx, memory, sampled(), "true"); !errors.Is(err, context.Canceled) || result != nil {
		t.Errorf("result %+v, error %v", result, err)
	}
}
