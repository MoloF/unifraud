package engine

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/model"
	"github.com/MoloF/unifraud/internal/output"
	"github.com/MoloF/unifraud/internal/store"
)

// textOf is a reason in one line: its kind, name, value and bound, and its weight.
func textOf(r output.Reason) string {
	text := r.Kind + " " + r.Name
	if r.Value != nil {
		text += fmt.Sprintf(" %v", *r.Value)
	}
	if r.Bound != nil {
		text += fmt.Sprintf("/%v", *r.Bound)
	}
	return text + fmt.Sprintf(" %.4f", r.Weight)
}

func textsOf(reasons []output.Reason) []string {
	texts := make([]string, len(reasons))
	for i, r := range reasons {
		texts[i] = textOf(r)
	}
	return texts
}

// TestEngine_featureReasons has a champion that knows what is usual and a decision it alone
// makes: the features out of their ranges are the reasons.
func TestEngine_featureReasons(t *testing.T) {
	const policy = "    policy: {mode: active, flag_at: 0.9, act_at: 0.99}\n"
	usual := [][3]float64{{10, 20, 40}, {2, 4, 6}}
	above := "amount_1h is above its typical range"
	below := "orders_1h is below its typical range"
	for _, tt := range []struct {
		name   string
		rules  string
		usual  [][3]float64
		amount float64
		want   []string
		texts  []string
	}{
		// The deviations are (100 - 20) / 20 = 4 and (4 - 1) / 2 = 1.5, the strengths
		// 3/4 and 1/3.
		{"above and below", "", usual, 100, []string{"feature amount_1h 100/40 0.6923", "feature orders_1h 1/2 0.3077"}, []string{above, below}},
		{"with a rule", "    rules: [{name: big, when: e.amount > 5, reason: a big order}]\n", usual, 100,
			[]string{"rule big 0.4800", "feature amount_1h 100/40 0.3600", "feature orders_1h 1/2 0.1600"}, []string{"a big order", above, below}},
		// 5 is 1.5 below the median, as the other feature is.
		{"equal deviations go by the schema", "", usual, 5, []string{"feature amount_1h 5/10 0.5000", "feature orders_1h 1/2 0.5000"},
			[]string{"amount_1h is below its typical range", below}},
		{"a feature that did not vary", "", [][3]float64{{10, 20, 40}, {3, 3, 3}}, 100,
			[]string{"feature orders_1h 1/3 0.5714", "feature amount_1h 100/40 0.4286"}, []string{below, above}},
		{"on the bounds", "", [][3]float64{{10, 20, 100}, {1, 4, 6}}, 100, []string{}, []string{}},
		{"the bundle does not say", "    rules: [{name: big, when: e.amount > 5}]\n", nil, 100, []string{"rule big 1.0000"}, []string{"big"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			storage := newMemory(t, store.Budget{})
			r := run(t, newEngine(t, loadConfig(t, modelConfig(onRequest, tt.rules, policy)), storage, nil))
			r.upload(modelFile{version: "v1", border: 1, low: 0.1, high: 0.95, usual: tt.usual})
			if status, _, err := post(serve(t, r.engine), "t", anEvent(1, tt.amount)); err != nil || status != 200 {
				t.Fatalf("answer %d, error %v", status, err)
			}
			r.stop()
			d := decisionsBy(t, storage)["o1"]
			if got := textsOf(d.Reasons); !slices.Equal(got, tt.want) {
				t.Errorf("the reasons are\n%s, want\n%s", strings.Join(got, "\n"), strings.Join(tt.want, "\n"))
			}
			for i, text := range tt.texts {
				if i < len(d.Reasons) && d.Reasons[i].Text != text {
					t.Errorf("the text of the reason %d is %q, want %q", i, d.Reasons[i].Text, text)
				}
			}
		})
	}
}

// TestEngine_noFeatureReasons has decisions that name no features: the champion has given no
// score, or the level is none.
func TestEngine_noFeatureReasons(t *testing.T) {
	storage := newMemory(t, store.Budget{})
	rules := "    rules: [{name: big, when: e.amount > 50}]\n    policy: {mode: active, flag_at: 0.9}\n"
	r := run(t, newEngine(t, loadConfig(t, modelConfig(onRequest, rules)), storage, nil))
	// The service is not there: its bundle is good, and every call of it fails.
	service, _ := newScoring(t, answerOf(1))
	r.register("v1", withUsual(t, remoteFile(t, described(r.engine), "v1", service.URL, 1)))
	service.Close()
	// The challenger knows what is usual and gives a score, and is not asked for reasons.
	r.upload(modelFile{version: "v2", border: 1, low: 0.1, high: 0.95, usual: [][3]float64{{1, 2, 3}, {5, 6, 7}}})
	server := serve(t, r.engine)
	for i, amount := range []float64{100, 10} {
		if status, _, err := post(server, "t?sync=1", anEvent(i, amount)); err != nil || status != 200 {
			t.Fatalf("answer %d, error %v", status, err)
		}
	}
	r.stop()
	stored := decisionsBy(t, storage)
	if len(stored) != 1 || !slices.Equal(textsOf(stored["o0"].Reasons), []string{"rule big 1.0000"}) {
		t.Errorf("the decisions are %+v, want one with the reason big alone", stored)
	}
}

// TestEngine_noReasonsAtLevelNone has a champion that finds nothing wrong with an event whose
// features are out of their ranges: there is nothing to explain.
func TestEngine_noReasonsAtLevelNone(t *testing.T) {
	storage := newMemory(t, store.Budget{})
	r := run(t, newEngine(t, loadConfig(t, modelConfig(onRequest)), storage, nil))
	r.upload(modelFile{version: "v1", border: 1, low: 0.1, high: 0.2, usual: [][3]float64{{1, 2, 3}, {5, 6, 7}}})
	_, text, err := post(serve(t, r.engine), "t?sync=1", anEvent(1, 100))
	var reply syncReply
	if err := errors.Join(err, json.Unmarshal([]byte(text), &reply)); err != nil || len(reply.Decisions) != 1 {
		t.Fatalf("answer %s, error %v", text, err)
	}
	if d := reply.Decisions[0]; d.RawLevel != event.LevelNone || d.Score != 0.2 || len(d.Reasons) != 0 {
		t.Errorf("the decision is %+v", d)
	}
	r.stop()
}

func TestFindUnusual(t *testing.T) {
	inf := math.Inf(1)
	same := func(count int, r model.Range) []model.Range { return slices.Repeat([]model.Range{r}, count) }
	usual := model.Range{P01: 10, P50: 20, P99: 40}
	for _, tt := range []struct {
		name    string
		vector  []float64
		typical []model.Range
		// want has the places and the deviations.
		want []unusual
	}{
		{"nothing is known", []float64{1, 2}, nil, nil},
		{"inside", []float64{10, 20, 40}, same(3, usual), nil},
		{"five of seven, the farthest first", []float64{60, 100, 0, 80, 5, 41, 220}, same(7, usual),
			[]unusual{{6, 40, 10}, {1, 40, 4}, {3, 40, 3}, {0, 40, 2}, {2, 10, 2}}},
		{"no change on the side of the value", []float64{21, 19}, same(2, model.Range{P01: 20, P50: 20, P99: 20}), []unusual{{0, 20, inf}, {1, 20, inf}}},
		{"no change on the other side", []float64{60}, []model.Range{{P01: 20, P50: 20, P99: 40}}, []unusual{{0, 40, 2}}},
		{"not a finite number", []float64{math.NaN(), inf, -inf, 60}, same(4, usual), []unusual{{3, 40, 2}}},
		{"the greatest numbers", []float64{math.MaxFloat64}, []model.Range{{P01: -math.MaxFloat64, P50: -math.MaxFloat64, P99: 0}}, []unusual{{0, 0, 2}}},
		{"the difference is too small to divide by", []float64{1}, []model.Range{{P01: 0, P50: 0, P99: math.SmallestNonzeroFloat64}}, []unusual{{0, math.SmallestNonzeroFloat64, inf}}},
		{"half of the difference is no number any more", []float64{math.SmallestNonzeroFloat64}, []model.Range{{}}, []unusual{{0, 0, inf}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := findUnusual(nil, tt.vector, tt.typical); !slices.Equal(got, tt.want) {
				t.Errorf("the unusual features are %+v, want %+v", got, tt.want)
			}
		})
	}
}

// TestReasonsOf_weights has any vectors and any ranges, and values a hair over their bound
// among them: the weights always give 1, and a reason has a weight above 0.
func TestReasonsOf_weights(t *testing.T) {
	random := rand.New(rand.NewPCG(3, 0))
	anyNumber := func() float64 { return (random.Float64() - 0.5) * math.Pow(10, float64(random.IntN(616)-308)) }
	features := []string{"a", "b", "c", "d", "e", "f", "g", "h"}
	explained := 0
	for range 20_000 {
		vector, typical := make([]float64, len(features)), make([]model.Range, len(features))
		for i := range vector {
			bounds := []float64{anyNumber(), anyNumber(), anyNumber()}
			slices.Sort(bounds)
			typical[i] = model.Range{P01: bounds[0], P50: bounds[1], P99: bounds[2]}
			switch random.IntN(4) {
			case 0:
				vector[i] = math.Nextafter(bounds[2], math.Inf(1))
			case 1:
				vector[i] = math.Nextafter(bounds[0], math.Inf(-1))
			case 2:
				vector[i] = anyNumber()
			default:
				vector[i] = bounds[1]
			}
		}
		reasons := weigh(nil, features, vector, findUnusual(nil, vector, typical))
		if len(reasons) == 0 {
			continue
		}
		explained++
		sum := 0.0
		for _, r := range reasons {
			if !(r.Weight > 0) || r.Weight > 1 || *r.Value == *r.Bound {
				t.Fatalf("the reason %s of %v by %v", textOf(r), vector, typical)
			}
			sum += r.Weight
		}
		if math.Abs(sum-1) > 1e-9 || len(reasons) > maxFeatureReasons {
			t.Fatalf("%d reasons with the weights of %v in all", len(reasons), sum)
		}
	}
	if explained < 10_000 {
		t.Errorf("%d vectors have reasons; the test checks too little", explained)
	}
}
