package output

import (
	"math"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/event"
)

func number(value float64) *float64 { return &value }

var verdictTime = time.Date(2026, 3, 14, 10, 2, 11, 0, time.UTC)

func decisionWithModels() Decision {
	d := full()
	d.Level, d.Mode = event.LevelAct, event.ModeActive
	d.Rules = []string{"many-orders"}
	d.Reasons = []Reason{
		{Kind: ReasonRule, Name: "many-orders", Text: "10 orders", Weight: 0.375},
		{Kind: ReasonFeature, Name: "orders_1h", Text: "orders_1h is above its typical range", Value: number(12), Bound: number(4), Weight: 0.3125},
		{Kind: ReasonFeature, Name: "idle_days", Text: "idle_days is below its typical range", Value: number(0), Bound: number(0), Weight: 0.3125},
	}
	d.Models = []Model{
		{Version: "v7", Algo: "iforest", Role: "champion", Score: number(0.9993), RawScore: number(0.712)},
		{Version: "v8", Algo: "gbdt", Role: "challenger", Score: number(0), RawScore: number(0)},
		{Version: "v9", Algo: "gbdt", Role: "challenger", Error: "timeout"},
	}
	d.Features = map[string]float64{"orders_1h": 12, "idle_days": 0}
	d.SchemaHash = strings.Repeat("0", 64)
	d.CaseID = ""
	d.ID = DecisionID(&d)
	return d
}

func openCase() Case {
	c := Case{
		Kind:      KindCase,
		Pipeline:  "user-orders",
		Entity:    Entity{Type: "user", ID: "u-42"},
		Key:       "u-42",
		Time:      Time{at},
		CaseID:    "c-000184",
		State:     "open",
		Score:     0.9993,
		Decisions: 1,
		Reasons:   []Reason{{Kind: ReasonRule, Name: "many-orders", Text: "10 < orders & more", Weight: 1}},
		Features:  map[string]float64{"orders_1h": 12, "ratio": math.NaN()},
		OpenedAt:  Time{at},
	}
	c.ID = CaseMessageID(&c)
	return c
}

func closedCase() Case {
	c := openCase()
	c.Time, c.State, c.Status = Time{verdictTime}, "closed", "dismissed"
	c.ClosedAt = &Time{verdictTime}
	c.Score, c.Decisions, c.Reasons, c.Features = 0, 3, nil, nil
	c.ID = CaseMessageID(&c)
	return c
}

func verdict() Verdict {
	v := Verdict{
		Kind:     KindVerdict,
		Pipeline: "user-orders",
		Entity:   Entity{Type: "user", ID: "u-42"},
		Key:      "u-42",
		Time:     Time{verdictTime},
		CaseID:   "c-000184",
		Status:   "confirmed",
		Action:   "hold",
		Score:    0.9993,
		By:       "admin",
		Note:     "Seven orders <in a minute> & more.",
		Reasons: []Reason{
			{Kind: ReasonRule, Name: "many-orders", Text: "10 orders", Weight: 0.5},
			{Kind: ReasonFeature, Name: "orders_1h", Text: "orders_1h is above its typical range", Value: number(12), Bound: number(4), Weight: 0.5},
		},
	}
	v.ID = VerdictMessageID(&v)
	return v
}

func autoVerdict() Verdict {
	v := verdict()
	v.Status, v.Action, v.By, v.Note, v.Score, v.Reasons = "auto", "", "", "", 0, nil
	v.ID = VerdictMessageID(&v)
	return v
}

// A message of every kind is compared with a file byte by byte: the order and
// the names of the fields, the lists that stay when they are empty and the
// fields that do not stay when they have no value. A score of 0 is a value.
func TestMessages_golden(t *testing.T) {
	plain, none, models := full(), smallest(), decisionWithModels()
	opened, closed := openCase(), closedCase()
	byAdmin, auto := verdict(), autoVerdict()
	for _, tc := range []struct {
		file    string
		message interface {
			Append(dst []byte) ([]byte, error)
		}
	}{
		{"decision.json", &plain},
		{"decision_none.json", &none},
		{"decision_models.json", &models},
		{"case_open.json", &opened},
		{"case_closed.json", &closed},
		{"verdict.json", &byAdmin},
		{"verdict_auto.json", &auto},
	} {
		t.Run(tc.file, func(t *testing.T) {
			want, err := os.ReadFile("testdata/" + tc.file)
			if err != nil {
				t.Fatal(err)
			}
			got, err := tc.message.Append([]byte("before "))
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != "before "+string(want) {
				t.Errorf("the message is\n%s\nwant\n%s", got, want)
			}
		})
	}
}

// The vectors of the spec.
func TestMessageID_vectors(t *testing.T) {
	withdrawal := Decision{
		Pipeline: "payments", Key: "a-10482", Time: Time{at},
		Route: "withdrawal-requested", EventID: "payments.withdrawal/3/881204",
	}
	session := Decision{
		Pipeline: "churn", Key: "u-7731", Time: Time{time.Date(2026, 5, 2, 18, 40, 7, 0, time.UTC)},
		Route: "session-ended", EventID: "app.sessions/0/5512087",
	}
	confirmed := Verdict{Pipeline: "payments", Key: "a-10482", Time: Time{verdictTime}, CaseID: "c-000184", Status: "confirmed"}
	for got, want := range map[string]string{
		DecisionID(&withdrawal):      "019cebab87c0-71542ad64863b1a070bac175e844134d",
		DecisionID(&session):         "019de9fda358-2a1033573486258a32810bdd165bbd06",
		VerdictMessageID(&confirmed): "019cebcbd8b8-94b031c8a02ac40d37222416aaec9a7e",
	} {
		if got != want {
			t.Errorf("ID = %s, want %s", got, want)
		}
	}
}

// Messages about one case and one moment differ in their IDs by the kind and by
// what the case became.
func TestMessageID_case(t *testing.T) {
	opened, closed := openCase(), openCase()
	closed.State = "closed"
	confirmed, dismissed := verdict(), verdict()
	dismissed.Status = "dismissed"
	other := openCase()
	other.CaseID = "c-000185"
	seen := make(map[string]string)
	for name, id := range map[string]string{
		"open case": CaseMessageID(&opened), "closed case": CaseMessageID(&closed), "another case": CaseMessageID(&other),
		"confirmed": VerdictMessageID(&confirmed), "dismissed": VerdictMessageID(&dismissed),
	} {
		if taken, ok := seen[id]; ok {
			t.Errorf("the messages %q and %q have one ID", name, taken)
		}
		seen[id] = name
	}
	// The snapshot does not change the ID.
	again := openCase()
	again.Score, again.Decisions, again.Reasons, again.Features = 0, 9, nil, nil
	if CaseMessageID(&again) != CaseMessageID(&opened) {
		t.Error("the ID of a case depends on more than the time, the pipeline, the key, the case and the state")
	}
}
