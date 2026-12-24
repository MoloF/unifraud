package output

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"time"

	"github.com/MoloF/unifraud/internal/event"
)

// KindDecision is the kind of the message about a decision.
const KindDecision = "decision"

// ReasonRule is the kind of a reason that is a rule that fired.
const ReasonRule = "rule"

// Decision is what a pipeline decided on an event, in the order of the fields
// of the message. A string without a value is left out of the message; lists
// and Features are always there, empty ones too.
type Decision struct {
	// ID is what DecisionID gives.
	ID       string `json:"id"`
	Kind     string `json:"kind"`
	Pipeline string `json:"pipeline"`
	Entity   Entity `json:"entity"`
	// Key is the key of the state of the pipeline.
	Key string `json:"key"`
	// Time is the time of the event.
	Time      Time        `json:"time"`
	EventID   string      `json:"event_id,omitempty"`
	EventType string      `json:"event_type,omitempty"`
	Score     float64     `json:"score"`
	Level     event.Level `json:"level"`
	// RawLevel is the level before the mode capped it.
	RawLevel event.Level `json:"raw_level"`
	Mode     event.Mode  `json:"mode"`
	Action   string      `json:"action,omitempty"`
	// Rules are the names of the rules that fired, in the order of
	// execution.
	Rules   []string `json:"rules"`
	Reasons []Reason `json:"reasons"`
	// Models is always empty: no model gives a score yet.
	Models []struct{} `json:"models"`
	// Features are the vector by the names of features. A value that is not a
	// finite number is left out.
	Features     map[string]float64 `json:"features"`
	RulesVersion int64              `json:"rules_version"`
	SchemaHash   string             `json:"schema_hash"`
	CaseID       string             `json:"case_id,omitempty"`

	// Route is the name of the route that gave the event. It is a part of
	// the ID and not of the message.
	Route string `json:"-"`
}

// Entity is an entity in a message.
type Entity struct {
	Type string `json:"type"`
	ID   string `json:"id"`
}

// Reason is why a decision has its level.
type Reason struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
	// Text is for a person.
	Text string `json:"text"`
	// Weight is the part of the reason among the reasons of the decision:
	// together they give 1.
	Weight float64 `json:"weight"`
}

// Time is a moment in a message: RFC 3339 in UTC with milliseconds.
type Time struct {
	time.Time
}

// MarshalJSON writes the moment. Unlike the method of time.Time it always writes
// three digits of a fraction and never fails: event.CheckYear has seen the time
// of an event before.
func (t Time) MarshalJSON() ([]byte, error) {
	return []byte(`"` + t.UTC().Format(event.TimeLayout) + `"`), nil
}

// UnmarshalJSON reads what MarshalJSON writes.
func (t *Time) UnmarshalJSON(text []byte) error {
	moment, err := time.Parse(`"`+event.TimeLayout+`"`, string(text))
	if err != nil {
		// The error of time.Parse cites the text.
		return &json.UnmarshalTypeError{Value: "text", Field: "time"}
	}
	t.Time = moment.UTC()
	return nil
}

// DecisionID returns the stable ID of a decision: the time of the event, so
// that IDs go in the order of time, and a hash of what tells one decision from
// another. The route is in it because by default the ID of an event is one for
// all the routes of a record.
//
// Both parts depend on the decision alone, so an event that is processed again
// gives the same ID. A time before 1970 has no place in twelve digits and is
// written as zeros: the hash still tells such decisions apart, their order is
// lost.
func DecisionID(d *Decision) string {
	hashed := sha256.New()
	// Write of a hash never fails.
	_, _ = hashed.Write([]byte(KindDecision + "\x00" + d.Pipeline + "\x00" + d.Key + "\x00" + d.Route + "/" + d.EventID))
	sum := hashed.Sum(nil)
	return fmt.Sprintf("%012x-%s", max(d.Time.UnixMilli(), 0), hex.EncodeToString(sum[:16]))
}

// Append adds the message to dst: one line of JSON without a line break at the
// end. An error means the decision has no form in JSON.
func (d *Decision) Append(dst []byte) ([]byte, error) {
	message := *d
	// nil would be written as null.
	if message.Rules == nil {
		message.Rules = []string{}
	}
	if message.Reasons == nil {
		message.Reasons = []Reason{}
	}
	if message.Models == nil {
		message.Models = []struct{}{}
	}
	message.Features = finite(message.Features)

	line := bytes.NewBuffer(dst)
	encoder := json.NewEncoder(line)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(&message); err != nil {
		return nil, fmt.Errorf("encode decision %s: %w", d.ID, err)
	}
	return bytes.TrimSuffix(line.Bytes(), []byte("\n")), nil
}

// finite returns the features without the values JSON has no form for.
func finite(features map[string]float64) map[string]float64 {
	if features == nil {
		return map[string]float64{}
	}
	whole := true
	for _, value := range features {
		whole = whole && !math.IsNaN(value) && !math.IsInf(value, 0)
	}
	if whole {
		return features
	}
	kept := make(map[string]float64, len(features))
	for name, value := range features {
		if !math.IsNaN(value) && !math.IsInf(value, 0) {
			kept[name] = value
		}
	}
	return kept
}
