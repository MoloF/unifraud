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

// The kinds of messages.
const (
	KindDecision = "decision"
	KindCase     = "case"
	KindVerdict  = "verdict"
)

// Entity is an entity in a message.
type Entity struct {
	Type string `json:"type"`
	ID   string `json:"id"`
}

// The kinds of reasons.
const (
	// ReasonRule is a rule that fired.
	ReasonRule = "rule"
	// ReasonFeature is a feature out of its typical range.
	ReasonFeature = "feature"
)

// Reason is why a decision has its level.
type Reason struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
	// Text is for a person.
	Text string `json:"text"`
	// Value is the value of a feature and Bound the typical one it is beyond.
	// Both are nil for a rule: no number is not the number 0.
	Value *float64 `json:"value,omitempty"`
	Bound *float64 `json:"bound,omitempty"`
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

// messageID returns the stable ID of a message: its time, so that IDs go in the
// order of time, and a hash of what tells one message from another. source is
// what the message is about, in the terms of its kind.
//
// Both parts depend on the message alone, so what is processed again gives the
// same ID. A time before 1970 has no place in twelve digits and is written as
// zeros: the hash still tells such messages apart, their order is lost.
func messageID(kind, pipeline, key, source string, at Time) string {
	hashed := sha256.New()
	// Write of a hash never fails.
	_, _ = hashed.Write([]byte(kind + "\x00" + pipeline + "\x00" + key + "\x00" + source))
	sum := hashed.Sum(nil)
	return fmt.Sprintf("%012x-%s", max(at.UnixMilli(), 0), hex.EncodeToString(sum[:16]))
}

// appendLine adds a message to dst: one line of JSON without a line break at the
// end.
func appendLine(dst []byte, message any) ([]byte, error) {
	line := bytes.NewBuffer(dst)
	encoder := json.NewEncoder(line)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(message); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(line.Bytes(), []byte("\n")), nil
}

// listed returns a list that is there also when it is empty: nil would be
// written as null.
func listed[T any](items []T) []T {
	if items == nil {
		return []T{}
	}
	return items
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
