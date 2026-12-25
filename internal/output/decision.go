package output

import (
	"fmt"

	"github.com/MoloF/unifraud/internal/event"
)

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
	// Models are the champion and the challengers.
	Models []Model `json:"models"`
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

// Model is what a model said about the event: both scores, or the kind of its
// failure and no scores.
type Model struct {
	Version string `json:"version"`
	Algo    string `json:"algo"`
	Role    string `json:"role"`
	// Score is calibrated, RawScore is what the model itself gave.
	Score    *float64 `json:"score,omitempty"`
	RawScore *float64 `json:"raw_score,omitempty"`
	Error    string   `json:"error,omitempty"`
}

// DecisionID returns the stable ID of a decision. The route is in it because by
// default the ID of an event is one for all the routes of a record. A decision
// that no event has led to has an empty source.
func DecisionID(d *Decision) string {
	source := ""
	if d.Route != "" || d.EventID != "" {
		source = d.Route + "/" + d.EventID
	}
	return messageID(KindDecision, d.Pipeline, d.Key, source, d.Time)
}

// Append adds the message to dst: one line of JSON without a line break at the
// end. An error means the decision has no form in JSON.
func (d *Decision) Append(dst []byte) ([]byte, error) {
	message := *d
	message.Rules = listed(message.Rules)
	message.Reasons = listed(message.Reasons)
	message.Models = listed(message.Models)
	message.Features = finite(message.Features)
	line, err := appendLine(dst, &message)
	if err != nil {
		return nil, fmt.Errorf("encode decision %s: %w", d.ID, err)
	}
	return line, nil
}
