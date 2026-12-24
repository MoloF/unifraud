package output

import "fmt"

// Case is a case as it was when it opened or closed, in the order of the fields
// of the message. Lists and Features are always there, empty ones too.
type Case struct {
	// ID is what CaseMessageID gives.
	ID       string `json:"id"`
	Kind     string `json:"kind"`
	Pipeline string `json:"pipeline"`
	Entity   Entity `json:"entity"`
	Key      string `json:"key"`
	// Time is when the case opened or closed.
	Time   Time   `json:"time"`
	CaseID string `json:"case_id"`
	// State is "open" or "closed".
	State string `json:"state"`
	// Score is the largest score of the decisions of the case.
	Score float64 `json:"score"`
	// Decisions is how many decisions the case has.
	Decisions int      `json:"decisions"`
	Reasons   []Reason `json:"reasons"`
	// Features are the vector by the names of features. A value that is not a
	// finite number is left out.
	Features map[string]float64 `json:"features"`
	OpenedAt Time               `json:"opened_at"`
	// ClosedAt and Status, the status of the verdict that closed the case,
	// are only there in a closed one.
	ClosedAt *Time  `json:"closed_at,omitempty"`
	Status   string `json:"status,omitempty"`
}

// CaseMessageID returns the stable ID of the message about a case. A case gives
// one message for each of its states.
func CaseMessageID(c *Case) string {
	return messageID(KindCase, c.Pipeline, c.Key, c.CaseID+"/"+c.State, c.Time)
}

// Append adds the message to dst: one line of JSON without a line break at the
// end. An error means the case has no form in JSON.
func (c *Case) Append(dst []byte) ([]byte, error) {
	message := *c
	message.Reasons = listed(message.Reasons)
	message.Features = finite(message.Features)
	line, err := appendLine(dst, &message)
	if err != nil {
		return nil, fmt.Errorf("encode the message about case %s: %w", c.CaseID, err)
	}
	return line, nil
}
