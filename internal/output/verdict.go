package output

import "fmt"

// Verdict is what an administrator or the engine itself said about a case, in
// the order of the fields of the message. A string without a value is left out
// of the message; Reasons are always there, empty ones too.
type Verdict struct {
	// ID is what VerdictMessageID gives.
	ID       string `json:"id"`
	Kind     string `json:"kind"`
	Pipeline string `json:"pipeline"`
	Entity   Entity `json:"entity"`
	Key      string `json:"key"`
	// Time is the time of the verdict.
	Time   Time   `json:"time"`
	CaseID string `json:"case_id"`
	// Status is "confirmed", "dismissed" or "auto".
	Status string `json:"status"`
	Action string `json:"action,omitempty"`
	// Score is the largest score of the case.
	Score float64 `json:"score"`
	// By is who gave the verdict; the engine itself has no name.
	By   string `json:"by,omitempty"`
	Note string `json:"note,omitempty"`
	// Reasons are the reasons of the case.
	Reasons []Reason `json:"reasons"`
}

// VerdictMessageID returns the stable ID of the message about a verdict.
func VerdictMessageID(v *Verdict) string {
	return messageID(KindVerdict, v.Pipeline, v.Key, v.CaseID+"/"+v.Status, v.Time)
}

// Append adds the message to dst: one line of JSON without a line break at the
// end. An error means the verdict has no form in JSON.
func (v *Verdict) Append(dst []byte) ([]byte, error) {
	message := *v
	message.Reasons = listed(message.Reasons)
	line, err := appendLine(dst, &message)
	if err != nil {
		return nil, fmt.Errorf("encode the message about the verdict on case %s: %w", v.CaseID, err)
	}
	return line, nil
}
