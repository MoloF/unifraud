package engine

import (
	"bytes"
	"context"
	"fmt"
	"slices"

	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/exprx"
	"github.com/MoloF/unifraud/internal/output"
	"github.com/MoloF/unifraud/internal/rule"
	"github.com/MoloF/unifraud/internal/store"
)

// verdict is what follows from the rules that fired on an event and from the
// policy.
type verdict struct {
	score    float64
	level    event.Level
	rawLevel event.Level
	action   string
}

// decide brings the rules that fired, in the order of execution, to one score,
// a level and an action.
func decide(p *policy, fired []*rule.Rule) verdict {
	var v verdict
	for _, r := range fired {
		v.score = max(v.score, scoreOf(p, r))
	}
	v.rawLevel = p.rawLevel(v.score, fired)
	v.level = p.cap(v.rawLevel)
	if v.level != event.LevelNone {
		v.action = actionOf(p, fired)
	}
	return v
}

// scoreOf is the score a rule that fired gives. Without one of its own the
// level of the rule gives it, such that it passes the threshold of that level.
func scoreOf(p *policy, r *rule.Rule) float64 {
	switch {
	case r.Score != nil:
		return *r.Score
	case r.Level == event.LevelAct:
		return 1
	}
	return p.flagAt
}

// actionOf is the action of the rule of the highest level that names one, the
// first of them within a level, and without such a rule the action of the
// policy.
func actionOf(p *policy, fired []*rule.Rule) string {
	for _, level := range []event.Level{event.LevelAct, event.LevelFlag} {
		for _, r := range fired {
			if r.Level == level && r.Action != "" {
				return r.Action
			}
		}
	}
	return p.action
}

// scratch are the buffers of a worker that decides.
type scratch struct {
	features map[string]float64
	fired    []*rule.Rule
	failed   []*rule.Rule
}

// decide runs the rules of the pipeline on an event that is applied and gives
// the job its decision. vector is valid only during the call.
func (s *scratch) decide(j *job, vector []float64) {
	p := j.pipeline
	s.fired, s.failed = s.fired[:0], s.failed[:0]
	if p.rules.Len() > 0 {
		p.nameFeatures(s.features, vector)
		// No model gives a score yet, so the score in a rule is 0.
		vars := exprx.RuleVars{EventVars: exprx.VarsOfEvent(*j.event), F: s.features}
		s.fired, s.failed = p.rules.Fire(&vars, s.fired, s.failed)
	}
	for _, r := range s.failed {
		j.failedRules = append(j.failedRules, r.Name)
	}
	j.decided, j.verdict = true, decide(&p.policy, s.fired)
	if j.hasMessage() {
		j.vector, j.fired = slices.Clone(vector), slices.Clone(s.fired)
	}
}

// nameFeatures fills a map with the values of a vector by the names of the
// features.
func (p *pipeline) nameFeatures(into map[string]float64, vector []float64) {
	clear(into)
	for place, name := range p.features {
		into[name] = vector[place]
	}
}

// messages makes the messages of the decisions of a batch, one at a time.
type messages struct {
	features map[string]float64
	line     []byte
}

func newMessages() *messages {
	return &messages{features: make(map[string]float64)}
}

// encode returns the message of a decision and the ID of it.
func (m *messages) encode(j *job) (id string, message []byte, err error) {
	p := j.pipeline
	p.nameFeatures(m.features, j.vector)
	d := output.Decision{
		Kind:         output.KindDecision,
		Pipeline:     p.file.Name,
		Entity:       output.Entity{Type: j.event.Entity.Type, ID: j.event.Entity.ID},
		Key:          j.key,
		Time:         output.Time{Time: j.event.Time},
		EventID:      j.event.ID,
		EventType:    j.event.Type,
		Score:        j.verdict.score,
		Level:        j.verdict.level,
		RawLevel:     j.verdict.rawLevel,
		Mode:         p.policy.mode,
		Action:       j.verdict.action,
		Features:     m.features,
		RulesVersion: p.rulesVersion,
		SchemaHash:   p.schemaHash,
		Route:        j.event.Route,
	}
	d.ID = output.DecisionID(&d)
	// A rule that fired gives at least the raw level flag, so a decision
	// without one has no rules and no reasons.
	for _, r := range j.fired {
		d.Rules = append(d.Rules, r.Name)
		text := r.Reason
		if text == "" {
			text = r.Name
		}
		// Every rule is as strong as another, and the weights give 1.
		d.Reasons = append(d.Reasons, output.Reason{Kind: output.ReasonRule, Name: r.Name, Text: text, Weight: 1 / float64(len(j.fired))})
	}
	line, err := d.Append(m.line[:0])
	if err != nil {
		return "", nil, err
	}
	m.line = line
	// The buffer has room to spare, and a message is held for long.
	return d.ID, bytes.Clone(line), nil
}

func decisionKey(pipeline, id string) []byte {
	return store.Key(store.PrefixDecision, pipeline, id)
}

// decisionIndexKey is the key that finds a decision by the key of the
// pipeline. Its value is empty.
func decisionIndexKey(pipeline, key, id string) []byte {
	return store.Key(store.PrefixDecisionIndex, pipeline, key, id)
}

// ReadDecision returns a decision by its ID, and false when there is none: the
// raw level of it was none, or its time in the storage is over.
func ReadDecision(ctx context.Context, s store.Store, pipeline, id string) (output.Decision, bool, error) {
	key := decisionKey(pipeline, id)
	encoded, found, err := s.Get(ctx, key)
	if err != nil {
		return output.Decision{}, false, fmt.Errorf("read %s: %w", key, err)
	}
	if !found {
		return output.Decision{}, false, nil
	}
	var d output.Decision
	if err := store.DecodeJSON(encoded, &d); err != nil {
		return output.Decision{}, false, fmt.Errorf("read %s: %w", key, err)
	}
	return d, true, nil
}
