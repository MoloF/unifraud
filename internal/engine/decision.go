package engine

import (
	"bytes"
	"context"
	"fmt"
	"slices"

	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/exprx"
	"github.com/MoloF/unifraud/internal/model"
	"github.com/MoloF/unifraud/internal/output"
	"github.com/MoloF/unifraud/internal/rule"
	"github.com/MoloF/unifraud/internal/store"
)

// verdict is what follows from the score of the champion, from the rules that fired on
// an event and from the policy.
type verdict struct {
	score    float64
	level    event.Level
	rawLevel event.Level
	action   string
}

// decide brings the score of the champion, 0 when it has given none, and the rules that
// fired, in the order of execution, to one score, a level and an action.
func decide(p *policy, champion float64, fired []*rule.Rule) verdict {
	v := verdict{score: champion}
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
	// vectors and scores stay with the decisions until the merge.
	vectors slab[float64]
	scores  slab[model.Scored]
}

// maxSlab is how many values a slab holds at most, unless more are asked for at once.
const maxSlab = 4096

// slab hands out short lists that lie in one block, so that a list costs no allocation
// of its own. The first block is small: a batch may be of one record.
type slab[T any] struct {
	free []T
	// size is the length of the last block.
	size int
}

func (s *slab[T]) take(length int) []T {
	if length > len(s.free) {
		s.size = max(length, min(2*s.size, maxSlab))
		s.free = make([]T, s.size)
	}
	taken := s.free[:length:length]
	s.free = s.free[length:]
	return taken
}

// score asks the champion and the challengers about the vector of a job. The loop alone
// changes what a pipeline scores by, and never while the workers run: a batch has one set.
func (s *scratch) score(ctx context.Context, j *job, vector []float64) {
	j.set = j.pipeline.models.Set()
	j.scores = s.scores.take(len(j.set.Members))
	for i := range j.scores {
		j.scores[i] = j.set.Members[i].Score(ctx, vector)
	}
}

// decide runs the rules of the pipeline on an event that is applied and gives
// the job its decision, together with the scores it has. vector is valid only during
// the call.
func (s *scratch) decide(j *job, vector []float64) {
	p := j.pipeline
	score := 0.0
	if champion := j.champion(); champion >= 0 {
		score = j.scores[champion].Calibrated
	}
	s.fired, s.failed = s.fired[:0], s.failed[:0]
	if p.rules.Len() > 0 {
		p.nameFeatures(s.features, vector)
		vars := exprx.RuleVars{EventVars: exprx.VarsOfEvent(*j.event), F: s.features, Score: score}
		s.fired, s.failed = p.rules.Fire(&vars, s.fired, s.failed)
	}
	for _, r := range s.failed {
		j.failedRules = append(j.failedRules, r.Name)
	}
	j.decided, j.verdict = true, decide(&p.policy, score, s.fired)
	j.vector = s.vectors.take(len(vector))
	copy(j.vector, vector)
	if j.hasMessage() {
		j.fired = slices.Clone(s.fired)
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
	unusual  []unusual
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
	for i := range j.scores {
		d.Models = append(d.Models, modelOf(&j.set.Members[i], &j.scores[i]))
	}
	for _, r := range j.fired {
		d.Rules = append(d.Rules, r.Name)
	}
	if j.verdict.rawLevel != event.LevelNone {
		d.Reasons = m.reasonsOf(j)
	}
	line, err := d.Append(m.line[:0])
	if err != nil {
		return "", nil, err
	}
	m.line = line
	// The buffer has room to spare, and a message is held for long.
	return d.ID, bytes.Clone(line), nil
}

func modelOf(member *model.Member, scored *model.Scored) output.Model {
	said := output.Model{Version: member.Version, Algo: member.Algo, Role: member.Role, Error: scored.Failure}
	if scored.Failure == "" {
		said.Score, said.RawScore = &scored.Calibrated, &scored.Raw
	}
	return said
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
