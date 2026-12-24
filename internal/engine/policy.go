package engine

import (
	"context"
	"fmt"
	"slices"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/rule"
	"github.com/MoloF/unifraud/internal/store"
)

// Override is what an administrator changes in the policy of a pipeline
// without the file. A nil field leaves the value of the file; the zero
// Override leaves them all.
type Override struct {
	Mode   *event.Mode
	FlagAt *float64
	ActAt  *float64
}

// policy is the policy of a pipeline in force: the file with the override over
// it.
type policy struct {
	mode   event.Mode
	flagAt float64
	actAt  float64
	action string
}

// newPolicy puts an override over a policy of the file and checks the result:
// each of the two may be right by itself and wrong together.
func newPolicy(file *config.Policy, o Override) (policy, error) {
	p := policy{mode: file.Mode, flagAt: file.FlagAt, actAt: file.ActAt, action: file.Action}
	if o.Mode != nil {
		p.mode = *o.Mode
	}
	if o.FlagAt != nil {
		p.flagAt = *o.FlagAt
	}
	if o.ActAt != nil {
		p.actAt = *o.ActAt
	}
	if !p.mode.Valid() {
		return policy{}, fmt.Errorf("policy.mode: unknown value %q: expected one of %v", p.mode, event.Modes())
	}
	if key, reason := config.CheckThresholds(p.flagAt, p.actAt); key != "" {
		return policy{}, fmt.Errorf("policy.%s: %s", key, reason)
	}
	return p, nil
}

// rawLevel is the level a decision has earned by its score and by the rules
// that fired, before the mode has its say. A score equal to a threshold passes
// it.
func (p *policy) rawLevel(score float64, fired []*rule.Rule) event.Level {
	act := slices.ContainsFunc(fired, func(r *rule.Rule) bool { return r.Level == event.LevelAct })
	switch {
	case score >= p.actAt || act:
		return event.LevelAct
	case score >= p.flagAt || len(fired) > 0:
		return event.LevelFlag
	}
	return event.LevelNone
}

// cap lowers a raw level to what the mode trusts the pipeline with.
func (p *policy) cap(raw event.Level) event.Level {
	switch p.mode {
	case event.ModeActive:
		return raw
	case event.ModeAdvisory:
		if raw == event.LevelAct {
			return event.LevelFlag
		}
		return raw
	}
	return event.LevelNone
}

const overrideVersion = 1

// overrideValue is the value of the storage: only the fields that are
// overridden.
type overrideValue struct {
	Version int         `json:"v"`
	Mode    *event.Mode `json:"mode,omitempty"`
	FlagAt  *float64    `json:"flag_at,omitempty"`
	ActAt   *float64    `json:"act_at,omitempty"`
}

func overrideKey(pipeline string) []byte {
	return store.Key(store.PrefixPolicy, pipeline)
}

// putOverride adds to a batch of the storage the override of a pipeline. The
// zero one leaves no value there.
func putOverride(b *store.Batch, pipeline string, o Override) error {
	if o == (Override{}) {
		b.Delete(overrideKey(pipeline))
		return nil
	}
	encoded, err := store.EncodeJSON(overrideValue{Version: overrideVersion, Mode: o.Mode, FlagAt: o.FlagAt, ActAt: o.ActAt})
	if err != nil {
		return fmt.Errorf("encode the override of the policy of pipeline %s: %w", pipeline, err)
	}
	b.Put(overrideKey(pipeline), encoded)
	return nil
}

// readOverride returns the override of a pipeline, the zero one when there is
// none. A value that does not read is an error: taken for no override, it would
// turn the pipeline back to the mode of the file without a word. An error of the
// storage itself is store.ErrGet.
func readOverride(ctx context.Context, s store.Store, pipeline string) (Override, error) {
	key := overrideKey(pipeline)
	encoded, found, err := s.Get(ctx, key)
	if err != nil {
		return Override{}, fmt.Errorf("read %s: %w: %w", key, store.ErrGet, err)
	}
	if !found {
		return Override{}, nil
	}
	var value overrideValue
	if err := store.DecodeVersionedJSON(encoded, overrideVersion, &value); err != nil {
		return Override{}, fmt.Errorf("read %s: %w", key, err)
	}
	return Override{Mode: value.Mode, FlagAt: value.FlagAt, ActAt: value.ActAt}, nil
}
