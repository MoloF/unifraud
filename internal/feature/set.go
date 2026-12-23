package feature

import (
	"fmt"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/exprx"
)

// Set is the features of a pipeline, compiled and ready to count. It does not
// change and is safe for concurrent use; the work on events is done by a Run.
type Set struct {
	schema   Schema
	features []compiled
	// states describe the features that have a state, in the order of the
	// schema.
	states []StateInfo
}

// StateInfo describes the state of a feature for the codec: which definition
// it belongs to and which of its fields the aggregation uses.
type StateInfo struct {
	Definition DefinitionHash
	Fields     Fields
	window     window
}

// Bounds are the indexes of the first and the last bucket the window covers at
// a moment. They belong to a state with buckets only.
func (i StateInfo) Bounds(now time.Time) (oldest, newest int64) {
	return i.window.oldest(now), i.window.index(now)
}

// Fields are the fields of State and Bucket an aggregation uses. The others
// stay zero.
type Fields struct {
	// Time and Number are the fields of State.
	Time   bool
	Number bool
	// Buckets tells that the feature has a window, the rest are the fields
	// of its buckets.
	Buckets bool
	Count   bool
	Total   bool
	Squares bool
	Values  bool
}

// State is what one feature of one key remembers between events. The zero
// State is the state before the first event.
type State struct {
	// Seen tells that Time is set.
	Seen bool
	// Time is a remembered time of a selected event: the latest one for
	// interval_mean, interval_cv, last and since_last, the earliest for age.
	Time time.Time
	// Number is the value of last.
	Number float64
	// Buckets are the buckets that hold something, in the ascending order
	// of their indexes.
	Buckets []Bucket
}

// fieldsOf tells the fields of the state of an aggregation. value has no
// state: it is a number of the current event.
func fieldsOf(agg string) (fields Fields, hasState bool) {
	switch agg {
	case config.AggCount:
		return Fields{Buckets: true, Count: true}, true
	case config.AggSum, config.AggAvg:
		return Fields{Buckets: true, Count: true, Total: true}, true
	case config.AggMin, config.AggMax:
		return Fields{Buckets: true, Total: true}, true
	case config.AggStddev:
		return Fields{Buckets: true, Count: true, Total: true, Squares: true}, true
	case config.AggDistinct, config.AggEntropy:
		return Fields{Buckets: true, Values: true}, true
	case config.AggIntervalMean, config.AggIntervalCV:
		return Fields{Time: true, Buckets: true, Count: true, Total: true, Squares: true}, true
	case config.AggLast:
		return Fields{Time: true, Number: true}, true
	case config.AggSinceLast, config.AggAge:
		return Fields{Time: true}, true
	}
	return Fields{}, false
}

// compiled is a feature ready to count.
type compiled struct {
	name string
	// agg is empty for a derived feature.
	agg string
	// on are the patterns of event types; empty means every type.
	on []string
	// when and value are nil when the feature has none.
	when  *exprx.Program
	value *exprx.Program
	// expr is the expression of a derived feature.
	expr         *exprx.Program
	window       window
	defaultValue float64
	log1p        bool
	// state is the place of the state among the states of the key, or -1.
	state int
}

// Compile prepares the features of a pipeline of a checked config.
func Compile(pipeline *config.Pipeline) (*Set, error) {
	schema, err := NewSchema(pipeline)
	if err != nil {
		return nil, err
	}
	set := &Set{schema: schema, features: make([]compiled, 0, len(pipeline.Features))}
	above := make([]string, 0, len(pipeline.Features))
	for i := range pipeline.Features {
		source := &pipeline.Features[i]
		feature, err := compileFeature(source, above)
		if err != nil {
			return nil, fmt.Errorf("feature %s of pipeline %s: %w", source.Name, pipeline.Name, err)
		}
		if fields, hasState := fieldsOf(source.Agg); hasState {
			feature.state = len(set.states)
			set.states = append(set.states, StateInfo{Definition: schema.Features[i].Hash, Fields: fields, window: feature.window})
		}
		set.features = append(set.features, feature)
		above = append(above, source.Name)
	}
	return set, nil
}

func compileFeature(source *config.Feature, above []string) (compiled, error) {
	feature := compiled{
		name:         source.Name,
		agg:          source.Agg,
		on:           source.On,
		defaultValue: source.Default,
		log1p:        source.Transform == config.TransformLog1p,
		state:        -1,
	}
	var err error
	if source.Agg == "" {
		if feature.expr, err = exprx.Compile(source.Expr, exprx.ScopeDerived, above); err != nil {
			return compiled{}, fmt.Errorf("expr: %w", err)
		}
		return feature, nil
	}
	aggregation, known := config.LookupAggregation(source.Agg)
	if !known {
		return compiled{}, fmt.Errorf("unknown aggregation %s", source.Agg)
	}
	if source.When != "" {
		if feature.when, err = exprx.Compile(source.When, exprx.ScopeEvent, nil); err != nil {
			return compiled{}, fmt.Errorf("when: %w", err)
		}
	}
	if aggregation.NeedsValue {
		if feature.value, err = exprx.Compile(source.Value, exprx.ScopeEvent, nil); err != nil {
			return compiled{}, fmt.Errorf("value: %w", err)
		}
	}
	if aggregation.NeedsWindow {
		if feature.window, err = newWindow(source.Window, source.Buckets); err != nil {
			return compiled{}, err
		}
	}
	return feature, nil
}

// Schema returns the schema of the features.
func (s *Set) Schema() Schema {
	return s.schema
}

// States describes the states a key has, one for each feature with a state.
// The states given to a Run stand in the same order. The caller does not
// change the list.
func (s *Set) States() []StateInfo {
	return s.states
}

// selects reports whether a type of event fits one of the patterns of the
// feature.
func (f *compiled) selects(eventType string) bool {
	if len(f.on) == 0 {
		return true
	}
	for _, pattern := range f.on {
		if matchType(pattern, eventType) {
			return true
		}
	}
	return false
}

// matchType compares a type of event with a pattern, in which "*" stands for
// any characters, none of them too.
func matchType(pattern, eventType string) bool {
	// star is the place after the last "*" met, and rest is where the text
	// that "*" stands for ends. When the characters after "*" do not fit,
	// "*" takes one character more.
	star, rest := -1, 0
	p, t := 0, 0
	for t < len(eventType) {
		switch {
		case p < len(pattern) && pattern[p] == '*':
			p++
			star, rest = p, t
		case p < len(pattern) && pattern[p] == eventType[t]:
			p++
			t++
		case star >= 0:
			rest++
			p, t = star, rest
		default:
			return false
		}
	}
	for p < len(pattern) && pattern[p] == '*' {
		p++
	}
	return p == len(pattern)
}
