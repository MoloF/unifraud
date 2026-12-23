package exprx

import (
	"fmt"
	"time"

	"github.com/expr-lang/expr"
	"github.com/expr-lang/expr/conf"

	"github.com/MoloF/unifraud/internal/event"
)

// Scope is the set of variables an expression sees. A name outside the scope
// of an expression is a compile error.
type Scope int

// The scopes of the config, one for each kind of place an expression stands in.
const (
	// ScopeRecord is the scope of a route: its when, its foreach and the
	// fields of its mappings. The variables are RecordVars.
	ScopeRecord Scope = iota + 1
	// ScopeEvent is the scope of the when of a pipeline and of the when and
	// value of a feature. The variables are EventVars.
	ScopeEvent
	// ScopeDerived is the scope of the expr of a derived feature. The
	// variables are DerivedVars.
	ScopeDerived
	// ScopeRule is the scope of the when of a rule. The variables are
	// RuleVars.
	ScopeRule
)

// RecordVars are the variables of ScopeRecord: one record of a source.
type RecordVars struct {
	// Body is the decoded body of the record, see DecodeJSON.
	Body any `expr:"body"`
	// Headers are the headers of the record. The values are strings; the
	// map holds them as any so that a missing header reads as nil.
	Headers map[string]any `expr:"headers"`
	// Key is the key of the record.
	Key string `expr:"key"`
	// Topic is the topic of the record.
	Topic string `expr:"topic"`
	// Ts is the time of the record: Unix seconds with a fraction.
	Ts float64 `expr:"ts"`
	// Item is the current element of the array of foreach, nil outside it.
	Item any `expr:"item"`
}

// EventVars are the variables of ScopeEvent: one event.
type EventVars struct {
	// Type is the type of the event.
	Type string `expr:"type"`
	// Entity is the ID of the entity of the event.
	Entity string `expr:"entity"`
	// EntityType is the type of the entity of the event.
	EntityType string `expr:"entity_type"`
	// E are the attributes of the event.
	E map[string]any `expr:"e"`
	// Links are the links of the event. The values are strings; the map
	// holds them as any so that a missing link reads as nil.
	Links map[string]any `expr:"links"`
	// Route is the name of the route that made the event.
	Route string `expr:"route"`
	// T is the time of the event: Unix seconds with a fraction.
	T float64 `expr:"t"`
	// Hour is the hour of the day of the event in UTC, from 0 to 23.
	Hour int `expr:"hour"`
	// Weekday is the day of the week of the event in UTC: 0 is Sunday, 6 is
	// Saturday.
	Weekday int `expr:"weekday"`
}

// DerivedVars are the variables of ScopeDerived.
type DerivedVars struct {
	// F are the features of the pipeline by name.
	F map[string]float64 `expr:"f"`
}

// RuleVars are the variables of ScopeRule: the event, the features of the
// pipeline and the score of its model.
type RuleVars struct {
	// expr:"-" keeps the name of the Go type out of the scope: without it
	// EventVars would be one more variable of a rule. The variables of the
	// event themselves stay in the scope.
	EventVars `expr:"-"`
	// F are the features of the pipeline by name.
	F map[string]float64 `expr:"f"`
	// Score is the score of the model of the pipeline for the event, from 0
	// to 1.
	Score float64 `expr:"score"`
}

// VarsOfRecord builds the variables of ScopeRecord from a record, its decoded
// body and the current element of foreach.
func VarsOfRecord(record event.Record, body any, item any) RecordVars {
	headers := make(map[string]any, len(record.Headers))
	for name, value := range record.Headers {
		headers[name] = value
	}
	return RecordVars{
		Body:    body,
		Headers: headers,
		Key:     record.Key,
		Topic:   record.Topic,
		Ts:      unixSeconds(record.Time),
		Item:    item,
	}
}

// VarsOfEvent builds the variables of ScopeEvent from an event.
func VarsOfEvent(ev event.Event) EventVars {
	links := make(map[string]any, len(ev.Links))
	for name, value := range ev.Links {
		links[name] = value
	}
	utc := ev.Time.UTC()
	return EventVars{
		Type:       ev.Type,
		Entity:     ev.Entity.ID,
		EntityType: ev.Entity.Type,
		E:          ev.Attrs,
		Links:      links,
		Route:      ev.Route,
		T:          unixSeconds(ev.Time),
		Hour:       utc.Hour(),
		Weekday:    int(utc.Weekday()),
	}
}

func unixSeconds(t time.Time) float64 {
	return float64(t.Unix()) + float64(t.Nanosecond())/1e9
}

// hasFeatures reports whether expressions of the scope read features
// through f.
func (s Scope) hasFeatures() bool {
	return s == ScopeDerived || s == ScopeRule
}

// options returns what expr-lang needs to compile an expression of the scope:
// the variables, the functions of the config and the builtins that are off.
func (s Scope) options() ([]expr.Option, error) {
	options := functions()
	for _, name := range []string{
		// The current time would make the result depend on the moment of
		// processing, and a replay of the history would give other numbers.
		"now",
		// The builtins of these names read the time zone of the server, and
		// a call with "::" in front of it would reach them past the
		// functions of this package that take their place.
		"date", "timezone",
		// They give the keys of a map in a random order.
		"keys", "values", "toPairs",
	} {
		options = append(options, expr.DisableBuiltin(name))
	}
	// $env is all the variables of the scope as one value. A read through it
	// is not checked the way a read of a name is: it would reach a feature
	// that the pipeline does not have.
	options = append(options, expr.DisableBuiltin("$env"))
	// The compilation puts the calls of it into an expression.
	options = append(options, expr.Function(printableName, printable))
	switch s {
	case ScopeRecord:
		options = append(options, expr.Env(RecordVars{}))
	case ScopeEvent:
		// The name type belongs to the variable here.
		options = append(options, expr.Env(EventVars{}), expr.DisableBuiltin("type"))
	case ScopeDerived:
		options = append(options, expr.Env(DerivedVars{}))
	case ScopeRule:
		options = append(options, expr.Env(RuleVars{}), expr.DisableBuiltin("type"))
	default:
		return nil, fmt.Errorf("unknown scope %d", int(s))
	}
	return options, nil
}

// config returns the options of the scope as the config of expr-lang, the
// way expr.Compile makes it: every option applied, and a builtin that is off
// taken away, so that its name is not a name at all.
func (s Scope) config() (*conf.Config, error) {
	options, err := s.options()
	if err != nil {
		return nil, err
	}
	config := conf.CreateNew()
	for _, option := range options {
		option(config)
	}
	for name := range config.Disabled {
		delete(config.Builtins, name)
	}
	return config, nil
}

// accepts reports whether vars are the variables of the scope, by value or by
// pointer. A program reads the fields of its variables by their place in the
// type, so other variables would give it other fields.
func (s Scope) accepts(vars any) bool {
	switch vars.(type) {
	case RecordVars, *RecordVars:
		return s == ScopeRecord
	case EventVars, *EventVars:
		return s == ScopeEvent
	case DerivedVars, *DerivedVars:
		return s == ScopeDerived
	case RuleVars, *RuleVars:
		return s == ScopeRule
	}
	return false
}
