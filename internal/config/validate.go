package config

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/exprx"
)

// The names of sources, routes, pipelines, outputs and rules go into the
// keys of the storage, the labels of metrics and the paths of the API. The
// name of a feature is an identifier in expressions.
const (
	namePatternText        = `[a-z][a-z0-9_-]{0,62}`
	featureNamePatternText = `[a-zA-Z_][a-zA-Z0-9_]{0,62}`
)

var (
	namePattern        = regexp.MustCompile(`^` + namePatternText + `$`)
	featureNamePattern = regexp.MustCompile(`^` + featureNamePatternText + `$`)
)

// The closed sets of values, in the order the spec gives them: a problem
// lists them in this order.
var (
	sourceTypes    = []string{"kafka"}
	sourceStarts   = []string{"earliest", "latest"}
	saslMechanisms = []string{"plain", "scram-sha-256", "scram-sha-512"}
	aggregations   = []string{
		"count", "sum", "avg", "min", "max", "stddev", "distinct", "entropy",
		"interval_mean", aggIntervalCV, "last", "value", "since_last", "age",
	}
	transforms  = []string{"log1p"}
	ruleLevels  = ruleLevelNames()
	algorithms  = []string{"auto", "iforest", "gbdt", "remote", "none"}
	modes       = modeNames()
	emits       = []string{"flagged", "all"}
	outputTypes = []string{"kafka", "webhook", "file", "stdout"}
)

// ruleLevelNames are the levels a rule may ask of a decision: every level but
// none, which asks for nothing.
func ruleLevelNames() []string {
	var names []string
	for _, level := range event.Levels() {
		if level != event.LevelNone {
			names = append(names, string(level))
		}
	}
	return names
}

func modeNames() []string {
	var names []string
	for _, mode := range event.Modes() {
		names = append(names, string(mode))
	}
	return names
}

// The name of the built-in HTTP intake: a source of the config cannot take
// it.
const builtinSourceName = "http"

// The columns of an export of the samples: a feature of the same name would
// merge with one of them.
var reservedFeatureNames = []string{"label", "time", "key", "schema_hash"}

// The limits of single keys.
const (
	maxHistory = 500
	maxDedup   = 1024
	minBuckets = 1
	maxBuckets = 240
	minWindow  = time.Second
	maxWindow  = 366 * day
)

const (
	pipelineKeyEntity = defaultPipelineKey
	pipelineKeyLinks  = "links."
)

// validator gathers the problems of the check step. The step reports all of
// them, each by the path to its key.
type validator struct {
	doc      *document
	problems []Problem

	// expressions and fields hold what the compilation of every expression
	// and of every text of a field of a mapping gave, so that each is
	// compiled once. Aliases repeat an expression many times over, and so
	// does a file written by a program; compiled once, an expression costs
	// what its text costs in the file, and the time of the step follows the
	// size of the file. The compiled programs are not kept: the step needs
	// only to know whether an expression compiles.
	expressions map[expression]error
	fields      map[string]fieldOutcome
	// featureLists gives a number to every list of feature names a pipeline
	// has: pipelines with the same features share it.
	featureLists map[string]int
}

func newValidator(doc *document) *validator {
	return &validator{
		doc:          doc,
		expressions:  make(map[expression]error),
		fields:       make(map[string]fieldOutcome),
		featureLists: make(map[string]int),
	}
}

// expression is an expression of the file by all its compilation depends on.
type expression struct {
	source string
	scope  exprx.Scope
	// features is the number of the list of features the expression may
	// read, 0 in a scope without features.
	features int
}

// fieldOutcome is what a field of a mapping gave: its literal, or the error
// of its expression.
type fieldOutcome struct {
	literal   any
	isLiteral bool
	err       error
}

// knownFeatures are the names an expression may read through f and the
// number of their list. The zero value is for a scope without features.
type knownFeatures struct {
	names []string
	list  int
}

// validate is the fourth step, the common rules of the check: the pattern
// and the uniqueness of names, the keys every item must have, the closed
// sets of values, the limits of single keys, the references by name and the
// compilation of every expression in its scope.
//
// A rule that ties several keys together belongs to the mechanism of its
// section and is not here.
func validate(doc *document) []Problem {
	v := newValidator(doc)
	v.problems = append(v.problems, doc.unread...)
	c := &doc.config
	v.sources(c.Sources)
	v.routes(c.Routes)
	v.pipelines(c.Pipelines)
	v.outputs(c.Outputs, c.Pipelines)
	return v.problems
}

func (v *validator) add(key string, reason string) {
	v.problems = append(v.problems, Problem{Key: key, Reason: reason})
}

func (v *validator) sources(sources []Source) {
	names := make(map[string]string)
	for i := range sources {
		source := &sources[i]
		at := fmt.Sprintf("sources[%d]", i)
		v.name(at, source.Name, namePattern, namePatternText, names)
		if source.Name == builtinSourceName {
			v.add(at+".name", fmt.Sprintf("%q is the name of the built-in HTTP intake", builtinSourceName))
		}
		v.requiredOneOf(at+".type", source.Type, sourceTypes)
		if len(source.Brokers) == 0 {
			v.add(at+".brokers", "is required: a list of broker addresses")
		}
		v.oneOf(at+".start", source.Start, sourceStarts)
		v.sasl(at+".sasl", source.SASL)
	}
}

func (v *validator) sasl(at string, sasl *SASL) {
	if sasl != nil && v.doc.set[at+".mechanism"] {
		v.oneOf(at+".mechanism", sasl.Mechanism, saslMechanisms)
	}
}

func (v *validator) routes(routes []Route) {
	names := make(map[string]string)
	for i := range routes {
		route := &routes[i]
		at := fmt.Sprintf("routes[%d]", i)
		v.name(at, route.Name, namePattern, namePatternText, names)
		if len(route.Topics) == 0 {
			v.add(at+".topics", "is required: a list of topics")
		}
		v.expression(at+".when", route.When, exprx.ScopeRecord, knownFeatures{})
		v.expression(at+".foreach", route.Foreach, exprx.ScopeRecord, knownFeatures{})
		if route.Event != nil {
			v.eventMapping(at+".event", route.Event)
		}
		if route.Label != nil {
			v.labelMapping(at+".label", route.Label)
		}
	}
}

func (v *validator) eventMapping(at string, mapping *EventMapping) {
	v.field(at+".id", mapping.ID, false)
	v.field(at+".time", mapping.Time, false)
	v.field(at+".type", mapping.Type, true)
	v.field(at+".entity.type", mapping.Entity.Type, true)
	v.field(at+".entity.id", mapping.Entity.ID, true)
	for _, attr := range mapping.Attrs {
		v.field(at+".attrs."+attr.Name, attr.Value, false)
	}
	for _, link := range mapping.Links {
		v.field(at+".links."+link.Name, link.Value, false)
	}
}

func (v *validator) labelMapping(at string, mapping *LabelMapping) {
	v.field(at+".name", mapping.Name, true)
	v.field(at+".entity.type", mapping.Entity.Type, true)
	v.field(at+".entity.id", mapping.Entity.ID, true)
	if literal, ok := v.field(at+".value", mapping.Value, true); ok && !isOneOrZero(literal) {
		v.add(at+".value", "a literal value of a label is 1 or 0")
	}
	v.field(at+".reason", mapping.Reason, false)
	v.field(at+".time", mapping.Time, false)
}

// field checks a field of a mapping: a required one is set, an expression
// compiles. It returns the literal of the field when the field is one.
func (v *validator) field(key string, value Value, required bool) (literal any, isLiteral bool) {
	if !value.Set {
		if required {
			v.add(key, "is required")
		}
		return nil, false
	}
	// A text is read once. Only a text can be an expression: any other
	// value is a literal and costs nothing to read.
	text, isText := value.Raw.(string)
	outcome, known := v.fields[text]
	if !isText || !known {
		outcome = compileField(value.Raw)
		if isText {
			v.fields[text] = outcome
		}
	}
	if outcome.err != nil {
		v.add(key, outcome.err.Error())
		return nil, false
	}
	return outcome.literal, outcome.isLiteral
}

// compileField reads a field of a mapping and keeps what the check needs of
// it.
func compileField(raw any) fieldOutcome {
	compiled, err := exprx.CompileValue(raw)
	if err != nil {
		return fieldOutcome{err: err}
	}
	literal, isLiteral := compiled.Literal()
	return fieldOutcome{literal: literal, isLiteral: isLiteral}
}

func isOneOrZero(literal any) bool {
	switch value := literal.(type) {
	case int64:
		return value == 0 || value == 1
	case float64:
		return value == 0 || value == 1
	}
	return false
}

func (v *validator) pipelines(pipelines []Pipeline) {
	names := make(map[string]string)
	for i := range pipelines {
		pipeline := &pipelines[i]
		at := fmt.Sprintf("pipelines[%d]", i)
		v.name(at, pipeline.Name, namePattern, namePatternText, names)
		v.pipelineKey(at, pipeline)
		v.within(at+".history", pipeline.History, 0, maxHistory)
		v.within(at+".dedup", pipeline.Dedup, 0, maxDedup)
		v.expression(at+".when", pipeline.When, exprx.ScopeEvent, knownFeatures{})

		names := make([]string, 0, len(pipeline.Features))
		for _, feature := range pipeline.Features {
			names = append(names, feature.Name)
		}
		known := v.knownFeatures(names)
		v.features(at+".features", pipeline.Features, known)
		v.rules(at+".rules", pipeline.Rules, known)

		v.oneOf(at+".model.algo", pipeline.Model.Algo, algorithms)
		v.oneOf(at+".policy.mode", string(pipeline.Policy.Mode), modes)
		v.oneOf(at+".emit", pipeline.Emit, emits)
	}
}

// pipelineKey checks the key of a pipeline. With the key "entity" the type
// of the entity is required: otherwise entities of different types with one
// ID would share a state.
func (v *validator) pipelineKey(at string, pipeline *Pipeline) {
	switch {
	case pipeline.Key == pipelineKeyEntity:
		if pipeline.EntityType == "" {
			v.add(at+".entity_type", fmt.Sprintf("is required when key is %q", pipelineKeyEntity))
		}
	case strings.HasPrefix(pipeline.Key, pipelineKeyLinks) && len(pipeline.Key) > len(pipelineKeyLinks):
	default:
		v.add(at+".key", fmt.Sprintf("expected %q or %q", pipelineKeyEntity, pipelineKeyLinks+"<name>"))
	}
}

// knownFeatures numbers a list of feature names. The names are quoted in the
// key of the list, so that two different lists never share a number: a name
// the file gives may hold any character.
func (v *validator) knownFeatures(names []string) knownFeatures {
	var key strings.Builder
	for _, name := range names {
		key.WriteString(strconv.Quote(name))
	}
	list, ok := v.featureLists[key.String()]
	if !ok {
		list = len(v.featureLists) + 1
		v.featureLists[key.String()] = list
	}
	return knownFeatures{names: names, list: list}
}

// features checks the features of a pipeline. known are the names an expr
// may read through f: at this step, the names of all the features of the
// pipeline.
func (v *validator) features(at string, features []Feature, known knownFeatures) {
	names := make(map[string]string)
	for i := range features {
		feature := &features[i]
		item := fmt.Sprintf("%s[%d]", at, i)
		v.name(item, feature.Name, featureNamePattern, featureNamePatternText, names)
		for _, reserved := range reservedFeatureNames {
			if feature.Name == reserved {
				v.add(item+".name", fmt.Sprintf("%q is a column of the export of samples and cannot name a feature", reserved))
			}
		}
		if v.doc.set[item+".agg"] {
			v.oneOf(item+".agg", feature.Agg, aggregations)
		}
		if v.doc.set[item+".transform"] {
			v.oneOf(item+".transform", feature.Transform, transforms)
		}
		v.window(item+".window", feature.Window)
		if v.doc.set[item+".buckets"] {
			v.within(item+".buckets", feature.Buckets, minBuckets, maxBuckets)
		}
		v.expression(item+".when", feature.When, exprx.ScopeEvent, knownFeatures{})
		v.expression(item+".value", feature.Value, exprx.ScopeEvent, knownFeatures{})
		v.expression(item+".expr", feature.Expr, exprx.ScopeDerived, known)
	}
}

func (v *validator) window(key string, window Window) {
	if !v.doc.set[key] || window.All {
		return
	}
	switch {
	case window.Length < minWindow || window.Length > maxWindow:
		v.add(key, `out of range: expected from 1s to 366d, or "all"`)
	case window.Length%time.Second != 0:
		v.add(key, "expected a whole number of seconds")
	}
}

func (v *validator) rules(at string, rules []Rule, known knownFeatures) {
	names := make(map[string]string)
	for i := range rules {
		rule := &rules[i]
		item := fmt.Sprintf("%s[%d]", at, i)
		v.name(item, rule.Name, namePattern, namePatternText, names)
		if v.doc.set[item+".when"] {
			v.expression(item+".when", rule.When, exprx.ScopeRule, known)
		} else {
			v.add(item+".when", "is required")
		}
		v.oneOf(item+".level", string(rule.Level), ruleLevels)
		if rule.Score != nil && (*rule.Score < 0 || *rule.Score > 1) {
			v.add(item+".score", "out of range: expected from 0 to 1")
		}
	}
}

func (v *validator) outputs(outputs []Output, pipelines []Pipeline) {
	known := make(map[string]bool, len(pipelines))
	for _, pipeline := range pipelines {
		known[pipeline.Name] = true
	}
	names := make(map[string]string)
	for i := range outputs {
		output := &outputs[i]
		at := fmt.Sprintf("outputs[%d]", i)
		v.name(at, output.Name, namePattern, namePatternText, names)
		v.requiredOneOf(at+".type", output.Type, outputTypes)
		for j, pipeline := range output.Pipelines {
			if !known[pipeline] {
				v.add(fmt.Sprintf("%s.pipelines[%d]", at, j), fmt.Sprintf("unknown pipeline %q", pipeline))
			}
		}
		v.sasl(at+".sasl", output.SASL)
	}
}

// name checks the name of the item at a path: it is set, it follows the
// pattern and no item of the same list before it has it. seen maps a name to
// the path of the item that took it.
func (v *validator) name(at string, name string, pattern *regexp.Regexp, patternText string, seen map[string]string) {
	key := at + ".name"
	switch {
	case name == "":
		v.add(key, "is required")
	case !pattern.MatchString(name):
		v.add(key, fmt.Sprintf("%q does not match %s", name, patternText))
	case seen[name] != "":
		v.add(key, fmt.Sprintf("%q is already the name of %s", name, seen[name]))
	default:
		seen[name] = at
	}
}

func (v *validator) requiredOneOf(key string, value string, allowed []string) {
	if value == "" {
		v.add(key, "is required: one of "+strings.Join(allowed, ", "))
		return
	}
	v.oneOf(key, value, allowed)
}

func (v *validator) oneOf(key string, value string, allowed []string) {
	for _, candidate := range allowed {
		if value == candidate {
			return
		}
	}
	v.add(key, fmt.Sprintf("unknown value %q: expected one of %s", value, strings.Join(allowed, ", ")))
}

func (v *validator) within(key string, value int, lowest int, highest int) {
	if value < lowest || value > highest {
		v.add(key, fmt.Sprintf("out of range: expected from %d to %d", lowest, highest))
	}
}

// expression compiles an expression the file sets. An expression the file
// leaves out is not a problem here: where it is required, the caller says
// so.
func (v *validator) expression(key string, source string, scope exprx.Scope, known knownFeatures) {
	if !v.doc.set[key] {
		return
	}
	compiled := expression{source: source, scope: scope, features: known.list}
	err, seen := v.expressions[compiled]
	if !seen {
		_, err = exprx.Compile(source, scope, known.names)
		v.expressions[compiled] = err
	}
	if err != nil {
		v.add(key, err.Error())
	}
}
