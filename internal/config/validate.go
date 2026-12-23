package config

import (
	"fmt"
	"regexp"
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
	transforms     = []string{TransformLog1p}
	ruleLevels     = ruleLevelNames()
	algorithms     = []string{"auto", "iforest", "gbdt", "remote", "none"}
	modes          = modeNames()
	emits          = []string{"flagged", "all"}
	outputTypes    = []string{"kafka", "webhook", "file", "stdout"}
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

// The limits the codec of the state of an entity checks a stored value
// against, whatever the config of the day sets.
const (
	// MaxHistory and MaxDedup are the most a pipeline sets for history and
	// dedup.
	MaxHistory = 500
	MaxDedup   = 1024
	// MaxFeatures is the most features a pipeline may have.
	MaxFeatures = 256
)

// The limits of single keys.
const (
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
	// unread holds the keys whose values the parse could not read. The file
	// sets them, and their problems are reported already.
	unread map[string]bool

	// expressions and fields hold what the compilation of every expression
	// and of every text of a field of a mapping gave, so that each is
	// compiled once. Aliases repeat an expression many times over, and so
	// does a file written by a program; compiled once, an expression costs
	// what its text costs in the file, and the time of the step follows the
	// size of the file. The compiled programs are not kept: the step needs
	// only to know whether an expression compiles and which features it
	// reads.
	expressions map[expression]expressionOutcome
	fields      map[string]fieldOutcome
}

func newValidator(doc *document) *validator {
	unread := make(map[string]bool, len(doc.unread))
	for _, problem := range doc.unread {
		unread[problem.Key] = true
	}
	return &validator{
		doc:         doc,
		unread:      unread,
		expressions: make(map[expression]expressionOutcome),
		fields:      make(map[string]fieldOutcome),
	}
}

// expression is an expression of the file by all its compilation depends on.
// The features of a pipeline are not a part of it: what an expression reads
// through f is compared with them at every place it stands in.
type expression struct {
	source string
	scope  exprx.Scope
}

// expressionOutcome is what the compilation of an expression gave: the
// features it reads, or the error.
type expressionOutcome struct {
	features exprx.FeatureReads
	err      error
}

// fieldOutcome is what a field of a mapping gave: its literal, or the error
// of its expression.
type fieldOutcome struct {
	literal   any
	isLiteral bool
	err       error
}

// validate is the fourth step, the common rules of the check: the pattern
// and the uniqueness of names, the keys every item must have, the closed
// sets of values, the limits of single keys, the references by name, the
// compilation of every expression in its scope and the definitions of
// features.
//
// The rules that tie together the keys of a route, a policy or an output
// belong to the mechanisms of those sections and are not here.
func validate(doc *document) []Problem {
	v := newValidator(doc)
	v.problems = append(v.problems, doc.unread...)
	c := &doc.config
	v.storage(&c.Storage)
	v.sources(c.Sources)
	v.routes(c.Routes)
	v.pipelines(c.Pipelines)
	v.outputs(c.Outputs, c.Pipelines)
	return v.problems
}

func (v *validator) add(key string, reason string) {
	v.problems = append(v.problems, Problem{Key: key, Reason: reason})
}

// storage checks the numbers that have to be there for the storage to open and
// for the cache to hold a state.
func (v *validator) storage(storage *Storage) {
	v.positive("storage.memtable_mb", storage.MemtableMB)
	v.positive("storage.block_cache_mb", storage.BlockCacheMB)
	v.positive("storage.cache_entities", storage.CacheEntities)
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
		v.expression(at+".when", route.When, exprx.ScopeRecord, nil)
		v.expression(at+".foreach", route.Foreach, exprx.ScopeRecord, nil)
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
		v.within(at+".history", pipeline.History, 0, MaxHistory)
		v.within(at+".dedup", pipeline.Dedup, 0, MaxDedup)
		v.expression(at+".when", pipeline.When, exprx.ScopeEvent, nil)

		places := featurePlaces(pipeline.Features)
		v.features(at+".features", pipeline.Features, places)
		v.rules(at+".rules", pipeline.Rules, places)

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

// featurePlaces maps the name of every feature of a pipeline to its place in
// the list. Of two features with one name the first counts: the second is a
// problem of its own.
func featurePlaces(features []Feature) map[string]int {
	places := make(map[string]int, len(features))
	for i := range features {
		if _, taken := places[features[i].Name]; !taken {
			places[features[i].Name] = i
		}
	}
	return places
}

// features checks the features of a pipeline.
func (v *validator) features(at string, features []Feature, places map[string]int) {
	if len(features) > MaxFeatures {
		v.add(at, fmt.Sprintf("a pipeline has at most %d features, here are %d", MaxFeatures, len(features)))
	}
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
		if v.doc.set[item+".transform"] {
			v.oneOf(item+".transform", feature.Transform, transforms)
		}
		switch hasAgg, hasExpr := v.doc.set[item+".agg"], v.doc.set[item+".expr"]; {
		case hasAgg && hasExpr:
			v.add(item+".expr", "a feature has either agg or expr, not both")
		case hasAgg:
			v.aggregated(item, feature)
		case hasExpr:
			v.derived(item, feature, i, places)
		default:
			v.add(item+".agg", "is required: a feature has either agg or expr")
		}
	}
}

// aggregated checks a feature with an aggregation: it has the keys its
// aggregation needs and no others.
func (v *validator) aggregated(item string, feature *Feature) {
	v.expression(item+".when", feature.When, exprx.ScopeEvent, nil)
	aggregation, known := LookupAggregation(feature.Agg)
	if !known {
		v.oneOf(item+".agg", feature.Agg, aggregationNames())
		return
	}
	if v.needed(item+".value", aggregation.NeedsValue, feature.Agg) {
		v.expression(item+".value", feature.Value, exprx.ScopeEvent, nil)
	}
	if v.needed(item+".window", aggregation.NeedsWindow, feature.Agg) {
		v.window(item, feature)
	} else if !aggregation.NeedsWindow && v.doc.set[item+".buckets"] {
		v.add(item+".buckets", fmt.Sprintf("agg %s does not take it", feature.Agg))
	}
}

// needed checks that a key is set exactly when the aggregation needs it, and
// tells whether there is a value to look at.
func (v *validator) needed(key string, needs bool, agg string) bool {
	switch set := v.doc.set[key]; {
	case v.unread[key]:
	case needs && !set:
		v.add(key, "is required for agg "+agg)
	case !needs && set:
		v.add(key, fmt.Sprintf("agg %s does not take it", agg))
	default:
		return needs
	}
	return false
}

// derived checks a derived feature: it has no selection of events and no
// window, and its expression reads only the features above it.
func (v *validator) derived(item string, feature *Feature, place int, places map[string]int) {
	for _, name := range []string{"value", "on", "when", "window", "buckets"} {
		if v.doc.set[item+"."+name] {
			v.add(item+"."+name, "a derived feature does not take it")
		}
	}
	v.expression(item+".expr", feature.Expr, exprx.ScopeDerived, func(name string) string {
		read, known := places[name]
		switch {
		case !known:
			return exprx.UnknownFeature(name)
		case read == place:
			return fmt.Sprintf("feature %s reads itself", name)
		case read > place:
			return fmt.Sprintf("feature %s stands below in the list: a derived feature reads only the features above it", name)
		}
		return ""
	})
}

// window checks the window and the buckets of a feature whose aggregation
// needs a window.
func (v *validator) window(item string, feature *Feature) {
	window, hasBuckets := feature.Window, v.doc.set[item+".buckets"]
	if window.All {
		if hasBuckets {
			v.add(item+".buckets", `a window "all" has one bucket and does not take it`)
		}
		return
	}
	valid := true
	switch {
	case window.Length < minWindow || window.Length > maxWindow:
		v.add(item+".window", `out of range: expected from 1s to 366d, or "all"`)
		valid = false
	case window.Length%time.Second != 0:
		v.add(item+".window", "expected a whole number of seconds")
		valid = false
	}
	if !hasBuckets {
		return
	}
	if feature.Buckets < minBuckets || feature.Buckets > maxBuckets {
		v.within(item+".buckets", feature.Buckets, minBuckets, maxBuckets)
		return
	}
	if seconds := int64(window.Length / time.Second); valid && seconds%int64(feature.Buckets) != 0 {
		v.add(item+".buckets", fmt.Sprintf("the window of %d seconds does not divide into %d buckets of whole seconds", seconds, feature.Buckets))
	}
}

func (v *validator) rules(at string, rules []Rule, places map[string]int) {
	names := make(map[string]string)
	unknown := func(name string) string {
		if _, known := places[name]; known {
			return ""
		}
		return exprx.UnknownFeature(name)
	}
	for i := range rules {
		rule := &rules[i]
		item := fmt.Sprintf("%s[%d]", at, i)
		v.name(item, rule.Name, namePattern, namePatternText, names)
		if v.doc.set[item+".when"] {
			v.expression(item+".when", rule.When, exprx.ScopeRule, unknown)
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

func (v *validator) positive(key string, value int) {
	if value < 1 {
		v.add(key, "out of range: expected 1 or more")
	}
}

// expression compiles an expression the file sets. An expression the file
// leaves out is not a problem here: where it is required, the caller says
// so. feature gives the problem of reading a feature through f at this place;
// it is nil in a scope without features.
func (v *validator) expression(key string, source string, scope exprx.Scope, feature func(name string) string) {
	if !v.doc.set[key] {
		return
	}
	compiled := expression{source: source, scope: scope}
	outcome, seen := v.expressions[compiled]
	if !seen {
		program, err := exprx.CompileUnbound(source, scope)
		if err != nil {
			outcome.err = err
		} else {
			outcome.features = program.Features()
		}
		v.expressions[compiled] = outcome
	}
	err := outcome.err
	if err == nil && feature != nil {
		err = outcome.features.Check(feature)
	}
	if err != nil {
		v.add(key, err.Error())
	}
}
