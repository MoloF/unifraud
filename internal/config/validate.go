package config

import (
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/exprx"
)

// NamePattern is what the names of sources, routes, pipelines, outputs and
// rules look like: they go into the keys of the storage, the labels of metrics
// and the paths of the API. The name of a feature is an identifier in
// expressions.
const (
	NamePattern            = `[a-z][a-z0-9_-]{0,62}`
	featureNamePatternText = `[a-zA-Z_][a-zA-Z0-9_]{0,62}`
)

var (
	namePattern        = regexp.MustCompile(`^` + NamePattern + `$`)
	featureNamePattern = regexp.MustCompile(`^` + featureNamePatternText + `$`)
)

// ValidName reports whether a text follows NamePattern.
func ValidName(name string) bool {
	return namePattern.MatchString(name)
}

// maxPort is the largest number of a TCP port.
const maxPort = 65535

const (
	// maxTopicSize is the longest name of a topic Kafka knows, in bytes.
	maxTopicSize = 249
	// maxGroupSize is the longest name of a group the Kafka client takes, in
	// bytes.
	maxGroupSize = 16382
)

// hostName is what the name of a host is written with. Whether there is such a
// host is seen at the start only.
var hostName = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)

// The closed sets of values, in the order the spec gives them: a problem
// lists them in this order.
var (
	sourceTypes    = []string{"kafka"}
	sourceStarts   = []string{"earliest", "latest"}
	saslMechanisms = []string{"plain", "scram-sha-256", "scram-sha-512"}
	transforms     = []string{TransformLog1p}
	ruleLevels     = ruleLevelNames()
	algorithms     = []string{AlgoAuto, AlgoIForest, AlgoGBDT, AlgoRemote, AlgoNone}
	modes          = modeNames()
	emits          = []string{"flagged", EmitAll}
	outputTypes    = []string{OutputKafka, OutputWebhook, OutputFile, OutputStdout}
	// messageKinds are the kinds a filter of an output may name.
	messageKinds = []string{"decision", "case", "verdict"}
)

// EmitAll is the value of emit that sends out every decision of a pipeline.
const EmitAll = "all"

// The values of model.algo.
const (
	// AlgoAuto trains iforest until there are positive samples enough for gbdt.
	AlgoAuto    = "auto"
	AlgoIForest = "iforest"
	AlgoGBDT    = "gbdt"
	// AlgoRemote is a model of an external service.
	AlgoRemote = "remote"
	// AlgoNone turns the models of a pipeline off.
	AlgoNone = "none"
)

// The types of an output.
const (
	OutputKafka   = "kafka"
	OutputWebhook = "webhook"
	OutputFile    = "file"
	OutputStdout  = "stdout"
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
	minDLQTTL  = time.Minute

	minDecisionTTL = time.Minute

	// maxWorkers is far above the cores of a machine. The loop holds the
	// events of a record or more for every worker at once.
	maxWorkers = 1024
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

// fieldOutcome is what a field of a mapping gave: its literal, or an
// expression and the error of its compilation.
type fieldOutcome struct {
	literal      any
	isExpression bool
	err          error
}

// validate is the fourth step, the common rules of the check: the pattern
// and the uniqueness of names, the keys every item must have, the closed
// sets of values, the limits of single keys, the references by name, the
// compilation of every expression in its scope and the definitions of
// features.
//
// The rules that tie the keys of an item together are here too: what passes is
// what the engine starts with.
func validate(doc *document) []Problem {
	v := newValidator(doc)
	v.problems = append(v.problems, doc.unread...)
	c := &doc.config
	if reason := listenProblem(c.Server.Listen); reason != "" {
		v.add("server.listen", reason)
	}
	v.storage(&c.Storage)
	v.positive("engine.max_batch", c.Engine.MaxBatch)
	v.within("engine.workers", c.Engine.Workers, 0, maxWorkers)
	v.sources(c.Sources, c.Routes)
	v.routes(c.Routes, c.Sources)
	v.pipelines(c.Pipelines)
	v.outputs(c.Outputs, c.Pipelines)
	return v.problems
}

func (v *validator) add(key string, reason string) {
	v.problems = append(v.problems, Problem{Key: key, Reason: reason})
}

// storage checks that the storage has a directory, and the numbers that have to
// be there for it to open, for the cache to hold a state and for a decision and
// a record in the DLQ to live long enough to be read.
func (v *validator) storage(storage *Storage) {
	switch {
	case storage.InMemory:
		// The storage in memory has no directory.
	case storage.Path == "":
		v.add("storage.path", "is empty")
	case strings.ContainsRune(storage.Path, 0):
		v.add("storage.path", "holds a zero byte: no path has one")
	}
	if key := "storage.decision_ttl"; !v.unread[key] && storage.DecisionTTL < minDecisionTTL {
		v.add(key, "out of range: expected 1m or more")
	}
	if key := "storage.dlq_ttl"; !v.unread[key] && storage.DLQTTL < minDLQTTL {
		v.add(key, "out of range: expected 1m or more")
	}
	v.positive("storage.memtable_mb", storage.MemtableMB)
	v.positive("storage.block_cache_mb", storage.BlockCacheMB)
	v.positive("storage.cache_entities", storage.CacheEntities)
}

// listenProblem returns what is wrong with the address of the HTTP server, or
// an empty string: it is a host, which may be left out, a colon and the number
// of a port, 0 for any free one. The name of a service in the place of the
// number is a problem: which names there are depends on the machine, and the
// check would say nothing about the start on another one.
//
// The reason does not quote the address: it may come from a variable of the
// environment.
func listenProblem(address string) string {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return "is not an address: expected <host>:<port> or :<port>, an IPv6 address in brackets"
	}
	if _, err := strconv.ParseUint(port, 10, 16); err != nil {
		return fmt.Sprintf("the port is not a number from 0 to %d", maxPort)
	}
	if _, err := netip.ParseAddr(host); err != nil && host != "" && !hostName.MatchString(host) {
		return "the host is neither an IP address nor the name of a host"
	}
	return ""
}

func (v *validator) sources(sources []Source, routes []Route) {
	names := make(map[string]string)
	for i := range sources {
		source := &sources[i]
		at := fmt.Sprintf("sources[%d]", i)
		v.name(at, source.Name, namePattern, NamePattern, names)
		if source.Name == builtinSourceName {
			v.add(at+".name", fmt.Sprintf("%q is the name of the built-in HTTP intake", builtinSourceName))
		}
		v.requiredOneOf(at+".type", source.Type, sourceTypes)
		v.brokers(at+".brokers", source.Brokers)
		if source.Group == "" {
			v.add(at+".group", "is empty")
		}
		v.atMost(at+".group", len(source.Group), maxGroupSize)
		v.topics(at+".topics", source.Topics)
		v.atMost(at+".dlq_topic", len(source.DLQTopic), maxTopicSize)
		v.oneOf(at+".start", source.Start, sourceStarts)
		v.sasl(at+".sasl", source.SASL)
		v.subscription(at, source, routes)
	}
}

// brokers checks the addresses of the brokers of a source or an output.
func (v *validator) brokers(at string, brokers []string) {
	if len(brokers) == 0 {
		v.add(at, "is required: a list of broker addresses")
	}
	v.noneEmpty(at, brokers)
	for i, address := range brokers {
		if reason := brokerProblem(address); reason != "" {
			v.add(fmt.Sprintf("%s[%d]", at, i), reason)
		}
	}
}

// brokerProblem returns what is wrong with the address of a broker, or an
// empty string. The forms are the ones the Kafka client reads: a host, an
// IPv6 address, and either with a port, the IPv6 address in brackets then. An
// empty address is a problem of noneEmpty.
//
// The client itself is less strict. It takes any text with several colons for
// an IPv6 address, any other text for the name of a host, and does not look
// at the size of a port, so with the port 99999 it starts and never connects.
// With several addresses in one item, the way other programs take them from a
// variable, it does the same.
//
// The reason does not quote the address: it may come from a variable of the
// environment.
func brokerProblem(address string) string {
	if strings.Contains(address, ",") {
		return "holds a comma: one address per item of the list"
	}
	// rest is what stands after the host: a colon and the port, or nothing.
	var rest string
	if inside, ok := strings.CutPrefix(address, "["); ok {
		_, after, closed := strings.Cut(inside, "]")
		if !closed {
			return "the closing bracket of the address is missing"
		}
		rest = after
	} else if _, err := netip.ParseAddr(address); err != nil {
		if colon := strings.IndexByte(address, ':'); colon >= 0 {
			rest = address[colon:]
		}
	}
	if rest == "" {
		return ""
	}
	digits, ok := strings.CutPrefix(rest, ":")
	port, err := strconv.Atoi(digits)
	if !ok || err != nil || port < 1 || port > maxPort {
		return fmt.Sprintf("the port is not a number from 1 to %d", maxPort)
	}
	return ""
}

// topics checks a list of names of topics and of patterns for them. In a pattern
// every character but "*" stands for itself, and "*" may stand for none.
func (v *validator) topics(at string, topics []string) {
	v.noneEmpty(at, topics)
	for i, topic := range topics {
		v.atMost(fmt.Sprintf("%s[%d]", at, i), len(topic)-strings.Count(topic, "*"), maxTopicSize)
	}
}

// atMost checks the size of a text in bytes.
func (v *validator) atMost(key string, size, limit int) {
	if size > limit {
		v.add(key, fmt.Sprintf("too long: it takes %d bytes, the limit is %d", size, limit))
	}
}

// subscription checks that a source has something to read and does not read
// the copies it writes to its own dlq_topic: a record that does not map would
// go around forever.
func (v *validator) subscription(at string, source *Source, routes []Route) {
	takes := func(route Route) bool { return route.TakesFrom(source.Name) }
	if len(source.Topics) == 0 && !slices.ContainsFunc(routes, takes) {
		v.add(at+".topics", "the source has nothing to read: it sets no topics, and no route takes its records")
		return
	}
	if source.DLQTopic == "" {
		return
	}
	for _, topic := range Subscription(source, routes) {
		if MatchGlob(topic, source.DLQTopic) {
			v.add(at+".dlq_topic", fmt.Sprintf("the source reads %q by the subscription to %q: the copies of the DLQ would come back to it", source.DLQTopic, topic))
			return
		}
	}
}

// sasl checks the sasl block of a source or an output, when the file has one.
// A tls block has nothing to check: both of its keys may be left out.
func (v *validator) sasl(at string, sasl *SASL) {
	if sasl == nil {
		return
	}
	v.requiredOneOf(at+".mechanism", sasl.Mechanism, saslMechanisms)
	if sasl.Username == "" {
		v.add(at+".username", "is required")
	}
	if sasl.Password == "" {
		v.add(at+".password", "is required")
	}
}

func (v *validator) routes(routes []Route, sources []Source) {
	known := map[string]bool{builtinSourceName: true}
	for _, source := range sources {
		known[source.Name] = true
	}
	names := make(map[string]string)
	for i := range routes {
		route := &routes[i]
		at := fmt.Sprintf("routes[%d]", i)
		v.name(at, route.Name, namePattern, NamePattern, names)
		if len(route.Topics) == 0 {
			v.add(at+".topics", "is required: a list of topics")
		}
		v.topics(at+".topics", route.Topics)
		if route.Source != "" && !known[route.Source] {
			v.add(at+".source", fmt.Sprintf("unknown source %q", route.Source))
		}
		v.expression(at+".when", route.When, exprx.ScopeRecord, nil)
		v.expression(at+".foreach", route.Foreach, exprx.ScopeRecord, nil)
		if route.Event == nil && route.Label == nil {
			v.add(at+".event", "is required: a route has an event, a label or both")
		}
		if route.Event != nil {
			v.eventMapping(at+".event", route.Event)
		}
		if route.Label != nil {
			v.labelMapping(at+".label", route.Label)
		}
	}
}

func (v *validator) eventMapping(at string, mapping *EventMapping) {
	v.textField(at+".id", mapping.ID, FieldEventID)
	v.timeField(at+".time", mapping.Time)
	v.textField(at+".type", mapping.Type, FieldEventType)
	v.entityMapping(at+".entity", mapping.Entity)
	for _, attr := range mapping.Attrs {
		// An attribute takes any scalar of YAML.
		v.field(at+".attrs."+attr.Name, attr.Value, nil)
	}
	for _, link := range mapping.Links {
		v.textField(at+".links."+link.Name, link.Value, FieldLink)
	}
}

func (v *validator) labelMapping(at string, mapping *LabelMapping) {
	v.textField(at+".name", mapping.Name, FieldLabelName)
	v.entityMapping(at+".entity", mapping.Entity)
	v.field(at+".value", mapping.Value, func(literal any) error {
		_, err := ReadLabelValue(literal)
		return err
	})
	v.textField(at+".reason", mapping.Reason, FieldReason)
	v.timeField(at+".time", mapping.Time)
}

func (v *validator) entityMapping(at string, entity EntityMapping) {
	v.textField(at+".type", entity.Type, FieldEntityType)
	v.textField(at+".id", entity.ID, FieldEntityID)
}

func (v *validator) textField(key string, value Value, field TextField) {
	v.field(key, value, func(literal any) error {
		_, err := field.Read(literal)
		return err
	})
}

func (v *validator) timeField(key string, value Value) {
	v.field(key, value, func(literal any) error {
		_, _, err := ReadTime(literal)
		return err
	})
}

// field checks a field of a mapping: an expression compiles, and a literal is
// a value the field takes. A field the file leaves out is read as nil. read
// is nil for a field that takes any literal.
func (v *validator) field(key string, value Value, read func(literal any) error) {
	var outcome fieldOutcome
	if value.Set {
		// A text is read once. Only a text can be an expression: any other
		// value is a literal and costs nothing to read.
		text, isText := value.Raw.(string)
		var known bool
		if outcome, known = v.fields[text]; !isText || !known {
			outcome = compileField(value.Raw)
			if isText {
				v.fields[text] = outcome
			}
		}
	}
	err := outcome.err
	if err == nil && !outcome.isExpression && read != nil {
		err = read(outcome.literal)
	}
	if err != nil {
		v.add(key, err.Error())
	}
}

// compileField reads a field of a mapping and keeps what the check needs of
// it.
func compileField(raw any) fieldOutcome {
	compiled, err := exprx.CompileValue(raw)
	if err != nil {
		return fieldOutcome{err: err}
	}
	literal, isLiteral := compiled.Literal()
	return fieldOutcome{literal: literal, isExpression: !isLiteral}
}

func (v *validator) pipelines(pipelines []Pipeline) {
	names := make(map[string]string)
	for i := range pipelines {
		pipeline := &pipelines[i]
		at := fmt.Sprintf("pipelines[%d]", i)
		v.name(at, pipeline.Name, namePattern, NamePattern, names)
		v.pipelineKey(at, pipeline)
		if err := checkSize(pipeline.Label, MaxNameSize); err != nil {
			v.add(at+".label", err.Error())
		}
		v.within(at+".history", pipeline.History, 0, MaxHistory)
		v.within(at+".dedup", pipeline.Dedup, 0, MaxDedup)
		v.expression(at+".when", pipeline.When, exprx.ScopeEvent, nil)

		places := featurePlaces(pipeline.Features)
		v.features(at+".features", pipeline.Features, places)
		v.rules(at+".rules", pipeline.Rules, places)

		v.model(at+".model", &pipeline.Model)
		v.oneOf(at+".policy.mode", string(pipeline.Policy.Mode), modes)
		if key, reason := CheckThresholds(pipeline.Policy.FlagAt, pipeline.Policy.ActAt); key != "" {
			v.add(at+".policy."+key, reason)
		}
		v.oneOf(at+".emit", pipeline.Emit, emits)
	}
}

// model checks the numbers the models of a pipeline are trained and kept by.
// Only the ones that leave a training without a meaning are refused: a number
// that is merely unwise is the choice of the administrator, so there are no upper
// limits here.
func (v *validator) model(at string, model *Model) {
	v.oneOf(at+".algo", model.Algo, algorithms)
	v.atLeast(at+".max_challengers", model.MaxChallengers, 0)
	v.atLeast(at+".max_archived", model.MaxArchived, 0)
	if key := at + ".remote.timeout"; !v.unread[key] && model.Remote.Timeout <= 0 {
		v.add(key, "out of range: expected more than 0")
	}

	train := &model.Train
	v.atLeast(at+".train.min_samples", train.MinSamples, 0)
	v.atLeast(at+".train.min_positives", train.MinPositives, 0)
	// The shares are compared so that a number that is not a number does not
	// pass.
	if !(train.Holdout > 0 && train.Holdout < 1) {
		v.add(at+".train.holdout", "out of range: expected more than 0 and less than 1")
	}
	v.atLeast(at+".train.top_k", train.TopK, 1)
	v.atLeast(at+".train.reservoir", train.Reservoir, 0)
	v.atLeast(at+".train.max_labeled", train.MaxLabeled, 0)
	v.atLeast(at+".train.calibration_points", train.CalibrationPoints, 2)
	v.atLeast(at+".train.selfcheck_vectors", train.SelfcheckVectors, 1)

	v.atLeast(at+".iforest.trees", model.IForest.Trees, 1)
	v.atLeast(at+".iforest.sample", model.IForest.Sample, 2)

	gbdt := &model.GBDT
	v.atLeast(at+".gbdt.trees", gbdt.Trees, 1)
	v.atLeast(at+".gbdt.depth", gbdt.Depth, 1)
	v.above0(at+".gbdt.learning_rate", gbdt.LearningRate)
	v.atLeast(at+".gbdt.min_leaf", gbdt.MinLeaf, 1)
	if !(gbdt.Lambda >= 0) {
		v.add(at+".gbdt.lambda", "out of range: expected 0 or more")
	}
	v.share(at+".gbdt.subsample", gbdt.Subsample)
	v.share(at+".gbdt.colsample", gbdt.Colsample)
	v.atLeast(at+".gbdt.bins", gbdt.Bins, 2)
	v.above0(at+".gbdt.max_pos_weight", gbdt.MaxPosWeight)
	v.atLeast(at+".gbdt.early_stop", gbdt.EarlyStop, 1)
}

// CheckThresholds checks that 0 < flag_at <= act_at <= 1. It returns the key
// that breaks the rule and what is wrong with it, or two empty strings. The
// thresholds of the file and the ones that stand in the storage over them go
// through the same check.
func CheckThresholds(flagAt, actAt float64) (key, reason string) {
	// Written so that a threshold that is not a number does not pass.
	switch {
	case !(flagAt > 0):
		return "flag_at", "out of range: expected more than 0"
	case !(actAt <= 1):
		return "act_at", "out of range: expected 1 or less"
	case !(flagAt <= actAt):
		return "flag_at", fmt.Sprintf("out of range: expected no more than act_at, which is %v", actAt)
	}
	return "", ""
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
		if err := checkSize(strings.TrimPrefix(pipeline.Key, pipelineKeyLinks), MaxNameSize); err != nil {
			v.add(at+".key", "the name of the link is "+err.Error())
		}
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
		v.name(item, rule.Name, namePattern, NamePattern, names)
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
		v.name(at, output.Name, namePattern, NamePattern, names)
		v.requiredOneOf(at+".type", output.Type, outputTypes)
		v.destination(at, output)
		for j, kind := range output.Kinds {
			v.oneOf(fmt.Sprintf("%s.kinds[%d]", at, j), kind, messageKinds)
		}
		for j, pipeline := range output.Pipelines {
			if !known[pipeline] {
				v.add(fmt.Sprintf("%s.pipelines[%d]", at, j), fmt.Sprintf("unknown pipeline %q", pipeline))
			}
		}
		v.delivery(at, output)
	}
}

// destination checks the keys that belong to the type of an output. The keys
// of another type have no effect and are not looked at.
func (v *validator) destination(at string, output *Output) {
	switch output.Type {
	case OutputKafka:
		v.brokers(at+".brokers", output.Brokers)
		if output.Topic == "" {
			v.add(at+".topic", "is required")
		}
		v.atMost(at+".topic", len(output.Topic), maxTopicSize)
		v.sasl(at+".sasl", output.SASL)
	case OutputWebhook:
		if reason := URLProblem(output.URL); reason != "" {
			v.add(at+".url", reason)
		}
	case OutputFile:
		if output.Path == "" {
			v.add(at+".path", "is required")
		}
	}
}

// delivery checks the numbers the relay of an output works by.
func (v *validator) delivery(at string, output *Output) {
	v.positive(at+".batch", output.Batch)
	if key := at + ".timeout"; !v.unread[key] && output.Timeout <= 0 {
		v.add(key, "out of range: expected more than 0")
	}
	shortest, longest := at+".retry.min", at+".retry.max"
	switch {
	case v.unread[shortest]:
	case output.Retry.Min <= 0:
		v.add(shortest, "out of range: expected more than 0, or an output that is down would be tried without a pause")
	case !v.unread[longest] && output.Retry.Min > output.Retry.Max:
		v.add(shortest, "out of range: expected no more than retry.max")
	}
	// Written so that a number that is not a number does not pass.
	if jitter := output.Retry.Jitter; !(jitter >= 0 && jitter < 1) {
		v.add(at+".retry.jitter", "out of range: expected 0 or more and less than 1")
	}
}

// URLProblem returns what is wrong with the address of a webhook or of a remote
// model, or an empty string. The reason does not quote the address: it may hold a
// token, and the error of url.Parse cites it.
func URLProblem(address string) string {
	if address == "" {
		return "is required"
	}
	parsed, err := url.Parse(address)
	switch {
	case err != nil:
		return "is not a URL"
	case parsed.Scheme != "http" && parsed.Scheme != "https":
		return "the scheme is neither http nor https"
	case parsed.Hostname() == "":
		return "has no host"
	}
	return ""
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

// noneEmpty checks that a list has no empty strings: an item is a name or an
// address, and an empty one is most often a variable that is not set.
func (v *validator) noneEmpty(key string, items []string) {
	for i, item := range items {
		if item == "" {
			v.add(fmt.Sprintf("%s[%d]", key, i), "is empty")
		}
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

func (v *validator) atLeast(key string, value int, lowest int) {
	if value < lowest {
		v.add(key, fmt.Sprintf("out of range: expected %d or more", lowest))
	}
}

func (v *validator) positive(key string, value int) {
	v.atLeast(key, value, 1)
}

func (v *validator) above0(key string, value float64) {
	if !(value > 0) {
		v.add(key, "out of range: expected more than 0")
	}
}

// share checks a share of a whole that is not empty and may be all of it.
func (v *validator) share(key string, value float64) {
	if !(value > 0 && value <= 1) {
		v.add(key, "out of range: expected more than 0 and no more than 1")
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
