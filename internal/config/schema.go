package config

import (
	"strings"
	"time"

	"github.com/MoloF/unifraud/internal/event"
)

// Config is a config file after the four steps of Load: every key holds the
// value of the file or its default. The fields follow the keys of the file;
// what a key means and which values it takes is said by its mechanism in the
// spec.
type Config struct {
	Server    Server
	Storage   Storage
	Engine    Engine
	Sources   []Source
	Routes    []Route
	Pipelines []Pipeline
	Outputs   []Output
}

// Server is the server section: the HTTP server.
type Server struct {
	// Listen is the address of the HTTP server.
	Listen string
	// AdminToken is the token of the administrator; empty turns the open
	// mode on. It is a secret and is never printed.
	AdminToken string
}

// Storage is the storage section: the data directory and the memory of the
// storage.
type Storage struct {
	Path          string
	InMemory      bool
	Fsync         bool
	DecisionTTL   time.Duration
	DLQTTL        time.Duration
	MemtableMB    int
	BlockCacheMB  int
	GCEvery       time.Duration
	CacheEntities int
}

// Engine is the engine section: the parameters of the processing loop.
type Engine struct {
	Workers  int
	MaxBatch int
	Linger   time.Duration
	Watchdog time.Duration
}

// Source is an item of the sources section: a Kafka source.
type Source struct {
	Name    string
	Type    string
	Brokers []string
	Group   string
	// Topics is empty when the file does not set it: the source then
	// subscribes to the topics of its routes.
	Topics   []string
	Start    string
	DLQTopic string
	// SASL and TLS are nil when the file has no such block.
	SASL *SASL
	TLS  *TLS
}

// SASL is the sasl block of a Kafka source or output.
type SASL struct {
	Mechanism string
	Username  string
	// Password is a secret and is never printed.
	Password string
}

// TLS is the tls block of a Kafka source or output.
type TLS struct {
	// Enabled is true when the block does not set it.
	Enabled bool
	// CAFile is a file of root certificates in PEM; empty means the roots of
	// the system. The check does not open the file.
	CAFile string
}

// Route is an item of the routes section: how records become events and
// labels.
type Route struct {
	Name   string
	Source string
	Topics []string
	// When and Foreach are expressions over a record; empty when the file
	// does not set them.
	When    string
	Foreach string
	// Event and Label are nil when the file has no such mapping.
	Event *EventMapping
	Label *LabelMapping
}

// Value is a field of a mapping as the file gives it: a literal, or an
// expression when it is a string that starts with "=".
type Value struct {
	// Set tells that the file gives the field.
	Set bool
	// Raw is a string, an int64, a float64 or a bool, as YAML read it.
	Raw any
}

// NamedValue is a field of a mapping with a name the file chooses: an
// attribute or a link of an event.
type NamedValue struct {
	Name  string
	Value Value
}

// EntityMapping is the entity block of a mapping.
type EntityMapping struct {
	Type Value
	ID   Value
}

// EventMapping is the event block of a route: the fields of an event.
type EventMapping struct {
	ID     Value
	Time   Value
	Type   Value
	Entity EntityMapping
	// Attrs and Links keep the order of the file.
	Attrs []NamedValue
	Links []NamedValue
}

// LabelMapping is the label block of a route: the fields of a label.
type LabelMapping struct {
	Name   Value
	Entity EntityMapping
	Value  Value
	Reason Value
	Time   Value
}

// Pipeline is an item of the pipelines section: one case with its selection
// of events, key, features, rules, model and policy.
type Pipeline struct {
	Name       string
	EntityType string
	// Key is "entity" or "links.<name>".
	Key string
	// On and ScoreOn are patterns of event types; empty means every type.
	On []string
	// When is an expression over an event; empty when the file does not set
	// it.
	When     string
	ScoreOn  []string
	Features []Feature
	History  int
	Dedup    int
	Rules    []Rule
	Model    Model
	// Label is the name of the label the pipeline is subscribed to; empty
	// means a pipeline without the truth.
	Label       string
	Policy      Policy
	Emit        string
	Sweep       Sweep
	Suggestions Suggestions
}

// KeyType is the type of the entities the key of the pipeline names: the type of
// the entity itself or the name of a link. A label applies to the pipeline when
// it is about an entity of this type.
func (p *Pipeline) KeyType() string {
	if link, ok := strings.CutPrefix(p.Key, pipelineKeyLinks); ok {
		return link
	}
	return p.EntityType
}

// Feature is an item of the features of a pipeline.
type Feature struct {
	Name string
	// Agg is the aggregation of a feature with a state, Expr the expression
	// of a derived one.
	Agg  string
	Expr string
	// Value and When are expressions over an event.
	Value     string
	On        []string
	When      string
	Default   float64
	Transform string
	Window    Window
	// Buckets is 0 when the file does not set it: the number of buckets
	// then follows from the window.
	Buckets int
}

// Window is the window of a feature: a length of event time, or all the time
// of the key. The zero Window means the file sets no window.
type Window struct {
	All    bool
	Length time.Duration
}

// Rule is an item of the rules of a pipeline.
type Rule struct {
	Name string
	// When is an expression over an event, the features and the score.
	When  string
	Level event.Level
	// Score is nil when the file does not set it: the level of the rule
	// then gives its score.
	Score    *float64
	Action   string
	Reason   string
	Disabled bool
}

// Model is the model block of a pipeline: the algorithm and its training.
type Model struct {
	Algo             string
	AutoPromoteFirst bool
	MaxChallengers   int
	MaxArchived      int
	Remote           Remote
	Train            Train
	IForest          IForest
	GBDT             GBDT
}

// Remote is the model.remote block: the external model.
type Remote struct {
	Timeout time.Duration
}

// Train is the model.train block: the schedule and the set of the training.
type Train struct {
	Every             time.Duration
	MinSamples        int
	MinPositives      int
	Holdout           float64
	TopK              int
	Seed              int
	Reservoir         int
	MaxLabeled        int
	CalibrationPoints int
	SelfcheckVectors  int
}

// IForest is the model.iforest block.
type IForest struct {
	Trees  int
	Sample int
}

// GBDT is the model.gbdt block.
type GBDT struct {
	Trees        int
	Depth        int
	LearningRate float64
	MinLeaf      int
	Lambda       float64
	Subsample    float64
	Colsample    float64
	Bins         int
	MaxPosWeight float64
	EarlyStop    int
}

// Policy is the policy block of a pipeline: the mode, the thresholds and the
// action.
type Policy struct {
	Mode         event.Mode
	FlagAt       float64
	ActAt        float64
	Action       string
	CaseCooldown time.Duration
	MaxOpenCases int
}

// Sweep is the sweep block of a pipeline: the walk over silent entities.
type Sweep struct {
	Every   time.Duration
	IdleFor time.Duration
	Batch   int
}

// Suggestions is the suggestions block of a pipeline.
type Suggestions struct {
	MinPrecision    float64
	MinSupport      int
	MaxOpen         int
	OverloadWindow  time.Duration
	OverloadRatio   float64
	OverloadMinOpen int
}

// Output is an item of the outputs section: where the result goes.
type Output struct {
	Name    string
	Type    string
	Timeout time.Duration
	// Brokers, Topic, SASL and TLS are the keys of a kafka output.
	Brokers []string
	Topic   string
	SASL    *SASL
	TLS     *TLS
	// URL and Secret are the keys of a webhook output. Secret is never
	// printed.
	URL    string
	Secret string
	// Path is the key of a file output.
	Path string
	// Kinds and Pipelines are filters; empty means every kind and every
	// pipeline.
	Kinds     []string
	Pipelines []string
	Batch     int
	Retry     Retry
}

// Retry is the retry block of an output: the delays of its relay.
type Retry struct {
	Min    time.Duration
	Max    time.Duration
	Jitter float64
}
