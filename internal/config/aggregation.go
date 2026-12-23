package config

// The aggregations of features, as the key agg names them.
const (
	AggCount        = "count"
	AggSum          = "sum"
	AggAvg          = "avg"
	AggMin          = "min"
	AggMax          = "max"
	AggStddev       = "stddev"
	AggDistinct     = "distinct"
	AggEntropy      = "entropy"
	AggIntervalMean = "interval_mean"
	AggIntervalCV   = "interval_cv"
	AggLast         = "last"
	AggValue        = "value"
	AggSinceLast    = "since_last"
	AggAge          = "age"
)

// TransformLog1p is the one transform of a feature.
const TransformLog1p = "log1p"

// Aggregation tells which keys a feature with the aggregation has.
type Aggregation struct {
	Name string
	// NeedsValue and NeedsWindow tell that the key is required; without them
	// the key is a mistake in the config.
	NeedsValue  bool
	NeedsWindow bool
}

// aggregations is the closed set, in the order of the spec.
var aggregations = []Aggregation{
	{Name: AggCount, NeedsWindow: true},
	{Name: AggSum, NeedsValue: true, NeedsWindow: true},
	{Name: AggAvg, NeedsValue: true, NeedsWindow: true},
	{Name: AggMin, NeedsValue: true, NeedsWindow: true},
	{Name: AggMax, NeedsValue: true, NeedsWindow: true},
	{Name: AggStddev, NeedsValue: true, NeedsWindow: true},
	{Name: AggDistinct, NeedsValue: true, NeedsWindow: true},
	{Name: AggEntropy, NeedsValue: true, NeedsWindow: true},
	{Name: AggIntervalMean, NeedsWindow: true},
	{Name: AggIntervalCV, NeedsWindow: true},
	{Name: AggLast, NeedsValue: true},
	{Name: AggValue, NeedsValue: true},
	{Name: AggSinceLast},
	{Name: AggAge},
}

// LookupAggregation returns the aggregation of a name, or false when there is
// none.
func LookupAggregation(name string) (Aggregation, bool) {
	for _, aggregation := range aggregations {
		if aggregation.Name == name {
			return aggregation, true
		}
	}
	return Aggregation{}, false
}

func aggregationNames() []string {
	names := make([]string, 0, len(aggregations))
	for _, aggregation := range aggregations {
		names = append(names, aggregation.Name)
	}
	return names
}
