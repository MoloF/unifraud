package feature

import (
	"cmp"
	"hash/fnv"
	"math"
	"slices"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/exprx"
)

// Counts is what the last call of a Run met in one feature that the
// administrator has to see. Each is 0 or 1: a call is one event or one read.
type Counts struct {
	// Late is an event older than the window of the feature.
	Late int
	// ConditionErrors is a "when" that did not evaluate or gave something
	// else than a boolean; the event is then not selected.
	ConditionErrors int
	// Skipped is an event whose "value" does not fit the aggregation.
	Skipped int
	// Overflows is a new value that a full set did not take.
	Overflows int
	// Replaced is a result that was not a finite number and became 0.
	Replaced int
}

// Run applies events to the states of keys and reads vectors. It holds the
// buffers of that work and belongs to one goroutine; what it returns is valid
// until its next call.
type Run struct {
	set    *Set
	vars   exprx.EventVars
	vector []float64
	counts []Counts
	// current is what the event of this call gave to each feature.
	current []current
	// derived are the features the expressions of derived ones read.
	derived exprx.DerivedVars
	// values is the union of the sets of a window.
	values []ValueCount
}

// current is the event of the call as a feature sees it.
type current struct {
	// selected tells that the feature took the event.
	selected bool
	number   float64
	// hadTime and time are the remembered time before the event.
	hadTime bool
	time    time.Time
}

// NewRun returns a Run over the features.
func (s *Set) NewRun() *Run {
	return &Run{
		set:     s,
		vector:  make([]float64, len(s.features)),
		counts:  make([]Counts, len(s.features)),
		current: make([]current, len(s.features)),
		derived: exprx.DerivedVars{F: make(map[string]float64, len(s.features))},
	}
}

// Counts returns the counters of the last call, one for each feature.
func (r *Run) Counts() []Counts {
	return r.counts
}

// Apply gives an event to the features and returns the vector after it. now
// is the latest time of the events of the key, this one too. The buckets the
// windows have left behind are freed in every feature, whether or not it took
// the event: so the states depend on the events alone, not on how long they
// stayed in memory.
func (r *Run) Apply(states []State, ev *event.Event, now time.Time) []float64 {
	clear(r.counts)
	clear(r.current)
	r.vars = exprx.VarsOfEvent(*ev)
	for i := range r.set.features {
		feature := &r.set.features[i]
		if feature.expr != nil {
			continue
		}
		var state *State
		if feature.state >= 0 {
			state = &states[feature.state]
			state.expire(feature.window.oldestOr(now))
		}
		if feature.selects(ev.Type) && r.condition(feature, &r.counts[i]) {
			r.fold(i, feature, state, ev.Time, now)
		}
	}
	// The event is not held after the call.
	r.vars = exprx.EventVars{}
	return r.read(states, now)
}

// Read returns the vector of a key at a moment without an event.
func (r *Run) Read(states []State, now time.Time) []float64 {
	clear(r.counts)
	clear(r.current)
	return r.read(states, now)
}

// oldestOr is oldest for any feature: a feature without a window has no
// buckets, and any index does.
func (w window) oldestOr(now time.Time) int64 {
	if w.width == 0 {
		return 0
	}
	return w.oldest(now)
}

// condition evaluates the "when" of a feature. nil is false: the data does
// not have the field.
func (r *Run) condition(feature *compiled, counts *Counts) bool {
	if feature.when == nil {
		return true
	}
	selected, err := feature.when.EvalBool(&r.vars)
	if err != nil {
		counts.ConditionErrors++
		return false
	}
	return selected
}

// fold gives a selected event to a feature.
func (r *Run) fold(place int, feature *compiled, state *State, at, now time.Time) {
	counts, current := &r.counts[place], &r.current[place]
	index := int64(0)
	if feature.window.width > 0 {
		index = feature.window.index(at)
		if index < feature.window.oldest(now) {
			// The event leaves the feature as it is, the remembered time of
			// an interval too.
			counts.Late++
			return
		}
	}
	var number float64
	var hash uint64
	switch feature.agg {
	case config.AggDistinct, config.AggEntropy:
		var ok bool
		if hash, ok = r.category(feature); !ok {
			counts.Skipped++
			return
		}
	default:
		if feature.value == nil {
			break
		}
		var ok bool
		if number, ok = r.number(feature); !ok {
			counts.Skipped++
			return
		}
	}
	current.selected = true
	current.number = number

	switch feature.agg {
	case config.AggCount:
		bucket, _ := state.bucket(index)
		bucket.Count++
	case config.AggSum, config.AggAvg:
		bucket, _ := state.bucket(index)
		bucket.Count++
		bucket.Total += number
	case config.AggStddev:
		bucket, _ := state.bucket(index)
		bucket.addSquare(number)
	case config.AggMin:
		if bucket, isNew := state.bucket(index); isNew || number < bucket.Total {
			bucket.Total = number
		}
	case config.AggMax:
		if bucket, isNew := state.bucket(index); isNew || number > bucket.Total {
			bucket.Total = number
		}
	case config.AggDistinct, config.AggEntropy:
		bucket, _ := state.bucket(index)
		if !bucket.addValue(hash) {
			counts.Overflows++
		}
	case config.AggIntervalMean, config.AggIntervalCV:
		if state.Seen && at.Before(state.Time) {
			return
		}
		if state.Seen {
			bucket, _ := state.bucket(index)
			bucket.addSquare(secondsBetween(state.Time, at))
		}
		state.Seen, state.Time = true, at
	case config.AggLast:
		if !state.Seen || !at.Before(state.Time) {
			state.Seen, state.Time, state.Number = true, at, number
		}
	case config.AggSinceLast:
		current.hadTime, current.time = state.Seen, state.Time
		if !state.Seen || at.After(state.Time) {
			state.Seen, state.Time = true, at
		}
	case config.AggAge:
		if !state.Seen || at.Before(state.Time) {
			state.Seen, state.Time = true, at
		}
	}
}

// number evaluates the "value" of a numeric aggregation. Only a finite number
// fits: a string with a number in it is not read as one.
func (r *Run) number(feature *compiled) (float64, bool) {
	value, err := feature.value.Eval(&r.vars)
	if err != nil {
		return 0, false
	}
	number, ok := exprx.ToFloat(value)
	return number, ok && isFinite(number)
}

// category evaluates the "value" of distinct or entropy and hashes its string
// form. Any scalar fits: a string, a finite number or a boolean.
func (r *Run) category(feature *compiled) (uint64, bool) {
	value, err := feature.value.Eval(&r.vars)
	if err != nil {
		return 0, false
	}
	if number, isNumber := exprx.ToFloat(value); isNumber && !isFinite(number) {
		return 0, false
	}
	text, ok := exprx.ScalarText(value)
	if !ok {
		return 0, false
	}
	hash := fnv.New64a()
	// Write of a hash never fails.
	_, _ = hash.Write([]byte(text))
	return hash.Sum64(), true
}

func isFinite(number float64) bool {
	return !math.IsNaN(number) && !math.IsInf(number, 0)
}

// addSquare folds a number whose deviation is read later.
func (b *Bucket) addSquare(number float64) {
	b.Count++
	b.Total += number
	b.Squares += number * number
}

// addValue counts a value of a set. A full set takes no new value, and the
// result is then false.
func (b *Bucket) addValue(hash uint64) bool {
	place, found := slices.BinarySearchFunc(b.Values, hash, func(value ValueCount, hash uint64) int {
		return cmp.Compare(value.Hash, hash)
	})
	if found {
		b.Values[place].Count++
		return true
	}
	if len(b.Values) >= MaxValues {
		return false
	}
	b.Values = slices.Insert(b.Values, place, ValueCount{Hash: hash, Count: 1})
	return true
}

// secondsBetween is the time from one moment to another in seconds. It does
// not go through time.Duration, which holds 292 years at most.
func secondsBetween(from, to time.Time) float64 {
	return float64(to.Unix()-from.Unix()) + float64(to.Nanosecond()-from.Nanosecond())/1e9
}

// read counts the vector from the first feature to the last, so that a
// derived feature finds the features above it ready.
func (r *Run) read(states []State, now time.Time) []float64 {
	for i := range r.set.features {
		feature := &r.set.features[i]
		var number float64
		var ok bool
		switch {
		case feature.expr != nil:
			number, ok = r.derive(feature)
		case feature.state >= 0:
			number, ok = r.result(feature, &states[feature.state], &r.current[i], now)
		default:
			number, ok = r.current[i].number, r.current[i].selected
		}
		switch {
		case !ok:
			number = feature.defaultValue
		case feature.log1p:
			number = math.Copysign(math.Log1p(math.Abs(number)), number)
		}
		if !isFinite(number) {
			number = 0
			r.counts[i].Replaced++
		}
		r.vector[i] = number
		r.derived.F[feature.name] = number
	}
	return r.vector
}

// derive evaluates a derived feature. An error and a result that is not a
// number give no result.
func (r *Run) derive(feature *compiled) (float64, bool) {
	value, err := feature.expr.Eval(&r.derived)
	if err != nil {
		return 0, false
	}
	return exprx.ToFloat(value)
}

// result reads a feature with a state, and gives false when it has no data.
func (r *Run) result(feature *compiled, state *State, current *current, now time.Time) (float64, bool) {
	switch feature.agg {
	case config.AggLast:
		return state.Number, state.Seen
	case config.AggAge:
		return max(0, secondsBetween(state.Time, now)), state.Seen
	case config.AggSinceLast:
		// The event itself is already in the state: for it the time goes
		// from the event before.
		if current.selected {
			return max(0, secondsBetween(current.time, now)), current.hadTime
		}
		return max(0, secondsBetween(state.Time, now)), state.Seen
	}
	buckets := state.live(feature.window.oldestOr(now))
	if len(buckets) == 0 {
		return 0, false
	}
	switch feature.agg {
	case config.AggMin, config.AggMax:
		extreme := buckets[0].Total
		for i := range buckets {
			if feature.agg == config.AggMin {
				extreme = min(extreme, buckets[i].Total)
			} else {
				extreme = max(extreme, buckets[i].Total)
			}
		}
		return extreme, true
	case config.AggDistinct:
		return float64(len(r.union(buckets))), true
	case config.AggEntropy:
		return entropy(r.union(buckets)), true
	}
	var count uint64
	var total, squares float64
	for i := range buckets {
		count += buckets[i].Count
		total += buckets[i].Total
		squares += buckets[i].Squares
	}
	n := float64(count)
	switch feature.agg {
	case config.AggCount:
		return n, true
	case config.AggSum:
		return total, true
	case config.AggAvg, config.AggIntervalMean:
		return total / n, true
	case config.AggStddev:
		return deviation(n, total, squares), true
	case config.AggIntervalCV:
		mean := total / n
		if count < 2 {
			return 0, false
		}
		if mean == 0 {
			return 0, true
		}
		return deviation(n, total, squares) / mean, true
	}
	return 0, false
}

func deviation(n, total, squares float64) float64 {
	mean := total / n
	return math.Sqrt(max(0, squares/n-mean*mean))
}

// union merges the sets of the buckets. The result is in the order of the
// hashes, so that a sum over it does not depend on the order of the events.
func (r *Run) union(buckets []Bucket) []ValueCount {
	r.values = r.values[:0]
	for i := range buckets {
		r.values = append(r.values, buckets[i].Values...)
	}
	if len(buckets) == 1 {
		return r.values
	}
	slices.SortFunc(r.values, func(a, b ValueCount) int {
		return cmp.Compare(a.Hash, b.Hash)
	})
	merged := r.values[:0]
	for _, value := range r.values {
		if last := len(merged) - 1; last >= 0 && merged[last].Hash == value.Hash {
			merged[last].Count += value.Count
			continue
		}
		merged = append(merged, value)
	}
	return merged
}

// entropy is the entropy of Shannon in bits.
func entropy(values []ValueCount) float64 {
	var total uint64
	for _, value := range values {
		total += value.Count
	}
	var bits float64
	for _, value := range values {
		share := float64(value.Count) / float64(total)
		bits -= share * math.Log2(share)
	}
	return bits
}
