package engine

import (
	"maps"
	"sync"

	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/feature"
	"github.com/MoloF/unifraud/internal/model"
	"github.com/MoloF/unifraud/internal/output"
	"github.com/MoloF/unifraud/internal/source"
)

// Counts are the counters of an engine since its start. The names in the maps
// are the ones of the config and of the rules in force: a name that goes takes
// its counters with it.
type Counts struct {
	// Sources has the sources of the config and source.NameHTTP.
	Sources   map[string]SourceCounts
	Routes    map[string]RouteCounts
	Pipelines map[string]PipelineCounts
	// Outputs has the queues of the outputs as they are now.
	Outputs map[string]output.Counts
	// Unmatched is the number of events no pipeline took.
	Unmatched uint64
	// CachedStates is the number of states of keys in memory now.
	CachedStates int
	// WatchdogTrips is the number of times the watchdog found the loop
	// hanging.
	WatchdogTrips uint64
}

// SourceCounts are the counters of a source.
type SourceCounts struct {
	// Records is the number of records the loop has processed.
	Records uint64
	source.Counts
}

// RouteCounts are the counters of a route.
type RouteCounts struct {
	Events uint64
	Labels uint64
}

// PipelineCounts are the counters of a pipeline.
type PipelineCounts struct {
	// WhenErrors is the number of events its condition did not evaluate on.
	WhenErrors uint64
	// Keyless is the number of events without the link that is its key.
	Keyless uint64
	// Duplicates is the number of events it had applied already.
	Duplicates uint64
	Features   map[string]FeatureCounts
	// RuleErrors is the number of events the condition of a rule did not
	// evaluate on.
	RuleErrors map[string]uint64
	// Decisions are counted by their level.
	Decisions map[event.Level]uint64
	// ModelErrors and ModelTimeouts are the numbers of times the champion or a
	// challenger was asked and gave no score. A timeout is not among the errors.
	ModelErrors, ModelTimeouts uint64
	// SchemaMismatches is the number of times one of them was not asked: it was made
	// for other features.
	SchemaMismatches uint64
	Trainings        TrainingCounts
}

// TrainingCounts are the numbers of passes of training by how they ended.
type TrainingCounts struct {
	Done, Skipped, Failed uint64
}

// FeatureCounts are the counters of a feature.
type FeatureCounts struct {
	// Late is the number of events older than its window.
	Late uint64
	// Skips is the number of events whose condition or value it could not
	// use.
	Skips uint64
	// Overflows is the number of values a full set did not take.
	Overflows uint64
	// NonFinite is the number of values that were not finite and became 0.
	NonFinite uint64
}

// counters gather Counts. Nobody holds mu while it waits for the storage, so
// the counters are there also when the loop hangs.
type counters struct {
	mu    sync.Mutex
	total Counts
	// running are the sources at work. They count by themselves, and their
	// numbers join total when they end.
	running map[source.Source]bool
}

func newCounters() *counters {
	return &counters{running: make(map[source.Source]bool)}
}

// follow makes the names of the counters the ones of a setup. A name that stays
// goes on from its numbers.
func (c *counters) follow(s *setup) {
	c.mu.Lock()
	defer c.mu.Unlock()
	old := c.total
	c.total.Sources = map[string]SourceCounts{source.NameHTTP: old.Sources[source.NameHTTP]}
	for i := range s.config.Sources {
		name := s.config.Sources[i].Name
		c.total.Sources[name] = old.Sources[name]
	}
	c.total.Routes = make(map[string]RouteCounts)
	for i := range s.config.Routes {
		name := s.config.Routes[i].Name
		c.total.Routes[name] = old.Routes[name]
	}
	c.total.Pipelines = make(map[string]PipelineCounts)
	for _, p := range s.pipelines {
		before := old.Pipelines[p.file.Name]
		now := before
		now.Features = make(map[string]FeatureCounts)
		for _, name := range p.features {
			now.Features[name] = before.Features[name]
		}
		now.RuleErrors = make(map[string]uint64)
		for _, name := range p.ruleNames() {
			now.RuleErrors[name] = before.RuleErrors[name]
		}
		now.Decisions = make(map[event.Level]uint64)
		for _, level := range event.Levels() {
			now.Decisions[level] = before.Decisions[level]
		}
		c.total.Pipelines[p.file.Name] = now
	}
}

// addWork counts what the records of a wave gave.
func (c *counters) addWork(from string, done []work) {
	c.mu.Lock()
	defer c.mu.Unlock()
	counted := c.total.Sources[from]
	counted.Records += uint64(len(done))
	c.total.Sources[from] = counted
	for i := range done {
		w := &done[i]
		c.total.Unmatched += uint64(w.unmatched)
		for _, item := range w.mapped.Items {
			if item.Event != nil {
				route := c.total.Routes[item.Event.Route]
				route.Events++
				c.total.Routes[item.Event.Route] = route
			} else {
				route := c.total.Routes[item.Label.By]
				route.Labels++
				c.total.Routes[item.Label.By] = route
			}
		}
		for _, r := range w.refusals {
			p := c.total.Pipelines[r.pipeline.file.Name]
			if r.why == keyless {
				p.Keyless++
			} else {
				p.WhenErrors++
			}
			c.total.Pipelines[r.pipeline.file.Name] = p
		}
		for k := range w.jobs {
			c.addJob(&w.jobs[k])
		}
	}
}

func (c *counters) addJob(j *job) {
	p := c.total.Pipelines[j.pipeline.file.Name]
	switch {
	case j.repeated:
		p.Duplicates++
		c.total.Pipelines[j.pipeline.file.Name] = p
	case j.decided:
		p.Decisions[j.verdict.level]++
		if countFailures(&p, j.scores) {
			c.total.Pipelines[j.pipeline.file.Name] = p
		}
	}
	for _, name := range j.failedRules {
		p.RuleErrors[name]++
	}
	for place, counts := range j.features {
		if counts == (feature.Counts{}) {
			continue
		}
		f := p.Features[j.pipeline.features[place]]
		f.Late += uint64(counts.Late)
		f.Skips += uint64(counts.ConditionErrors + counts.Skipped)
		f.Overflows += uint64(counts.Overflows)
		f.NonFinite += uint64(counts.Replaced)
		p.Features[j.pipeline.features[place]] = f
	}
}

// countFailures counts the models that gave no score and tells whether there were any.
func countFailures(p *PipelineCounts, scores []model.Scored) bool {
	failed := false
	for i := range scores {
		switch scores[i].Failure {
		case "":
			continue
		case model.FailureSchema:
			p.SchemaMismatches++
		case model.FailureTimeout:
			p.ModelTimeouts++
		default:
			p.ModelErrors++
		}
		failed = true
	}
	return failed
}

// addPass counts a pass of training. A pipeline that is gone from the config is not
// counted.
func (c *counters) addPass(pipeline, status string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	p, ok := c.total.Pipelines[pipeline]
	if !ok {
		return
	}
	switch status {
	case model.StatusDone:
		p.Trainings.Done++
	case model.StatusSkipped:
		p.Trainings.Skipped++
	case model.StatusFailed:
		p.Trainings.Failed++
	}
	c.total.Pipelines[pipeline] = p
}

func (c *counters) setCachedStates(states int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.total.CachedStates = states
}

func (c *counters) tripped() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.total.WatchdogTrips++
}

// started and ended tell that a source works and that it does not any more.
func (c *counters) started(s source.Source) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.running[s] = true
}

func (c *counters) ended(s source.Source) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.running, s)
	addRunning(c.total.Sources, s)
}

// addRunning adds the counters of a source to the ones under its name. A name
// that is gone from the config is not counted.
func addRunning(counted map[string]SourceCounts, s source.Source) {
	total, ok := counted[s.Name()]
	if !ok {
		return
	}
	now := s.Counts()
	total.Skipped += now.Skipped
	total.DLQ += now.DLQ
	total.DLQCopyErrors += now.DLQCopyErrors
	total.OffsetResets += now.OffsetResets
	counted[s.Name()] = total
}

func (c *counters) snapshot() Counts {
	c.mu.Lock()
	defer c.mu.Unlock()
	copied := c.total
	copied.Sources = maps.Clone(copied.Sources)
	for s := range c.running {
		addRunning(copied.Sources, s)
	}
	copied.Routes = maps.Clone(copied.Routes)
	copied.Pipelines = maps.Clone(copied.Pipelines)
	for name, p := range copied.Pipelines {
		p.Features = maps.Clone(p.Features)
		p.RuleErrors = maps.Clone(p.RuleErrors)
		p.Decisions = maps.Clone(p.Decisions)
		copied.Pipelines[name] = p
	}
	return copied
}
