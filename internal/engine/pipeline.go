package engine

import (
	"context"
	"fmt"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/exprx"
	"github.com/MoloF/unifraud/internal/model"
	"github.com/MoloF/unifraud/internal/output"
	"github.com/MoloF/unifraud/internal/route"
	"github.com/MoloF/unifraud/internal/rule"
	"github.com/MoloF/unifraud/internal/state"
)

// setup is what a config gives the loop to work by. A batch is processed by
// one setup whole.
type setup struct {
	config *config.Config
	routes *route.Set
	// pipelines are in the order of the config.
	pipelines []*pipeline
}

// newSetup compiles the routes and the pipelines of a config, all but what
// also depends on the storage, see Engine.join and Engine.prepareModels.
func newSetup(cfg *config.Config) (*setup, error) {
	routes, err := route.New(cfg.Routes, cfg.Engine.MaxBatch)
	if err != nil {
		return nil, err
	}
	s := &setup{config: cfg, routes: routes}
	for i := range cfg.Pipelines {
		p, err := newPipeline(&cfg.Pipelines[i])
		if err != nil {
			return nil, fmt.Errorf("pipeline %s: %w", cfg.Pipelines[i].Name, err)
		}
		s.pipelines = append(s.pipelines, p)
	}
	return s, nil
}

// pipeline returns a pipeline by its name, or nil.
func (s *setup) pipeline(name string) *pipeline {
	for _, p := range s.pipelines {
		if p.file.Name == name {
			return p
		}
	}
	return nil
}

// pipeline is a pipeline at work. It belongs to the loop, and the workers read
// it while the loop waits for them.
type pipeline struct {
	file *config.Pipeline
	// when is nil when the file sets none.
	when  *exprx.Program
	state *state.Pipeline
	// features are the names of the places of the vector.
	features   []string
	schemaHash string

	rules *rule.Set
	// overlay and override are what the storage holds over the file.
	overlay      rule.Overlay
	rulesVersion int64
	override     Override
	policy       policy

	cache *state.Cache
	// models stay with the name of the pipeline from one config to another. A copy
	// of the pipeline has the same ones.
	models *model.Models
	// decisions are the queues of the outputs that take the decisions of the
	// pipeline.
	decisions output.Targets
}

func newPipeline(file *config.Pipeline) (*pipeline, error) {
	p := &pipeline{file: file}
	var err error
	if file.When != "" {
		if p.when, err = exprx.Compile(file.When, exprx.ScopeEvent, nil); err != nil {
			return nil, fmt.Errorf("when: %w", err)
		}
	}
	if p.state, err = state.NewPipeline(file); err != nil {
		return nil, err
	}
	schema := p.state.Features().Schema()
	p.schemaHash = schema.Hash
	for _, feature := range schema.Features {
		p.features = append(p.features, feature.Name)
	}
	return p, nil
}

// setRules puts an overlay over the rules of the file. With an error nothing
// is changed.
func (p *pipeline) setRules(overlay rule.Overlay, version int64) error {
	rules, err := rule.Compile(p.file.Rules, overlay, p.features)
	if err != nil {
		return fmt.Errorf("pipeline %s: %w", p.file.Name, err)
	}
	p.rules, p.overlay, p.rulesVersion = rules, overlay, version
	return nil
}

// setPolicy puts an override over the policy of the file. With an error
// nothing is changed.
func (p *pipeline) setPolicy(override Override) error {
	merged, err := newPolicy(&p.file.Policy, override)
	if err != nil {
		return fmt.Errorf("pipeline %s: %w", p.file.Name, err)
	}
	p.policy, p.override = merged, override
	return nil
}

// ruleNames are the names of all the rules the pipeline counts errors of.
func (p *pipeline) ruleNames() []string {
	names := make([]string, 0, len(p.file.Rules)+len(p.overlay.Added))
	for i := range p.file.Rules {
		names = append(names, p.file.Rules[i].Name)
	}
	for i := range p.overlay.Added {
		names = append(names, p.overlay.Added[i].Name)
	}
	return names
}

// choice is what a pipeline says about an event.
type choice int

const (
	// notTaken is an event the pipeline has nothing to do with.
	notTaken choice = iota
	// taken is an event the pipeline applies.
	taken
	// keyless is an event without the link that is the key.
	keyless
	// whenFailed is an event the condition did not evaluate on.
	whenFailed
)

// choose decides whether the pipeline takes an event and under which key.
func (p *pipeline) choose(ev *event.Event) (string, choice) {
	if p.file.EntityType != "" && ev.Entity.Type != p.file.EntityType {
		return "", notTaken
	}
	if !matches(p.file.On, ev.Type) {
		return "", notTaken
	}
	key, ok := p.state.KeyOf(ev)
	if !ok {
		return "", keyless
	}
	if p.when != nil {
		vars := exprx.VarsOfEvent(*ev)
		ok, err := p.when.EvalBool(&vars)
		if err != nil {
			return "", whenFailed
		}
		if !ok {
			return "", notTaken
		}
	}
	return key, taken
}

// scores tells whether the pipeline decides on the events of a type.
func (p *pipeline) scores(eventType string) bool {
	return matches(p.file.ScoreOn, eventType)
}

// matches tells whether a type of event fits one of the patterns. No patterns
// mean every type.
func matches(patterns []string, eventType string) bool {
	if len(patterns) == 0 {
		return true
	}
	for _, pattern := range patterns {
		if config.MatchGlob(pattern, eventType) {
			return true
		}
	}
	return false
}

// join puts over the pipelines of a new setup what the storage holds for them:
// the overlays of rules and the overrides of policies. The pipelines that work
// already have both in memory. With an error the new setup is of no use, and
// the one in force is as it was; store.ErrGet tells that the storage has failed.
func (e *Engine) join(ctx context.Context, next *setup) error {
	for _, p := range next.pipelines {
		var overlay rule.Overlay
		var version int64
		var override Override
		if e.setup != nil && e.setup.pipeline(p.file.Name) != nil {
			working := e.setup.pipeline(p.file.Name)
			overlay, version, override = working.overlay, working.rulesVersion, working.override
		} else {
			var err error
			if overlay, version, err = rule.Read(ctx, e.store, p.file.Name); err != nil {
				return err
			}
			if override, err = readOverride(ctx, e.store, p.file.Name); err != nil {
				return err
			}
		}
		if err := p.setRules(overlay, version); err != nil {
			return err
		}
		if err := p.setPolicy(override); err != nil {
			return err
		}
	}
	return nil
}

// install makes a joined setup the one in force. A pipeline that goes on
// working keeps its cache of states.
func (e *Engine) install(next *setup) {
	for _, p := range next.pipelines {
		if e.setup != nil && e.setup.pipeline(p.file.Name) != nil {
			p.cache = e.setup.pipeline(p.file.Name).cache
			p.cache.SetPipeline(p.state)
		} else {
			p.cache = state.NewCache(p.state, e.store, e.workers, e.fixed.Storage.CacheEntities)
		}
		p.decisions = e.outbox.Targets(next.config.Outputs, output.KindDecision, p.file.Name)
	}
	e.outbox.Follow(next.config.Outputs)
	e.trainer.Follow(next.plans())
	e.setup = next
	e.counters.follow(next)
	e.countStates()
}

// countStates tells the counters how many states the caches hold.
func (e *Engine) countStates() {
	states := 0
	for _, p := range e.setup.pipelines {
		states += p.cache.Len()
	}
	e.counters.setCachedStates(states)
}
