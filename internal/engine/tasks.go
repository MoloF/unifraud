package engine

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/output"
	"github.com/MoloF/unifraud/internal/rule"
	"github.com/MoloF/unifraud/internal/source"
	"github.com/MoloF/unifraud/internal/store"
)

// task is a unit of work that comes from an administrator and not from a
// stream. The loop performs it between two batches.
type task struct {
	// run does the work. refused means that nothing is changed and the loop
	// goes on, fatal that the process must end: the storage has failed.
	// reading is the context of the sources and the relays the task starts.
	run func(ctx, reading context.Context) (refused, fatal error)
	// answer takes one of the two; it has a place to lie in.
	answer chan error
}

func (t *task) perform(ctx, reading context.Context) error {
	refused, fatal := t.run(ctx, reading)
	if fatal != nil {
		fatal = fmt.Errorf("control task: %w", fatal)
		t.answer <- fatal
		return fatal
	}
	t.answer <- refused
	return nil
}

// do hands a task over to the loop and waits for its end. Until the loop takes
// the task, ctx stops the waiting. A task that is taken is brought to its end,
// and the caller must learn how it ended.
func (e *Engine) do(ctx context.Context, run func(ctx, reading context.Context) (refused, fatal error)) error {
	t := &task{run: run, answer: make(chan error, 1)}
	select {
	case e.tasks <- t:
		return <-t.answer
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-e.stopped:
		return errStopped
	}
}

// SetOverlay replaces the overlay of the rules of a pipeline and returns its
// version. The new rules work from the next batch on. An overlay that does not
// compile together with the rules of the file, or that turns off a rule the
// file does not have, changes nothing: the error names the rule. Time of the
// overlay is set here. The caller does not change the overlay later.
func (e *Engine) SetOverlay(ctx context.Context, pipeline string, overlay rule.Overlay) (int64, error) {
	var version int64
	err := e.do(ctx, func(ctx, _ context.Context) (refused, fatal error) {
		p, err := e.pipelineOf(pipeline)
		if err != nil {
			return err, nil
		}
		if err := overlay.CheckDisabled(p.file.Rules); err != nil {
			return fmt.Errorf("pipeline %s: %w", pipeline, err), nil
		}
		// The new rules are put into a copy: a pipeline works by them only
		// when the storage has them.
		next := *p
		overlay.Time = e.now()
		if err := next.setRules(overlay, p.rulesVersion+1); err != nil {
			return err, nil
		}
		writes := store.NewBatch()
		if err := rule.Put(writes, pipeline, next.rulesVersion, overlay); err != nil {
			return err, nil
		}
		if refused, fatal := e.commit(ctx, writes); refused != nil || fatal != nil {
			return refused, fatal
		}
		*p = next
		e.counters.follow(e.setup)
		version = p.rulesVersion
		return nil, nil
	})
	return version, err
}

// SetOverride replaces the override of the policy of a pipeline, from the next
// batch on. An empty one gives the pipeline the values of the file back. When
// the values in force would be wrong, nothing is changed and the error names
// the field.
func (e *Engine) SetOverride(ctx context.Context, pipeline string, override Override) error {
	return e.do(ctx, func(ctx, _ context.Context) (refused, fatal error) {
		p, err := e.pipelineOf(pipeline)
		if err != nil {
			return err, nil
		}
		next := *p
		if err := next.setPolicy(override); err != nil {
			return err, nil
		}
		writes := store.NewBatch()
		if err := putOverride(writes, pipeline, override); err != nil {
			return err, nil
		}
		if refused, fatal := e.commit(ctx, writes); refused != nil || fatal != nil {
			return refused, fatal
		}
		*p = next
		return nil, nil
	})
}

func (e *Engine) pipelineOf(name string) (*pipeline, error) {
	if p := e.setup.pipeline(name); p != nil {
		return p, nil
	}
	return nil, noPipeline(name)
}

func noPipeline(name string) error {
	return fmt.Errorf("the config has no pipeline %q", name)
}

// Reload puts a new config in the place of the one in force, whole and from
// the next batch on. With an error nothing is changed; store.ErrGet in it tells
// that Run ends with it too. The sections server, storage and engine hold until
// a new start: a config that changes them is refused.
//
// A source whose description is changed is stopped, and another one goes on
// from its position. The HTTP intake stays. The same is with an output: another
// relay goes on with its queue. A change of its filters alone acts on the new
// messages, and the relay stays.
//
// The models of a pipeline stay with its name. With other features they are not asked,
// and when the features come back they are asked again.
func (e *Engine) Reload(ctx context.Context, cfg *config.Config) error {
	ctx, release, err := e.hold(ctx)
	if err != nil {
		return err
	}
	defer release()
	if keys := changedKeys(e.fixed, cfg); len(keys) > 0 {
		return fmt.Errorf("%s: changed, and this takes a restart of the process", strings.Join(keys, ", "))
	}
	// What needs nothing of the loop is made here, while batches go on.
	next, err := newSetup(cfg)
	if err != nil {
		return err
	}
	feeds, sources, err := e.prepareSources(cfg, e.feeds)
	if err != nil {
		return err
	}
	relays, err := e.prepareRelays(cfg.Outputs, e.outputs)
	if err != nil {
		return err
	}
	models, prepared, err := e.prepareModels(ctx, next)
	if err != nil {
		return e.refuse(ctx, err)
	}
	err = e.do(ctx, func(ctx, reading context.Context) (refused, fatal error) {
		err := e.join(ctx, next)
		if errors.Is(err, store.ErrGet) {
			return nil, err
		}
		if err != nil {
			return err, nil
		}
		e.switchModels(prepared)
		e.install(next)
		e.switchSources(reading, feeds, sources)
		e.switchRelays(reading, cfg.Outputs, relays)
		return nil, nil
	})
	if err != nil {
		return err
	}
	e.feeds, e.outputs, e.models = feeds, cfg.Outputs, models
	return nil
}

// changedKeys returns the keys of the config that differ and that hold until
// the end of the process. The values are not told: some of them are secrets.
func changedKeys(old, next *config.Config) []string {
	var keys []string
	for _, field := range []struct {
		key       string
		old, next any
	}{
		{"server.listen", old.Server.Listen, next.Server.Listen},
		{"server.admin_token", old.Server.AdminToken, next.Server.AdminToken},
		{"storage.path", old.Storage.Path, next.Storage.Path},
		{"storage.in_memory", old.Storage.InMemory, next.Storage.InMemory},
		{"storage.fsync", old.Storage.Fsync, next.Storage.Fsync},
		{"storage.decision_ttl", old.Storage.DecisionTTL, next.Storage.DecisionTTL},
		{"storage.dlq_ttl", old.Storage.DLQTTL, next.Storage.DLQTTL},
		{"storage.memtable_mb", old.Storage.MemtableMB, next.Storage.MemtableMB},
		{"storage.block_cache_mb", old.Storage.BlockCacheMB, next.Storage.BlockCacheMB},
		{"storage.gc_every", old.Storage.GCEvery, next.Storage.GCEvery},
		{"storage.cache_entities", old.Storage.CacheEntities, next.Storage.CacheEntities},
		{"engine.workers", old.Engine.Workers, next.Engine.Workers},
		{"engine.max_batch", old.Engine.MaxBatch, next.Engine.MaxBatch},
		{"engine.linger", old.Engine.Linger, next.Engine.Linger},
		{"engine.watchdog", old.Engine.Watchdog, next.Engine.Watchdog},
	} {
		if field.old != field.next {
			keys = append(keys, field.key)
		}
	}
	return keys
}

// feed is what a source of the config reads and how: a source with another feed
// is another source.
type feed struct {
	described config.Source
	topics    []string
}

// prepareSources makes the sources of a config that are not at work with the
// same feed. feeds are the feeds of all the sources of the config.
func (e *Engine) prepareSources(cfg *config.Config, working map[string]feed) (feeds map[string]feed, sources []source.Source, err error) {
	feeds = make(map[string]feed, len(cfg.Sources))
	for i := range cfg.Sources {
		described := &cfg.Sources[i]
		next := feed{described: *described, topics: config.Subscription(described, cfg.Routes)}
		feeds[described.Name] = next
		if old, ok := working[described.Name]; ok && reflect.DeepEqual(old, next) {
			continue
		}
		prepared, err := e.newSource(described, next.topics, e.sourceOptions())
		if err != nil {
			return nil, nil, err
		}
		sources = append(sources, prepared)
	}
	return feeds, sources, nil
}

// switchSources stops the sources that are not in feeds or have another one,
// and starts the new ones.
func (e *Engine) switchSources(reading context.Context, feeds map[string]feed, sources []source.Source) {
	retire(e.slots,
		func(name string) bool { _, ok := feeds[name]; return ok },
		func(name string) bool {
			return slices.ContainsFunc(sources, func(s source.Source) bool { return s.Name() == name })
		})
	for _, next := range sources {
		e.slots[next.Name()] = e.startSource(reading, next, e.slots[next.Name()])
	}
}

// prepareRelays makes the relays of the outputs that are not at work with the
// same description. The filters are not the business of a relay.
func (e *Engine) prepareRelays(outputs, working []config.Output) ([]*output.Relay, error) {
	var relays []*output.Relay
	for i := range outputs {
		if slices.ContainsFunc(working, func(old config.Output) bool { return sameDelivery(old, outputs[i]) }) {
			continue
		}
		prepared, err := e.outbox.NewRelay(&outputs[i])
		if err != nil {
			return nil, err
		}
		relays = append(relays, prepared)
	}
	return relays, nil
}

func sameDelivery(a, b config.Output) bool {
	a.Kinds, a.Pipelines = b.Kinds, b.Pipelines
	return reflect.DeepEqual(a, b)
}

// switchRelays stops the relays of the outputs that are gone or changed, and
// starts the new ones. The loop waits for none of them: an attempt lasts up to
// the timeout of its output.
func (e *Engine) switchRelays(reading context.Context, outputs []config.Output, relays []*output.Relay) {
	retire(e.relays,
		func(name string) bool {
			return slices.ContainsFunc(outputs, func(o config.Output) bool { return o.Name == name })
		},
		func(name string) bool {
			return slices.ContainsFunc(relays, func(r *output.Relay) bool { return r.Name() == name })
		})
	for _, next := range relays {
		e.relays[next.Name()] = e.startRelay(reading, next, e.relays[next.Name()])
	}
}
