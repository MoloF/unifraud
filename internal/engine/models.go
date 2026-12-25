package engine

import (
	"context"
	"errors"
	"fmt"

	"github.com/MoloF/unifraud/internal/model"
	"github.com/MoloF/unifraud/internal/store"
)

func (e *Engine) modelOptions() model.Options {
	return model.Options{Store: e.store, Log: e.log, Now: e.now, Workers: e.workers, MaxBundle: model.MaxBundle}
}

// hold takes the token of the changes that are prepared outside of the loop, so that
// two of them do not start from the same roles. Its ctx is done with the one of the
// caller and with the loop: Run waits for the token, and then nobody reads the
// storage any more. release gives the token back.
func (e *Engine) hold(caller context.Context) (ctx context.Context, release func(), err error) {
	select {
	case e.reloading <- struct{}{}:
	case <-caller.Done():
		return nil, nil, caller.Err()
	case <-e.stopped:
		return nil, nil, errStopped
	}
	ctx, cancel := context.WithCancelCause(caller)
	go func() {
		select {
		case <-e.stopped:
			cancel(errStopped)
		case <-ctx.Done():
		}
	}()
	return ctx, func() { cancel(nil); <-e.reloading }, nil
}

// refuse returns the error of what was prepared outside of the loop. A storage that has
// failed there ends the loop too: the loop works with a storage it can trust, or not at
// all.
func (e *Engine) refuse(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if !errors.Is(err, store.ErrGet) {
		return err
	}
	return e.do(ctx, func(context.Context, context.Context) (refused, fatal error) { return nil, err })
}

// prepareModels gives every pipeline of a new setup its models. A pipeline that works
// already keeps the ones it has, and prepared has what they need to follow its new
// description; the models of the others are read from the storage. Nothing in force is
// changed.
func (e *Engine) prepareModels(ctx context.Context, next *setup) (models map[string]*model.Models, prepared map[string]*model.Prepared, err error) {
	models, prepared = make(map[string]*model.Models), make(map[string]*model.Prepared)
	for _, p := range next.pipelines {
		name := p.file.Name
		described := model.Describe(p.file, p.schemaHash, p.features)
		if p.models = e.models[name]; p.models != nil {
			prepared[name], err = p.models.Prepare(ctx, described)
		} else {
			p.models, err = model.Open(ctx, e.modelOptions(), described)
		}
		if err != nil {
			return nil, nil, fmt.Errorf("pipeline %s: models: %w", name, err)
		}
		models[name] = p.models
	}
	return models, prepared, nil
}

// switchModels puts the descriptions of a new setup in force at the pipelines that go
// on working, and lets go of the models of the ones that are gone.
func (e *Engine) switchModels(prepared map[string]*model.Prepared) {
	for _, p := range e.setup.pipelines {
		if next := prepared[p.file.Name]; next != nil {
			p.models.Follow(next)
		} else {
			p.models.Close()
		}
	}
}

// plans tell the trainer when to train the pipelines.
func (s *setup) plans() []model.Plan {
	plans := make([]model.Plan, len(s.pipelines))
	for i, p := range s.pipelines {
		plans[i] = model.Plan{Pipeline: p.file.Name, Algo: p.file.Model.Algo, Every: p.file.Model.Train.Every}
		if last := p.models.Set().LastTrain; last != nil {
			plans[i].Last = last.At
		}
	}
	return plans
}

// modelAction is a change of the models of a pipeline.
type modelAction struct {
	// prepare finds the version and checks it, beside the loop. It may give none.
	prepare func(ctx context.Context, m *model.Models) (*model.Candidate, error)
	// put fills the batch of the change, in the loop. An error is a refusal.
	put func(m *model.Models, writes *store.Batch, candidate *model.Candidate) (*model.Change, error)
}

// changeModels brings an action to its end and returns what the pipeline scores by from
// the next batch on. With an error nothing is changed; store.ErrGet in it tells that Run
// ends with it too.
func (e *Engine) changeModels(ctx context.Context, pipeline string, action modelAction) (*model.Set, error) {
	ctx, release, err := e.hold(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	models := e.models[pipeline]
	if models == nil {
		return nil, noPipeline(pipeline)
	}
	candidate, err := action.prepare(ctx, models)
	if err != nil {
		return nil, e.refuse(ctx, err)
	}
	var set *model.Set
	err = e.do(ctx, func(ctx, _ context.Context) (refused, fatal error) {
		p, err := e.pipelineOf(pipeline)
		if err != nil {
			return err, nil
		}
		writes := store.NewBatch()
		change, err := action.put(p.models, writes, candidate)
		if err != nil {
			return err, nil
		}
		if refused, fatal := e.commit(ctx, writes); refused != nil || fatal != nil {
			return refused, fatal
		}
		change.Install()
		set = p.models.Set()
		return nil, nil
	})
	if err != nil {
		if candidate != nil {
			candidate.Close()
		}
		return nil, err
	}
	return set, nil
}

// RegisterModel checks a bundle and gives its version a role: the first model of a
// pipeline becomes the champion when the config lets it, any other one a challenger.
func (e *Engine) RegisterModel(ctx context.Context, pipeline string, bundle []byte) (version string, err error) {
	_, err = e.changeModels(ctx, pipeline, modelAction{
		prepare: func(ctx context.Context, m *model.Models) (*model.Candidate, error) {
			candidate, err := m.Check(ctx, bundle)
			if err == nil {
				version = candidate.Version
			}
			return candidate, err
		},
		put: func(m *model.Models, writes *store.Batch, candidate *model.Candidate) (*model.Change, error) {
			return m.Register(writes, candidate)
		},
	})
	if err != nil {
		return "", err
	}
	return version, nil
}

// PromoteModel makes a challenger or an archived version the champion of a pipeline.
func (e *Engine) PromoteModel(ctx context.Context, pipeline, version string) error {
	return e.promote(ctx, pipeline, func(*model.Set) (string, error) { return version, nil })
}

// RollbackModel brings back the champion before the one of now. The two change places:
// the second call undoes the first.
func (e *Engine) RollbackModel(ctx context.Context, pipeline string) error {
	return e.promote(ctx, pipeline, func(set *model.Set) (string, error) {
		if set.Previous == "" {
			return "", errNoPrevious
		}
		return set.Previous, nil
	})
}

var errNoPrevious = errors.New("the pipeline had no champion before this one")

func (e *Engine) promote(ctx context.Context, pipeline string, choose func(*model.Set) (version string, err error)) error {
	_, err := e.changeModels(ctx, pipeline, modelAction{
		prepare: func(ctx context.Context, m *model.Models) (*model.Candidate, error) {
			version, err := choose(m.Set())
			if err != nil {
				return nil, err
			}
			return m.Candidate(ctx, version)
		},
		put: func(m *model.Models, writes *store.Batch, candidate *model.Candidate) (*model.Change, error) {
			return m.Promote(writes, candidate)
		},
	})
	return err
}

// ArchiveModel sends a challenger to the archive.
func (e *Engine) ArchiveModel(ctx context.Context, pipeline, version string) error {
	_, err := e.changeModels(ctx, pipeline, modelAction{
		prepare: func(ctx context.Context, m *model.Models) (*model.Candidate, error) { return m.Leaver(ctx, version) },
		put: func(m *model.Models, writes *store.Batch, candidate *model.Candidate) (*model.Change, error) {
			return m.Archive(writes, candidate)
		},
	})
	return err
}

// TrainModel asks for a pass of training and does not wait for it. A pipeline that waits
// for its pass already, or is being trained, gets no second one. A request that comes when
// the pass has its model is for the next pass.
func (e *Engine) TrainModel(pipeline string) error {
	return e.trainer.Request(pipeline)
}

// beginPass tells the trainer what a pipeline is at the beginning of its pass.
func (e *Engine) beginPass(ctx context.Context, pipeline string) (model.Job, error) {
	var job model.Job
	err := e.do(ctx, func(context.Context, context.Context) (refused, fatal error) {
		p, err := e.pipelineOf(pipeline)
		if err != nil {
			return err, nil
		}
		job = model.Job{Pipeline: p.models.Set().Pipeline, FlagAt: p.policy.flagAt}
		return nil, nil
	})
	return job, err
}

// finishPass checks what a pass of training has made and writes how the pass ended. Of
// a pipeline that is gone meanwhile nothing is written.
func (e *Engine) finishPass(ctx context.Context, pipeline string, pass model.Pass) (*model.LastTrain, error) {
	last, err := e.writePass(ctx, pipeline, pass)
	if errors.Is(err, store.ErrBatchTooBig) {
		// The bundle does not go into the storage, and the end of the pass does.
		last, err = e.writePass(ctx, pipeline, model.Pass{Status: model.StatusFailed, Reason: err.Error()})
	}
	if err != nil {
		return nil, err
	}
	e.counters.addPass(pipeline, last.Status)
	return last, nil
}

func (e *Engine) writePass(ctx context.Context, pipeline string, pass model.Pass) (*model.LastTrain, error) {
	set, err := e.changeModels(ctx, pipeline, modelAction{
		prepare: func(ctx context.Context, m *model.Models) (*model.Candidate, error) {
			if pass.Status != model.StatusDone {
				return nil, nil
			}
			candidate, err := m.Check(ctx, pass.Bundle)
			if err != nil && ctx.Err() == nil {
				pass = model.Pass{Status: model.StatusFailed, Reason: err.Error()}
				return nil, nil
			}
			// A pass that was interrupted writes nothing.
			return candidate, err
		},
		put: func(m *model.Models, writes *store.Batch, candidate *model.Candidate) (*model.Change, error) {
			return m.Finish(writes, pass, candidate)
		},
	})
	if err != nil {
		return nil, err
	}
	return set.LastTrain, nil
}
