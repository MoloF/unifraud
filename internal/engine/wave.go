package engine

import (
	"context"
	"hash/fnv"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/feature"
	"github.com/MoloF/unifraud/internal/model"
	"github.com/MoloF/unifraud/internal/route"
	"github.com/MoloF/unifraud/internal/rule"
	"github.com/MoloF/unifraud/internal/source"
)

// work is what a record of a batch gives.
type work struct {
	mapped route.Result
	// jobs go in the order of the events of the record and, for one event, of
	// the pipelines in the config.
	jobs []job
	// refusals are the events a pipeline could not judge.
	refusals []refusal
	// unmatched is how many events no pipeline took.
	unmatched int
}

// refusal is an event without the key of a pipeline or one its condition did
// not evaluate on.
type refusal struct {
	pipeline *pipeline
	why      choice
}

// job is an event in a pipeline that took it. The fields below shard are what
// the worker of the shard found.
type job struct {
	pipeline *pipeline
	event    *event.Event
	key      string
	// wanted tells that a request waits for the decision, of any level.
	wanted bool
	shard  int

	// repeated tells that the event had been applied before; then there is
	// nothing else.
	repeated bool
	storeKey []byte
	value    []byte
	// features has counts of the features only when some of them is not zero.
	features    []feature.Counts
	failedRules []string

	// decided is false for an event outside of score_on.
	decided bool
	verdict verdict
	// vector is there for every decision: whether the reservoir takes it depends on
	// the decisions before it, and only the merge knows them all. set is what the
	// pipeline scores by, and scores are what its members gave, in their order.
	vector []float64
	set    *model.Set
	scores []model.Scored
	// fired is there when hasMessage. The message itself waits for the merge: it
	// repeats the ID of the entity, which may be long, and a wave may hold
	// tens of thousands of decisions.
	fired []*rule.Rule
}

// champion returns the place of the champion among the scores, or -1 when there is no
// champion or it has given no score.
func (j *job) champion() int {
	for i := range j.scores {
		if j.set.Members[i].Role == model.RoleChampion && j.scores[i].Failure == "" {
			return i
		}
	}
	return -1
}

// typical returns the usual ranges of the features by the champion, or nil when it has
// given no score or does not know them.
func (j *job) typical() []model.Range {
	champion := j.champion()
	if champion < 0 {
		return nil
	}
	return j.set.Members[champion].Typical()
}

// hasMessage tells whether the decision goes further than the counters: to the
// storage, to the outputs or to the request that waits for it.
func (j *job) hasMessage() bool {
	return j.decided && (j.verdict.rawLevel != event.LevelNone || j.wanted || j.emitted())
}

// emitted tells whether the decision goes to the outputs. The level counts as the
// mode has capped it: a pipeline that is not trusted yet keeps silent, unless it
// is told to send everything.
func (j *job) emitted() bool {
	return len(j.pipeline.decisions) > 0 && (j.verdict.level != event.LevelNone || j.pipeline.file.Emit == config.EmitAll)
}

// wave processes the next records of a batch, from the one at from on, and
// returns where it stopped. A record may give thousands of events, so the
// records are not taken all at once: when max_batch events are there, the wave
// takes no more records. done takes the results by the numbers of the records.
func (e *Engine) wave(ctx context.Context, b *source.Batch, from int, done []work) (int, error) {
	to := e.mapRecords(b, from, done)
	queues := make([][]*job, e.workers)
	for i := from; i < to; i++ {
		for k := range done[i].jobs {
			j := &done[i].jobs[k]
			queues[j.shard] = append(queues[j.shard], j)
		}
	}
	return to, e.runShards(ctx, queues)
}

// mapRecords maps records in parallel and gives their events to the pipelines.
func (e *Engine) mapRecords(b *source.Batch, from int, done []work) int {
	var next, events atomic.Int64
	next.Store(int64(from))
	var workers sync.WaitGroup
	for range min(e.workers, len(b.Records)-from) {
		workers.Go(func() {
			for events.Load() < int64(e.fixed.Engine.MaxBatch) {
				i := int(next.Add(1)) - 1
				if i >= len(b.Records) {
					return
				}
				done[i] = e.mapRecord(b, i)
				events.Add(int64(len(done[i].mapped.Items)))
			}
		})
	}
	workers.Wait()
	// Every record that a worker has taken is mapped, so they go without a
	// gap.
	return min(int(next.Load()), len(b.Records))
}

func (e *Engine) mapRecord(b *source.Batch, record int) work {
	w := work{mapped: e.setup.routes.Map(b.Records[record])}
	wanted := b.Wants(record)
	for _, item := range w.mapped.Items {
		if item.Event == nil {
			continue
		}
		before := len(w.jobs)
		for _, p := range e.setup.pipelines {
			switch key, chosen := p.choose(item.Event); chosen {
			case taken:
				w.jobs = append(w.jobs, job{pipeline: p, event: item.Event, key: key, wanted: wanted, shard: shardOf(key, e.workers)})
			case keyless, whenFailed:
				w.refusals = append(w.refusals, refusal{pipeline: p, why: chosen})
			}
		}
		if len(w.jobs) == before {
			w.unmatched++
		}
	}
	return w
}

// shardOf returns the shard of a key: all the events of a key go to one worker,
// in their order.
func shardOf(key string, shards int) int {
	hash := fnv.New64a()
	// Write of a hash never fails.
	_, _ = hash.Write([]byte(key))
	return int(hash.Sum64() % uint64(shards))
}

// runShards processes the jobs of every shard in their order, the shards in
// parallel. After an error the shards stop early, and all of them have ended
// when it returns.
func (e *Engine) runShards(ctx context.Context, queues [][]*job) error {
	errs := make([]error, len(queues))
	var failed atomic.Bool
	var workers sync.WaitGroup
	for shard, queue := range queues {
		if len(queue) == 0 {
			continue
		}
		workers.Go(func() {
			buffers := &scratch{features: make(map[string]float64)}
			for _, j := range queue {
				if failed.Load() {
					return
				}
				if errs[shard] = j.run(ctx, buffers); errs[shard] != nil {
					failed.Store(true)
					return
				}
			}
		})
	}
	workers.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

// run applies the event to the state of its key and decides on it. An error
// means the state was not read.
func (j *job) run(ctx context.Context, buffers *scratch) error {
	applied, err := j.pipeline.cache.Shard(j.shard).Apply(ctx, j.key, j.event)
	if err != nil {
		return err
	}
	if applied.Repeated {
		j.repeated = true
		return nil
	}
	j.storeKey, j.value = applied.StoreKey, applied.Value
	if slices.ContainsFunc(applied.Counts, func(c feature.Counts) bool { return c != feature.Counts{} }) {
		j.features = slices.Clone(applied.Counts)
	}
	if !j.pipeline.scores(j.event.Type) {
		return nil
	}
	buffers.score(ctx, j, applied.Vector)
	buffers.decide(j, applied.Vector)
	return nil
}
