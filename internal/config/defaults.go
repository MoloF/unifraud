package config

import (
	"fmt"
	"time"

	"github.com/MoloF/unifraud/internal/event"
)

// The defaults of the config. This file is the only place in the code that
// holds them: the values come from the "defaults" tables of the mechanisms in
// the spec, and the code that takes a Config never puts a fallback of its
// own.
//
// A default that is the zero value of its type needs no line here: an empty
// admin_token, in_memory false, workers 0, sweep.every 0, an empty label, the
// default 0 of a feature. The same holds for a key without a default, where
// the zero value means "not set": an empty list, a nil block, an empty when.
const (
	defaultListen = ":8080"

	defaultStoragePath   = "./data"
	defaultFsync         = true
	defaultDecisionTTL   = 72 * time.Hour
	defaultDLQTTL        = 72 * time.Hour
	defaultMemtableMB    = 64
	defaultBlockCacheMB  = 128
	defaultGCEvery       = 10 * time.Minute
	defaultCacheEntities = 200000

	defaultMaxBatch = 2000
	defaultLinger   = 5 * time.Millisecond
	defaultWatchdog = 10 * time.Second

	defaultSourceGroup = "unifraud"
	defaultSourceStart = "earliest"

	// A tls block that only names a file of certificates turns TLS on.
	defaultTLSEnabled = true

	defaultPipelineKey = "entity"
	defaultHistory     = 30
	defaultDedup       = 64
	defaultEmit        = "flagged"

	// A key without data must not look like a script: a random stream
	// gives interval_cv a value near 1.
	defaultFeatureIntervalCV = 1.0

	// DefaultRuleLevel is the level of a rule that names none, in the file and
	// in an overlay alike.
	DefaultRuleLevel = event.LevelFlag

	defaultAlgo             = "auto"
	defaultAutoPromoteFirst = true
	defaultMaxChallengers   = 2
	defaultMaxArchived      = 10
	defaultRemoteTimeout    = 100 * time.Millisecond

	defaultTrainEvery        = time.Hour
	defaultMinSamples        = 1000
	defaultMinPositives      = 30
	defaultHoldout           = 0.2
	defaultTopK              = 100
	defaultSeed              = 1
	defaultReservoir         = 50000
	defaultMaxLabeled        = 50000
	defaultCalibrationPoints = 1001
	defaultSelfcheckVectors  = 8

	defaultIForestTrees  = 100
	defaultIForestSample = 256

	defaultGBDTTrees        = 200
	defaultGBDTDepth        = 4
	defaultGBDTLearningRate = 0.1
	defaultGBDTMinLeaf      = 20
	defaultGBDTLambda       = 1.0
	defaultGBDTSubsample    = 0.8
	defaultGBDTColsample    = 0.8
	defaultGBDTBins         = 64
	defaultGBDTMaxPosWeight = 50.0
	defaultGBDTEarlyStop    = 20

	defaultMode         = event.ModeAdvisory
	defaultFlagAt       = 0.99
	defaultActAt        = 0.999
	defaultAction       = "review"
	defaultCaseCooldown = 24 * time.Hour
	defaultMaxOpenCases = 5000

	defaultSweepBatch = 5000

	defaultMinPrecision    = 0.8
	defaultMinSupport      = 20
	defaultMaxOpen         = 5
	defaultOverloadWindow  = 24 * time.Hour
	defaultOverloadRatio   = 2.0
	defaultOverloadMinOpen = 100

	defaultOutputTimeout = 5 * time.Second
	defaultOutputBatch   = 100
	defaultRetryMin      = time.Second
	defaultRetryMax      = 5 * time.Minute
	defaultRetryJitter   = 0.2
)

// applyDefaults is the third step: every key the file does not set gets its
// default. It runs once, after the parse and before the check.
func applyDefaults(doc *document) {
	c := &doc.config

	byDefault(doc, "server.listen", &c.Server.Listen, defaultListen)

	byDefault(doc, "storage.path", &c.Storage.Path, defaultStoragePath)
	byDefault(doc, "storage.fsync", &c.Storage.Fsync, defaultFsync)
	byDefault(doc, "storage.decision_ttl", &c.Storage.DecisionTTL, defaultDecisionTTL)
	byDefault(doc, "storage.dlq_ttl", &c.Storage.DLQTTL, defaultDLQTTL)
	byDefault(doc, "storage.memtable_mb", &c.Storage.MemtableMB, defaultMemtableMB)
	byDefault(doc, "storage.block_cache_mb", &c.Storage.BlockCacheMB, defaultBlockCacheMB)
	byDefault(doc, "storage.gc_every", &c.Storage.GCEvery, defaultGCEvery)
	byDefault(doc, "storage.cache_entities", &c.Storage.CacheEntities, defaultCacheEntities)

	byDefault(doc, "engine.max_batch", &c.Engine.MaxBatch, defaultMaxBatch)
	byDefault(doc, "engine.linger", &c.Engine.Linger, defaultLinger)
	byDefault(doc, "engine.watchdog", &c.Engine.Watchdog, defaultWatchdog)

	for i := range c.Sources {
		source := &c.Sources[i]
		at := fmt.Sprintf("sources[%d]", i)
		byDefault(doc, at+".group", &source.Group, defaultSourceGroup)
		byDefault(doc, at+".start", &source.Start, defaultSourceStart)
		applyTLSDefaults(doc, source.TLS, at+".tls")
	}

	for i := range c.Pipelines {
		applyPipelineDefaults(doc, &c.Pipelines[i], fmt.Sprintf("pipelines[%d]", i))
	}

	for i := range c.Outputs {
		output := &c.Outputs[i]
		at := fmt.Sprintf("outputs[%d]", i)
		byDefault(doc, at+".timeout", &output.Timeout, defaultOutputTimeout)
		byDefault(doc, at+".batch", &output.Batch, defaultOutputBatch)
		byDefault(doc, at+".retry.min", &output.Retry.Min, defaultRetryMin)
		byDefault(doc, at+".retry.max", &output.Retry.Max, defaultRetryMax)
		byDefault(doc, at+".retry.jitter", &output.Retry.Jitter, defaultRetryJitter)
		applyTLSDefaults(doc, output.TLS, at+".tls")
	}
}

// applyTLSDefaults gives the defaults to the tls block of a source or an
// output, when the file has the block.
func applyTLSDefaults(doc *document, tls *TLS, at string) {
	if tls != nil {
		byDefault(doc, at+".enabled", &tls.Enabled, defaultTLSEnabled)
	}
}

func applyPipelineDefaults(doc *document, pipeline *Pipeline, at string) {
	byDefault(doc, at+".key", &pipeline.Key, defaultPipelineKey)
	byDefault(doc, at+".history", &pipeline.History, defaultHistory)
	byDefault(doc, at+".dedup", &pipeline.Dedup, defaultDedup)
	byDefault(doc, at+".emit", &pipeline.Emit, defaultEmit)

	for i := range pipeline.Features {
		feature := &pipeline.Features[i]
		if feature.Agg == AggIntervalCV {
			byDefault(doc, fmt.Sprintf("%s.features[%d].default", at, i), &feature.Default, defaultFeatureIntervalCV)
		}
	}

	for i := range pipeline.Rules {
		byDefault(doc, fmt.Sprintf("%s.rules[%d].level", at, i), &pipeline.Rules[i].Level, DefaultRuleLevel)
	}

	model := &pipeline.Model
	byDefault(doc, at+".model.algo", &model.Algo, defaultAlgo)
	byDefault(doc, at+".model.auto_promote_first", &model.AutoPromoteFirst, defaultAutoPromoteFirst)
	byDefault(doc, at+".model.max_challengers", &model.MaxChallengers, defaultMaxChallengers)
	byDefault(doc, at+".model.max_archived", &model.MaxArchived, defaultMaxArchived)
	byDefault(doc, at+".model.remote.timeout", &model.Remote.Timeout, defaultRemoteTimeout)

	train := &model.Train
	byDefault(doc, at+".model.train.every", &train.Every, defaultTrainEvery)
	byDefault(doc, at+".model.train.min_samples", &train.MinSamples, defaultMinSamples)
	byDefault(doc, at+".model.train.min_positives", &train.MinPositives, defaultMinPositives)
	byDefault(doc, at+".model.train.holdout", &train.Holdout, defaultHoldout)
	byDefault(doc, at+".model.train.top_k", &train.TopK, defaultTopK)
	byDefault(doc, at+".model.train.seed", &train.Seed, defaultSeed)
	byDefault(doc, at+".model.train.reservoir", &train.Reservoir, defaultReservoir)
	byDefault(doc, at+".model.train.max_labeled", &train.MaxLabeled, defaultMaxLabeled)
	byDefault(doc, at+".model.train.calibration_points", &train.CalibrationPoints, defaultCalibrationPoints)
	byDefault(doc, at+".model.train.selfcheck_vectors", &train.SelfcheckVectors, defaultSelfcheckVectors)

	byDefault(doc, at+".model.iforest.trees", &model.IForest.Trees, defaultIForestTrees)
	byDefault(doc, at+".model.iforest.sample", &model.IForest.Sample, defaultIForestSample)

	gbdt := &model.GBDT
	byDefault(doc, at+".model.gbdt.trees", &gbdt.Trees, defaultGBDTTrees)
	byDefault(doc, at+".model.gbdt.depth", &gbdt.Depth, defaultGBDTDepth)
	byDefault(doc, at+".model.gbdt.learning_rate", &gbdt.LearningRate, defaultGBDTLearningRate)
	byDefault(doc, at+".model.gbdt.min_leaf", &gbdt.MinLeaf, defaultGBDTMinLeaf)
	byDefault(doc, at+".model.gbdt.lambda", &gbdt.Lambda, defaultGBDTLambda)
	byDefault(doc, at+".model.gbdt.subsample", &gbdt.Subsample, defaultGBDTSubsample)
	byDefault(doc, at+".model.gbdt.colsample", &gbdt.Colsample, defaultGBDTColsample)
	byDefault(doc, at+".model.gbdt.bins", &gbdt.Bins, defaultGBDTBins)
	byDefault(doc, at+".model.gbdt.max_pos_weight", &gbdt.MaxPosWeight, defaultGBDTMaxPosWeight)
	byDefault(doc, at+".model.gbdt.early_stop", &gbdt.EarlyStop, defaultGBDTEarlyStop)

	policy := &pipeline.Policy
	byDefault(doc, at+".policy.mode", &policy.Mode, defaultMode)
	byDefault(doc, at+".policy.flag_at", &policy.FlagAt, defaultFlagAt)
	byDefault(doc, at+".policy.act_at", &policy.ActAt, defaultActAt)
	byDefault(doc, at+".policy.action", &policy.Action, defaultAction)
	byDefault(doc, at+".policy.case_cooldown", &policy.CaseCooldown, defaultCaseCooldown)
	byDefault(doc, at+".policy.max_open_cases", &policy.MaxOpenCases, defaultMaxOpenCases)

	sweep := &pipeline.Sweep
	// The threshold of silence follows the period of the sweep.
	byDefault(doc, at+".sweep.idle_for", &sweep.IdleFor, sweep.Every)
	byDefault(doc, at+".sweep.batch", &sweep.Batch, defaultSweepBatch)

	suggestions := &pipeline.Suggestions
	byDefault(doc, at+".suggestions.min_precision", &suggestions.MinPrecision, defaultMinPrecision)
	byDefault(doc, at+".suggestions.min_support", &suggestions.MinSupport, defaultMinSupport)
	byDefault(doc, at+".suggestions.max_open", &suggestions.MaxOpen, defaultMaxOpen)
	byDefault(doc, at+".suggestions.overload_window", &suggestions.OverloadWindow, defaultOverloadWindow)
	byDefault(doc, at+".suggestions.overload_ratio", &suggestions.OverloadRatio, defaultOverloadRatio)
	byDefault(doc, at+".suggestions.overload_min_open", &suggestions.OverloadMinOpen, defaultOverloadMinOpen)
}

// byDefault gives a key its default when the file does not set it. The path
// is the one the parse marks in document.set.
func byDefault[T any](doc *document, path string, field *T, value T) {
	if !doc.set[path] {
		*field = value
	}
}
