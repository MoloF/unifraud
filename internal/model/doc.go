// Package model holds the models of the pipelines: it collects what they learn
// from, trains them, checks them, keeps their versions and scores by them.
//
// A decision brings its vector to the reservoir of the pipeline. A pass of
// training reads the reservoir and the snapshots of the entities with a label,
// and gives a bundle, one file of JSON. A bundle, the engine's own or a foreign
// one, goes through one check and gets a role in the registry. The champion and
// the challengers score every vector; only the score of the champion counts.
//
// Models is what one pipeline has of all this. The processing loop changes it,
// and everybody reads its Set. The package writes nothing to the storage by
// itself: it puts operations into the batches of the loop. Trainer makes the
// passes, one at a time, in a goroutine of its own.
//
// Spec: MEC-SCORER, MEC-BUNDLE, MEC-REGISTRY, MEC-SAMPLES, MEC-TRAINING, ADR-100006, ADR-100007.
package model
