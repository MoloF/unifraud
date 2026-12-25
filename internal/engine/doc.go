// Package engine is the processing loop: the one goroutine through which goes
// everything that changes the state of the engine. It takes the batches of the
// sources and the control tasks one by one, and writes what a batch gives in
// one transaction with the positions of its records.
//
// The workers of a batch map records and apply events in parallel; they return
// what they found and write nothing. The loop puts it together in the order of
// the records, so the number of workers changes no byte of the storage.
//
// A decision goes into the queues of the outputs in the same transaction. The
// relays, one for an output, take it from there; the loop waits for none of them.
//
// The workers ask the champion and the challengers of a pipeline about every vector.
// The loop gives the vectors to the reservoir and counts the scores. One more goroutine
// trains the models beside the loop. A new version and a change of a role come into
// force by a control task, after the storage has them.
//
// Spec: MEC-BATCH-LOOP, MEC-PIPELINE, MEC-POLICY, MEC-DECISION, MEC-OUTBOX,
// MEC-SCORER, MEC-REGISTRY, MEC-SAMPLES, MEC-TRAINING, ADR-100003, ADR-100004,
// ADR-100005, ADR-100007.
package engine
