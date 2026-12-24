// Package engine is the processing loop: the one goroutine through which goes
// everything that changes the state of the engine. It takes the batches of the
// sources and the control tasks one by one, and writes what a batch gives in
// one transaction with the positions of its records.
//
// The workers of a batch map records and apply events in parallel; they return
// what they found and write nothing. The loop puts it together in the order of
// the records, so the number of workers changes no byte of the storage.
//
// Spec: MEC-BATCH-LOOP, MEC-PIPELINE, MEC-POLICY, MEC-DECISION, ADR-100003, ADR-100004.
package engine
