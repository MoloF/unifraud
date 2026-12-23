// Package source reads the records of the streams and hands them over in
// batches: from the topics of Kafka and from the requests of the HTTP intake.
//
// The handler of a batch writes to the storage, in one transaction with what
// the records gave, the position after them. A source starts from that
// position, so a failure at any point makes it lag and never lose or repeat a
// record.
//
// Spec: MEC-SOURCES, MEC-BATCH-LOOP, ADR-100002.
package source
