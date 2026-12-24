// Package output carries the results of the engine out: to a topic of Kafka, to a
// webhook, to a file and to the standard output.
//
// A message is one line of JSON with a stable ID. The outbox puts it into the
// queue of every output that takes it, by the transaction that writes what the
// message tells about. A relay, one for an output, takes the messages from the
// queue in their order, repeats until the output has them and deletes them then.
// So a message comes at least once, with the same bytes every time, and an output
// that is down holds nobody up.
//
// Spec: MEC-MESSAGES, MEC-OUTBOX, MEC-OUTPUTS, ADR-100003, ADR-100005.
package output
