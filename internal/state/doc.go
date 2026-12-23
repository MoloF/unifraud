// Package state keeps what a pipeline remembers about a key between events:
// one value of the storage for a pipeline, its field key and a key, with its
// codec, the application of an event, the deduplication and the cache.
//
// Nothing here looks at the clock of the server: the time of a key is the
// latest time of its events.
//
// Spec: MEC-ENTITY-STATE, MEC-WINDOWS, ADR-100001.
package state
