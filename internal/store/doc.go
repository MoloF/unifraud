// Package store keeps everything the engine remembers between restarts in
// one embedded key-value storage. The rest of the engine works with the thin
// Store interface: on disk it is Badger, in tests and short demos a map in
// memory, and both follow one contract. Keys and values are bytes here; what
// lies in them is known by the package that writes them.
//
// Spec: MEC-STORE.
package store
