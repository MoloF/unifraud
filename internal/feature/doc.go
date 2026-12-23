// Package feature turns the events of a key into a vector of numbers: it
// keeps the buckets of the windows, folds the events the features select,
// reads the vector and gives the schema of a pipeline its hash.
//
// Nothing here looks at the clock of the server: the moment of a read comes
// from the caller, so a replay of the history gives the same numbers as the
// live stream.
//
// Spec: MEC-WINDOWS, MEC-AGGREGATIONS, MEC-FEATURE-SCHEMA.
package feature
