// Package route turns the records of the sources into events and labels by
// the routes of the config. It is the only place where the engine sees the
// shape of the data of others: past it there are only events and labels.
//
// Spec: MEC-ROUTES, MEC-ENVELOPE.
package route
