package event

import "time"

// Entity is what an event or a label is about: a type and an ID, both
// non-empty.
type Entity struct {
	Type string
	ID   string
}

// Event is a fact about an entity at a moment of time. It is the single shape
// every record is brought to, so nothing past the intake sees topics or the
// fields of the original record.
type Event struct {
	// ID is stable: reading the same record again gives the same ID.
	ID string
	// Time is when the fact happened, in UTC, not when the record was read.
	Time time.Time
	// Type is the type of the event; pipelines and features select events
	// by it.
	Type string
	// Entity is the entity the event is about.
	Entity Entity
	// Attrs are the attributes of the event: JSON values by name.
	Attrs map[string]any
	// Links are what the entity shares with other entities, by name.
	Links map[string]string
	// Route is the name of the route that made the event; the engine sets
	// it.
	Route string
}
