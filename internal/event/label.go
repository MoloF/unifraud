package event

import "time"

// Label is the truth about an entity that came from outside or from a person.
type Label struct {
	// Name is the name of the label; a pipeline subscribes to a name.
	Name string
	// Entity is the entity the label is about.
	Entity Entity
	// Value is 1 when the label confirms the goal of a pipeline and 0 when
	// it denies it.
	Value int
	// Reason is an explanation; it may be empty.
	Reason string
	// Source tells where the label came from.
	Source string
	// By tells who or what set the label.
	By string
	// Time is when the truth was established, in UTC.
	Time time.Time
}
