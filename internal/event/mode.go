package event

import "slices"

// Mode is the setting of a pipeline that caps the level of its decisions.
type Mode string

// The modes of a pipeline, from the most cautious to the least.
const (
	// ModeShadow records decisions and does nothing about them.
	ModeShadow Mode = "shadow"
	// ModeAdvisory lets a decision open a case for a person.
	ModeAdvisory Mode = "advisory"
	// ModeActive lets a decision act by itself.
	ModeActive Mode = "active"
)

// Modes returns every mode, from the most cautious to the least. The checks
// of a mode elsewhere in the engine take the list from here.
func Modes() []Mode {
	return []Mode{ModeShadow, ModeAdvisory, ModeActive}
}

// Valid reports whether m is one of the modes.
func (m Mode) Valid() bool {
	return slices.Contains(Modes(), m)
}
