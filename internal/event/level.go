package event

import "slices"

// Level is how far a decision goes.
type Level string

// The levels of a decision, from the weakest to the strongest.
const (
	// LevelNone means nothing follows from the decision.
	LevelNone Level = "none"
	// LevelFlag means a case: a person is needed.
	LevelFlag Level = "flag"
	// LevelAct means the engine acts by itself.
	LevelAct Level = "act"
)

// Levels returns every level, from the weakest to the strongest. The checks
// of a level elsewhere in the engine take the list from here.
func Levels() []Level {
	return []Level{LevelNone, LevelFlag, LevelAct}
}

// Valid reports whether l is one of the levels.
func (l Level) Valid() bool {
	return slices.Contains(Levels(), l)
}
