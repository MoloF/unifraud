//go:build race

package feature

// raceEnabled tells that the race detector is on: it adds allocations of its
// own, so the limits of allocations are not checked under it.
const raceEnabled = true
