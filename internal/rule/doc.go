// Package rule holds the rules of a pipeline ready for work: the rules of the
// config together with the overlay an administrator keeps in the storage. It
// checks and compiles a set, tells which rules fire on an event and gives the
// overlay its form in the storage. Backtest tells what a rule would have done on the
// sample of a pipeline before it is turned on.
//
// Spec: MEC-RULES, MEC-SAMPLES, ADR-100003.
package rule
