// Package exprx compiles and evaluates the expressions of the config: the
// conditions and mappings of routes, the selection of events, derived
// features and the conditions of rules. It is the only package that imports
// expr-lang; the rest of the engine sees expressions through its types.
//
// An expression has no side effects and no access to the clock and the time
// zone of the server, and nothing in it goes by a random order, so the same
// input always gives the same result.
//
// Spec: MEC-EXPRESSIONS.
package exprx
