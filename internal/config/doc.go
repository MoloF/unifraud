// Package config reads the one YAML file that sets the engine up. A file goes
// through four steps, always in this order: the substitution of environment
// variables in its text, the strict YAML parse, the defaults, the check. A
// config is accepted whole or not at all, and every problem names its place:
// a line of the file or the path to a key.
//
// The subject area of an installation lives in this file, not in the code:
// topics, event types, entities, features, labels and actions are data here.
//
// Spec: MEC-CONFIG.
package config
