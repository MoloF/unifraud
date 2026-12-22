package config

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strconv"
	"strings"
	"unicode"
)

// Problem is one reason a config is not accepted, with its place.
type Problem struct {
	// Line is the line of the file, from 1. It is 0 when the place is a key
	// or the file as a whole.
	Line int
	// Key is the path to a key, such as pipelines[1].features[0].window. It
	// is empty when the place is a line or the file as a whole.
	Key string
	// Reason says what is wrong. It never holds a secret of the config.
	Reason string
}

// Error is a config that was not accepted.
type Error struct {
	// Path is the path of the file as it was given.
	Path string
	// Problems holds one problem of the substitution or of the parse, which
	// stop the reading at once, or every problem of the check.
	Problems []Problem
}

// Error returns the lines of the problems, one under another.
func (e *Error) Error() string {
	return strings.Join(e.Lines(), "\n")
}

// Lines returns one line for each problem: "<path>:<line>: <reason>" for a
// problem on a line of the file, "<path>: <key>: <reason>" for a problem of
// a key and "<path>: <reason>" for a problem of the file as a whole.
//
// This is the one place where a problem becomes a line of output. A key and a
// reason may quote the file: the name of a key, a piece of an expression. So
// they go through oneLine here, whoever made them. The path stays as the
// caller gave it.
func (e *Error) Lines() []string {
	lines := make([]string, 0, len(e.Problems))
	for _, problem := range e.Problems {
		key, reason := oneLine(problem.Key), oneLine(problem.Reason)
		switch {
		case problem.Line > 0:
			lines = append(lines, fmt.Sprintf("%s:%d: %s", e.Path, problem.Line, reason))
		case problem.Key != "":
			lines = append(lines, fmt.Sprintf("%s: %s: %s", e.Path, key, reason))
		default:
			lines = append(lines, fmt.Sprintf("%s: %s", e.Path, reason))
		}
	}
	return lines
}

// oneLine writes every character of the text that is not printable as its
// escape, the way Go writes it in a string: a line break as \n, the escape
// character as \x1b. A line break in a quoted name would split one problem
// into two lines for a script that counts them, and other control characters
// would be obeyed by the terminal that shows the problem.
func oneLine(text string) string {
	var out strings.Builder
	for _, r := range text {
		if unicode.IsPrint(r) {
			out.WriteRune(r)
			continue
		}
		quoted := strconv.QuoteRune(r)
		out.WriteString(quoted[1 : len(quoted)-1])
	}
	return out.String()
}

// Load reads the config file at path through the four steps and does nothing
// else: it opens no data directory and connects to nothing. A start of the
// engine and "unifraud validate" both come here, so a config that passed the
// check is not turned down at the start.
//
// lookupEnv gives the value of an environment variable and tells whether it
// is set, as os.LookupEnv does.
//
// The warnings concern a config that is accepted. The error of a config that
// is not accepted is an *Error.
func Load(path string, lookupEnv func(string) (string, bool)) (*Config, []string, error) {
	text, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, &Error{Path: path, Problems: []Problem{{Reason: "cannot read the file: " + withoutPath(err)}}}
	}
	config, warnings, problems := read(text, lookupEnv)
	if len(problems) > 0 {
		return nil, nil, &Error{Path: path, Problems: problems}
	}
	return config, warnings, nil
}

// withoutPath drops the path from an error of the file system: the line of the
// problem starts with the path already.
func withoutPath(err error) string {
	var pathErr *fs.PathError
	if errors.As(err, &pathErr) {
		return pathErr.Err.Error()
	}
	return err.Error()
}

// read takes the text of a file through the four steps.
func read(text []byte, lookupEnv func(string) (string, bool)) (*Config, []string, []Problem) {
	expanded, err := expandEnv(string(text), lookupEnv)
	if err != nil {
		return nil, nil, []Problem{problemOf(err)}
	}
	doc, err := parse([]byte(expanded))
	if err != nil {
		return nil, nil, []Problem{problemOf(err)}
	}
	applyDefaults(doc)
	if problems := validate(doc); len(problems) > 0 {
		return nil, nil, problems
	}
	var warnings []string
	if len(doc.config.Pipelines) == 0 {
		warnings = append(warnings, "no pipelines are configured: the engine takes records and makes no decisions")
	}
	return &doc.config, warnings, nil
}

// problemOf turns the error of one of the first two steps into a problem on
// its line.
func problemOf(err error) Problem {
	var located *lineError
	if errors.As(err, &located) {
		return Problem{Line: located.line, Reason: located.reason}
	}
	return Problem{Reason: err.Error()}
}
