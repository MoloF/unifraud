package main

import (
	"bytes"
	"fmt"
	"runtime"
	"strings"
	"testing"
)

// noEnv is an environment where no variable is set.
func noEnv(string) (string, bool) {
	return "", false
}

// execute runs a command the way main does and returns its exit code and
// what it wrote to stdout and stderr.
func execute(args []string, lookupEnv func(string) (string, bool)) (code int, stdout string, stderr string) {
	var out, errOut bytes.Buffer
	code = run(args, &out, &errOut, lookupEnv)
	return code, out.String(), errOut.String()
}

func TestRun_exitCodes(t *testing.T) {
	cases := []struct {
		name string
		args []string
		code int
		// text is what the stream of the result holds: stdout for code 0,
		// stderr for code 2.
		text string
	}{
		{"help", []string{"help"}, 0, "Usage: unifraud <command> [flags]"},
		{"-h", []string{"-h"}, 0, "Usage: unifraud <command> [flags]"},
		{"--help", []string{"--help"}, 0, "Usage: unifraud <command> [flags]"},
		{"validate -h", []string{"validate", "-h"}, 0, "Usage: unifraud validate -c <file>"},
		{"validate --help", []string{"validate", "--help"}, 0, "Usage: unifraud validate -c <file>"},
		{"validate -h after a flag", []string{"validate", "-c", "nope.yaml", "-h"}, 0, "Usage: unifraud validate -c <file>"},
		{"run -h", []string{"run", "-h"}, 0, "Usage: unifraud run -c <file>"},
		{"version -h", []string{"version", "-h"}, 0, "Usage: unifraud version"},
		{"version", []string{"version"}, 0, "unifraud dev none "},

		{"no command", nil, 2, "Usage: unifraud <command> [flags]"},
		{"unknown command", []string{"start"}, 2, `unknown command "start"`},
		{"unknown flag instead of a command", []string{"--verbose"}, 2, `unknown command "--verbose"`},
		{"gen is not a command yet", []string{"gen", "--file", "-"}, 2, `unknown command "gen"`},
		{"replay is not a command yet", []string{"replay", "--file", "-"}, 2, `unknown command "replay"`},
		{"train is not a command yet", []string{"train", "--pipeline", "a"}, 2, `unknown command "train"`},
		{"soak is not a command yet", []string{"soak"}, 2, `unknown command "soak"`},
		{"unknown flag of run", []string{"run", "--port", "1"}, 2, "flag provided but not defined: -port"},
		{"run without -c", []string{"run"}, 2, "flag -c is required"},
		{"run with an argument", []string{"run", "-c", "nope.yaml", "more.yaml"}, 2, `unexpected argument "more.yaml"`},
		{"run with a file that does not exist", []string{"run", "-c", "testdata/nope.yaml"}, 2, "testdata/nope.yaml: cannot read the file"},
		{"unknown flag of validate", []string{"validate", "--strict"}, 2, "flag provided but not defined: -strict"},
		{"unknown flag of validate after -c", []string{"validate", "-c", "nope.yaml", "-x"}, 2, "flag provided but not defined: -x"},
		{"unknown flag of version", []string{"version", "--short"}, 2, "flag provided but not defined: -short"},
		{"validate without -c", []string{"validate"}, 2, "flag -c is required"},
		{"validate with an empty -c", []string{"validate", "-c", ""}, 2, "flag -c is required"},
		{"validate with -c without a value", []string{"validate", "-c"}, 2, "flag needs an argument: -c"},
		{"validate with an argument", []string{"validate", "-c", "nope.yaml", "more.yaml"}, 2, `unexpected argument "more.yaml"`},
		{"validate with a path and no flag", []string{"validate", "nope.yaml"}, 2, `unexpected argument "nope.yaml"`},
		{"version with an argument", []string{"version", "now"}, 2, `unexpected argument "now"`},
		{"validate of a file that does not exist", []string{"validate", "-c", "testdata/nope.yaml"}, 2, "testdata/nope.yaml: cannot read the file"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, stdout, stderr := execute(tc.args, noEnv)
			if code != tc.code {
				t.Fatalf("exit code = %d, want %d\nstdout: %s\nstderr: %s", code, tc.code, stdout, stderr)
			}
			result, other := stdout, stderr
			if tc.code != 0 {
				result, other = stderr, stdout
			}
			if !strings.Contains(result, tc.text) {
				t.Errorf("output = %q, want it to contain %q", result, tc.text)
			}
			if other != "" {
				t.Errorf("the other stream is not empty: %q", other)
			}
		})
	}
}

// The help names the commands the binary has and no other.
func TestRun_helpNamesCommands(t *testing.T) {
	_, stdout, _ := execute([]string{"help"}, noEnv)
	for _, command := range []string{"run", "validate", "version", "help"} {
		if !strings.Contains(stdout, "\n  "+command+" ") {
			t.Errorf("the help does not name the command %s:\n%s", command, stdout)
		}
	}
	for _, command := range []string{"gen", "replay", "train", "soak"} {
		if strings.Contains(stdout, "\n  "+command+" ") {
			t.Errorf("the help names the command %s, which the binary does not have:\n%s", command, stdout)
		}
	}
}

func TestRunVersion(t *testing.T) {
	code, stdout, stderr := execute([]string{"version"}, noEnv)
	if code != 0 || stderr != "" {
		t.Fatalf("exit code = %d, stderr = %q", code, stderr)
	}
	// The test binary is built without the values of the linker, like
	// "go run": the version is dev.
	want := fmt.Sprintf("unifraud dev none %s\n", runtime.Version())
	if stdout != want {
		t.Errorf("stdout = %q, want %q", stdout, want)
	}
}
