package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
)

// The exit codes. A script tells them apart without reading the text: 2
// means "fix the call or the file", 1 means "the call is right, it did not
// work out".
const (
	exitOK      = 0
	exitFailure = 1
	exitUsage   = 2
)

// run executes one command and returns the exit code of the process. The
// result of a command goes to stdout, errors and warnings go to stderr.
//
// The writes to stdout and stderr are not checked: there is nowhere left to
// report a failed write, and the exit code carries the result anyway.
func run(args []string, stdout io.Writer, stderr io.Writer, lookupEnv func(string) (string, bool)) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return exitUsage
	}
	switch args[0] {
	case "run":
		return runEngine(args[1:], stdout, stderr, lookupEnv, realSystem())
	case "validate":
		return runValidate(args[1:], stdout, stderr, lookupEnv)
	case "version":
		return runVersion(args[1:], stdout, stderr)
	case "help", "-h", "-help", "--help":
		fmt.Fprint(stdout, usage)
		return exitOK
	}
	fmt.Fprintf(stderr, "unifraud: unknown command %q\n\n%s", args[0], usage)
	return exitUsage
}

// parseFlags parses the flags of a command. When the command has to stop
// here it returns true and the exit code: 0 after -h, 2 after a wrong flag
// or an argument the command does not take.
//
// The flag package would print the error and the help by itself, both to one
// place. Here the help that was asked for goes to stdout and an error goes
// to stderr.
func parseFlags(flags *flag.FlagSet, args []string, help string, stdout io.Writer, stderr io.Writer) (int, bool) {
	flags.SetOutput(io.Discard)
	err := flags.Parse(args)
	switch {
	case errors.Is(err, flag.ErrHelp):
		fmt.Fprint(stdout, help)
		return exitOK, true
	case err != nil:
		fmt.Fprintf(stderr, "unifraud %s: %v\n\n%s", flags.Name(), err, help)
		return exitUsage, true
	case flags.NArg() > 0:
		fmt.Fprintf(stderr, "unifraud %s: unexpected argument %q\n\n%s", flags.Name(), flags.Arg(0), help)
		return exitUsage, true
	}
	return exitOK, false
}
