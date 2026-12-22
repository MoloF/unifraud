package main

import (
	"flag"
	"fmt"
	"io"
	"runtime"
)

// version and commit are written by the linker: "make build" passes them
// with -ldflags -X. Nothing changes them after that. A build without them,
// such as "go run", is a development build.
var (
	version = "dev"
	commit  = "none"
)

// runVersion prints one line: the version of the build, its commit and the
// version of Go.
func runVersion(args []string, stdout io.Writer, stderr io.Writer) int {
	flags := flag.NewFlagSet("version", flag.ContinueOnError)
	if code, stop := parseFlags(flags, args, versionUsage, stdout, stderr); stop {
		return code
	}
	fmt.Fprintf(stdout, "unifraud %s %s %s\n", version, commit, runtime.Version())
	return exitOK
}
