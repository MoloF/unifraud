package main

import (
	"flag"
	"fmt"
	"io"

	"github.com/MoloF/unifraud/internal/config"
)

// runValidate checks a config file and starts nothing. A config that is
// accepted gives one line in stdout: the path as it was given and "ok". A
// config that is not accepted gives its problems in stderr, one on a line.
func runValidate(args []string, stdout io.Writer, stderr io.Writer, lookupEnv func(string) (string, bool)) int {
	flags := flag.NewFlagSet("validate", flag.ContinueOnError)
	path := flags.String("c", "", "path to the config file")
	if code, stop := parseFlags(flags, args, validateUsage, stdout, stderr); stop {
		return code
	}
	if *path == "" {
		fmt.Fprintf(stderr, "unifraud validate: flag -c is required\n\n%s", validateUsage)
		return exitUsage
	}
	_, warnings, err := config.Load(*path, lookupEnv)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return exitUsage
	}
	for _, warning := range warnings {
		fmt.Fprintf(stderr, "%s: warning: %s\n", *path, warning)
	}
	fmt.Fprintf(stdout, "%s: ok\n", *path)
	return exitOK
}
