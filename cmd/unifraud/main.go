// Command unifraud is the one binary of the engine: every tool of the engine
// is a command of it, and a command does one thing.
//
// Spec: MEC-CLI.
package main

import "os"

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr, os.LookupEnv))
}
