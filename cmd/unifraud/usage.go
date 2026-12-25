package main

// The help names only the commands the binary has: a command joins it
// together with its code.
const usage = `Usage: unifraud <command> [flags]

Commands:
  run        start the engine
  validate   check a config file and start nothing
  version    print the version of the build
  help       print this help

"unifraud <command> -h" prints the flags of a command.
`

const runUsage = `Usage: unifraud run -c <file>

Starts the engine: opens the data directory, reads the sources of the config,
takes records over HTTP and delivers the results to the outputs of the config.
Stdout has the messages of the outputs of the type stdout, the log goes to stderr.
SIGHUP reads the config file again, SIGTERM and SIGINT stop the engine.
Exit code 0 means it was stopped by a signal, 1 means it failed, 2 means the
call or the config is wrong.

Flags:
  -c <file>   path to the config file (required)
`

const validateUsage = `Usage: unifraud validate -c <file>

Checks a config file in full, with every expression compiled, and starts
nothing: it opens no data directory and connects to nothing.
Exit code 0 means the config is accepted, 2 means it is not.

Flags:
  -c <file>   path to the config file (required)
`

const versionUsage = `Usage: unifraud version

Prints one line: the version of the build, its commit and the version of Go.
`
