package main

// The help names only the commands the binary has: a command joins it
// together with its code.
const usage = `Usage: unifraud <command> [flags]

Commands:
  validate   check a config file and start nothing
  version    print the version of the build
  help       print this help

"unifraud <command> -h" prints the flags of a command.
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
