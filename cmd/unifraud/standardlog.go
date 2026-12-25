package main

import (
	"log"
	"log/slog"
	"runtime"
	"strings"
	"time"

	"github.com/MoloF/unifraud/internal/source"
)

// standardLog takes what libraries write to the standard logger of Go. The lines
// of that one are no JSON, nothing limits their number, and some cite data: the
// HTTP client writes there what a receiver has sent without being asked, and a
// receiver may repeat a message. So the log tells only which function wrote.
//
// The last words of a library that ends the process with log.Fatal come through
// whole. The storage does so when it cannot go on, and nothing else would tell
// why the process is gone.
type standardLog struct {
	log    *slog.Logger
	sparse *source.SparseLog
}

// redirectStandardLog gives the standard logger to the log of the process, for
// as long as the process lives.
func redirectStandardLog(to *slog.Logger) {
	log.SetFlags(0)
	log.SetOutput(&standardLog{log: to, sparse: source.NewSparseLog(to, time.Now)})
}

func (l *standardLog) Write(line []byte) (int, error) {
	function, last := standardLogCaller()
	if last {
		l.log.Error("a library ends the process",
			slog.String("function", function), slog.String("error", strings.TrimSpace(string(line))))
	} else {
		l.sparse.Write(slog.LevelWarn, "a library has written to the standard log", 1, slog.String("function", function))
	}
	return len(line), nil
}

// standardLogCaller returns the function that has called the standard logger and
// tells whether the process ends with that call.
func standardLogCaller() (function string, last bool) {
	callers := make([]uintptr, 10)
	// The first three are runtime.Callers, this function and Write.
	frames := runtime.CallersFrames(callers[:runtime.Callers(3, callers)])
	for {
		frame, more := frames.Next()
		if !strings.HasPrefix(frame.Function, "log.") {
			return frame.Function, last
		}
		last = last || strings.Contains(frame.Function, "Fatal")
		if !more {
			return "", last
		}
	}
}
