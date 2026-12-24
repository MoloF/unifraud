package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/source"
)

// chatter is a receiver that answers 200 and sends the body of the request once
// more behind the answer, where nobody waits for anything.
func chatter(t *testing.T) (address string) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			request, err := http.ReadRequest(bufio.NewReader(connection))
			if err == nil {
				body, _ := io.ReadAll(request.Body)
				_, _ = io.WriteString(connection, "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"+string(body))
				// The client closes the connection.
				_, _ = io.Copy(io.Discard, connection)
			}
			_ = connection.Close()
		}
	}()
	return listener.Addr().String()
}

// TestRun_standardLog has a receiver that sends the message back without being
// asked. The HTTP client cites that to the standard logger, and the log of the
// process tells of it without the text, in a line like all the others.
func TestRun_standardLog(t *testing.T) {
	raw, before := &logBuffer{}, log.Writer()
	log.SetOutput(raw)
	t.Cleanup(func() { log.SetOutput(before) })
	path := writeConfig(t, orders("storage: {in_memory: true}\n")+outputs("name: hook, type: webhook, url: 'http://"+chatter(t)+"'"))
	p := startProcess(t, path, settings{})
	p.decide(`{"id": "id-7f3a", "at": "2026-03-14T09:26:53.120Z", "user": "user-7f3a", "amount": 100}`)
	const text = "a library has written to the standard log"
	waitFor(t, "line of the HTTP client", func() bool { return len(p.log.lines(text)) > 0 || raw.String() != "" })
	p.stop()
	if got := raw.String(); got != "" {
		t.Errorf("the standard logger has passed the log by: %s", got)
	}
	if got := p.log.lines(text); len(got) != 1 || !strings.Contains(got[0], `"function":"net/http.`) {
		t.Errorf("the log has %v, want one line with the function", got)
	}
	for _, line := range p.log.lines("") {
		if !json.Valid([]byte(line)) || strings.Contains(line, "7f3a") {
			t.Errorf("the line is no JSON or has the data of an event: %s", line)
		}
	}
}

// TestStandardLog_sparse has a library that writes with every request, from many
// goroutines at once. There is a line in 10 seconds with the number of those that
// were held back, whichever logger of the library they come through.
func TestStandardLog_sparse(t *testing.T) {
	to, now := &logBuffer{}, time.Date(2026, 3, 14, 9, 26, 53, 0, time.UTC)
	jsonLog := slog.New(slog.NewJSONHandler(to, nil))
	standard := log.New(&standardLog{log: jsonLog, sparse: source.NewSparseLog(jsonLog, func() time.Time { return now })}, "", 0)
	write := func(count int) {
		var writers sync.WaitGroup
		for range count {
			writers.Go(func() {
				standard.Printf("Unsolicited response: %s", "data-7f3a")
				standard.Println("two\nlines-7f3a")
			})
		}
		writers.Wait()
	}
	standard.Print("data-7f3a")
	write(50)
	now = now.Add(10*time.Second - 1)
	write(1)
	now = now.Add(1)
	write(1)
	got := to.lines("")
	for i, count := range []string{`"count":1,`, `"count":103,`} {
		if i >= len(got) || !strings.Contains(got[i], `"level":"WARN"`) || !strings.Contains(got[i], count) ||
			!strings.Contains(got[i], `"function":"github.com/MoloF/unifraud/cmd/unifraud.TestStandardLog_sparse`) {
			t.Fatalf("the log has %q, want line %d with %s", got, i+1, count)
		}
	}
	if len(got) != 2 || strings.Contains(to.String(), "7f3a") {
		t.Errorf("the log has %d lines, want 2 without the text of the library: %s", len(got), to)
	}
}

// TestRun_standardLogFatal ends a real process the way the storage does when it
// cannot go on. The log tells why.
func TestRun_standardLogFatal(t *testing.T) {
	const reason = "no space left on device"
	if os.Getenv(childOfTest) != "" {
		redirectStandardLog(slog.New(slog.NewJSONHandler(os.Stderr, nil)))
		log.Print("not for the log")
		log.Fatalf("%+v", errors.New(reason))
	}
	child := exec.Command(os.Args[0], "-test.run=^TestRun_standardLogFatal$")
	child.Env = append(os.Environ(), childOfTest+"=1")
	stderr := &logBuffer{}
	child.Stderr = stderr
	var ended *exec.ExitError
	if err := child.Run(); !errors.As(err, &ended) || ended.ExitCode() != exitFailure {
		t.Fatalf("the process has ended with %v, want the code %d", err, exitFailure)
	}
	if got := stderr.String(); strings.Contains(got, "not for the log") {
		t.Errorf("the log has the text of a line that does not end the process: %s", got)
	}
	got := stderr.lines("a library ends the process")
	if len(got) != 1 || !strings.Contains(got[0], `"error":"`+reason+`"`) || !strings.Contains(got[0], `.TestRun_standardLogFatal"`) {
		t.Errorf("the log has %v, want one line with the reason and the function", got)
	}
}
