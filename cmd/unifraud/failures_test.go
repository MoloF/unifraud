package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/source"
	"github.com/MoloF/unifraud/internal/store"
)

// badAccept is a listener that cannot take connections, as in a process without
// free descriptors that the system does not call temporary.
type badAccept struct {
	net.Listener
	err error
}

func (b badAccept) Accept() (net.Conn, error) { return nil, b.err }

// badClose is a storage that cannot write its last bytes when it closes.
type badClose struct {
	store.Store
	err error
}

func (b badClose) Close() error { return errors.Join(b.Store.Close(), b.err) }

// TestRun_failures has a part of the system fail outside of a batch: the
// process ends by itself with the code 1 and the log tells why. A process that
// goes on deaf, or that hides the failure behind the code 0, is worse.
func TestRun_failures(t *testing.T) {
	broken := errors.New("broken for good")
	tests := []struct {
		name string
		set  func(sys *system)
		// stop tells that the process ends by a signal.
		stop bool
		want string
	}{
		{"the server takes no connections", func(sys *system) {
			listen := sys.listen
			sys.listen = func(address string) (net.Listener, error) {
				listener, err := listen(address)
				return badAccept{listener, broken}, err
			}
		}, false, "the HTTP server: broken for good"},
		{"the storage does not close", func(sys *system) {
			sys.openStore = func(settings config.Storage, log *slog.Logger) (store.Store, error) {
				under, err := openStore(settings, log)
				return badClose{under, broken}, err
			}
		}, true, "broken for good"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			checkGoroutines(t)
			directory := t.TempDir()
			stops := make(chan os.Signal, 1)
			sys := realSystem()
			sys.notify = func() (<-chan os.Signal, <-chan os.Signal, func()) { return stops, nil, func() {} }
			tt.set(&sys)
			if tt.stop {
				stops <- syscall.SIGTERM
			}
			log := &logBuffer{}
			done := make(chan int, 1)
			path := writeConfig(t, orders(disk(directory)+"server: {listen: '127.0.0.1:0'}\n"))
			go func() { done <- runEngine([]string{"-c", path}, io.Discard, log, noEnv, sys) }()
			select {
			case code := <-done:
				if code != exitFailure {
					t.Errorf("exit code %d, want %d", code, exitFailure)
				}
			case <-time.After(waitLimit):
				stops <- syscall.SIGTERM
				<-done
				t.Fatalf("the process did not end in %v: %s", waitLimit, log)
			}
			if lines := log.lines(tt.want); len(lines) != 1 || !strings.Contains(lines[0], `"level":"ERROR"`) {
				t.Errorf("the log has no error %q: %s", tt.want, log)
			}
			// The directory is free for the next process.
			if err := openDirectory(t, directory).Close(); err != nil {
				t.Errorf("close the data directory: %v", err)
			}
		})
	}
}

// send opens a connection of its own to the server and writes a text to it.
func (p *process) send(text string) net.Conn {
	p.t.Helper()
	connection, err := net.Dial("tcp", strings.TrimPrefix(p.url, "http://"))
	if err != nil {
		p.t.Fatal(err)
	}
	p.t.Cleanup(func() { connection.Close() })
	if _, err := io.WriteString(connection, text); err != nil {
		p.t.Fatal(err)
	}
	return connection
}

// checkCut waits until the server closes a connection. What it has written
// before is read.
func checkCut(t *testing.T, name string, connection net.Conn, limit time.Duration) {
	t.Helper()
	if err := connection.SetReadDeadline(time.Now().Add(limit)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(io.Discard, connection); errors.Is(err, os.ErrDeadlineExceeded) {
		t.Errorf("%s: the connection is still open", name)
	}
}

// TestRun_stuckClients stops a process whose clients neither finish their
// requests nor read their answers: it ends in the time it gives to them, with
// the code 0, and holds none of their connections. A supervisor would kill a
// process that waits for them.
func TestRun_stuckClients(t *testing.T) {
	checkGoroutines(t)
	p := startProcess(t, writeConfig(t, orders("storage: {in_memory: true}\n")), settings{})
	head := func(target string, size int) string {
		return fmt.Sprintf("POST /api/v1/ingest/%s HTTP/1.1\r\nHost: engine\r\nContent-Type: application/x-ndjson\r\nContent-Length: %d\r\n\r\n", target, size)
	}
	// A decision has the ID of the user twice: the answer has 16 MB, which no
	// buffer between the two takes.
	var big strings.Builder
	user := strings.Repeat("u", 40_000)
	for i := range 200 {
		fmt.Fprintf(&big, `{"id": "big%d", "at": 1, "user": %q, "amount": 1}`+"\n", i, user)
	}
	clients := map[string]net.Conn{
		"half of a body":     p.send(head("t", 1000) + `{"id": "o1"`),
		"half of a header":   p.send("POST /api/v1/ingest/t HTTP/1.1\r\nHost: eng"),
		"an answer not read": p.send(head("t?sync=1", big.Len()) + big.String()),
		"nothing at all":     p.send(""),
	}
	waitFor(t, "records of the client", func() bool {
		next, _, err := source.ReadPosition(context.Background(), p.store, "http", "t", -1)
		return err == nil && next == 200
	})
	// The others are served meanwhile.
	if a := p.post("t", order("o2", 1)); a.err != nil || a.status != http.StatusOK {
		t.Errorf("answer %d %s, error %v; want 200", a.status, a.body, a.err)
	}

	began := time.Now()
	p.stop()
	if took := time.Since(began); took > shutdownTimeout+5*time.Second {
		t.Errorf("the stop took %v, want about %v", took, shutdownTimeout)
	}
	for name, connection := range clients {
		checkCut(t, name, connection, 5*time.Second)
	}
}

// TestRun_slowHeaders has a client that never finishes the header of its
// request: the server does not keep the connection, or a few thousand of such
// clients would take every descriptor of the process.
func TestRun_slowHeaders(t *testing.T) {
	if testing.Short() {
		t.Skip("the server waits for a header for seconds")
	}
	checkGoroutines(t)
	p := startProcess(t, writeConfig(t, orders("storage: {in_memory: true}\n")), settings{})
	checkCut(t, "half of a header", p.send("POST /api/v1/ingest/t HTTP/1.1\r\nHost: eng"), readHeaderTimeout+10*time.Second)
	p.stop()
}

// silentBroker takes connections and never answers.
func silentBroker(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		var taken []net.Conn
		for {
			connection, err := listener.Accept()
			if err != nil {
				break
			}
			taken = append(taken, connection)
		}
		for _, connection := range taken {
			connection.Close()
		}
	}()
	t.Cleanup(func() {
		listener.Close()
		<-ended
	})
	return listener.Addr().String()
}

// TestRun_reloadSeries changes the source of a process again and again while its
// broker says nothing, so every source is slow to stop, and then stops the
// process in the middle of the next reloads. Neither the reloads nor the intake
// wait for the broker, and no client of Kafka is left.
func TestRun_reloadSeries(t *testing.T) {
	checkGoroutines(t)
	address := silentBroker(t)
	text := func(number int) string {
		return orders(fmt.Sprintf("storage: {in_memory: true}\nsources:\n  - {name: main, type: kafka, brokers: [%q], group: g%d}\n", address, number))
	}
	path := writeConfig(t, text(0))
	p := startProcess(t, path, settings{})
	const reloads = 8
	for number := 1; number <= reloads; number++ {
		if err := os.WriteFile(path, []byte(text(number)), 0o600); err != nil {
			t.Fatal(err)
		}
		p.reloads <- syscall.SIGHUP
		waitFor(t, "line about the reload", func() bool { return len(p.log.lines("the config is reloaded")) == number })
		if a := p.post("t", order(fmt.Sprintf("o%d", number), 1)); a.err != nil || a.status != http.StatusOK {
			t.Fatalf("answer %d %s, error %v; want 200", a.status, a.body, a.err)
		}
	}
	if err := os.WriteFile(path, []byte(text(reloads+1)), 0o600); err != nil {
		t.Fatal(err)
	}
	for range 5 {
		select {
		case p.reloads <- syscall.SIGHUP:
		default:
		}
	}
	p.stop()
	if lines := p.log.lines("the config is not reloaded"); len(lines) != 0 {
		t.Errorf("reloads are refused: %v", lines)
	}
}

// TestRun_warnings has a config that is right and still does nothing: whoever
// starts the process with it hears of that, and whoever reloads it too.
func TestRun_warnings(t *testing.T) {
	checkGoroutines(t)
	p := startProcess(t, writeConfig(t, "storage: {in_memory: true}\n"), settings{})
	check := func(want int) {
		t.Helper()
		lines := p.log.lines("the config has a flaw")
		if len(lines) != want || !strings.Contains(lines[want-1], "no pipelines are configured") || !strings.Contains(lines[want-1], `"level":"WARN"`) {
			t.Errorf("lines about the flaw: %v, want %d", lines, want)
		}
	}
	check(1)
	p.reloads <- syscall.SIGHUP
	waitFor(t, "line about the reload", func() bool { return len(p.log.lines("the config is reloaded")) == 1 })
	check(2)
	p.stop()
}
