package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/twmb/franz-go/pkg/kfake"

	"github.com/MoloF/unifraud/internal/store"
)

// outputs is the section of the outputs of a config.
func outputs(described ...string) string {
	text := "outputs:\n"
	for _, output := range described {
		text += "  - {" + output + "}\n"
	}
	return text
}

// eventsIn returns the IDs of the events of decisions, a line each.
func eventsIn(t *testing.T, text string) []string {
	t.Helper()
	var events []string
	for _, line := range strings.Split(strings.TrimSuffix(text, "\n"), "\n") {
		if line == "" {
			continue
		}
		var d struct {
			Kind    string `json:"kind"`
			EventID string `json:"event_id"`
		}
		if err := json.Unmarshal([]byte(line), &d); err != nil || d.Kind != "decision" {
			t.Fatalf("the line is no decision: %s, error %v", line, err)
		}
		events = append(events, d.EventID)
	}
	return events
}

// waiting returns the keys of the messages that wait for the outputs.
func waiting(t *testing.T, s store.Store) []string {
	t.Helper()
	var keys []string
	err := s.Scan(context.Background(), store.KeyPrefix(store.PrefixOutbox), nil, func(key, _ []byte) (bool, error) {
		keys = append(keys, string(key))
		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return keys
}

// TestRun_orphanQueue starts the process over a queue whose output has left the
// config, and once more with the output back.
func TestRun_orphanQueue(t *testing.T) {
	checkGoroutines(t)
	const text = "messages wait for an output that is not in the config"
	directory, results := t.TempDir(), t.TempDir()
	head := orders(disk(directory))
	// The first directory does not exist, so nothing is delivered.
	lost := writeConfig(t, head+outputs("name: results, type: file, path: "+filepath.Join(results, "none", "a.jsonl")))
	p := startProcess(t, lost, settings{})
	for i := range 3 {
		p.decide(order(fmt.Sprintf("o%d", i), 100))
	}
	p.stop()
	if got := p.log.lines(text); len(got) != 0 {
		t.Errorf("the output is in the config, and the log has %v", got)
	}

	p = startProcess(t, writeConfig(t, head), settings{})
	p.decide(order("o3", 100))
	if got := p.log.lines(text); len(got) != 1 || !strings.Contains(got[0], `"level":"WARN"`) || !strings.Contains(got[0], `"output":"results","messages":3`) {
		t.Errorf("the log has %v, want one line with the output and 3 messages", got)
	}
	if got := waiting(t, p.store); len(got) != 3 {
		t.Errorf("the queue has %v, want 3 messages", got)
	}
	p.stop()

	path := filepath.Join(results, "a.jsonl")
	p = startProcess(t, writeConfig(t, head+outputs("name: results, type: file, path: "+path)), settings{})
	p.decide(order("o4", 100))
	waitFor(t, "delivery", func() bool { return len(waiting(t, p.store)) == 0 })
	p.stop()
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := eventsIn(t, string(content)), []string{"o0", "o1", "o2", "o4"}; !slices.Equal(got, want) {
		t.Errorf("the file has the events %v, want %v", got, want)
	}
	if got := p.log.lines(text); len(got) != 0 {
		t.Errorf("the output is back, and the log has %v", got)
	}
}

// TestRun_noSecrets has outputs that fail in every way, and looks for their
// secrets, the address of the webhook and the data of events in everything the
// process says.
func TestRun_noSecrets(t *testing.T) {
	checkGoroutines(t)
	var mu sync.Mutex
	asked := 0
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if asked++; asked%2 == 0 {
			w.Header().Set("Location", "http://[location-7f3a")
			w.WriteHeader(http.StatusFound)
			return
		}
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, "answer-7f3a")
	}))
	defer receiver.Close()
	fake, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.EnableSASL(), kfake.Superuser("PLAIN", "writer", "another"))
	if err != nil {
		t.Fatal(err)
	}
	defer fake.Close()
	secrets := map[string]string{"SECRET": "secret-7f3a", "PASSWORD": "password-7f3a"}
	lookupEnv := func(name string) (string, bool) { value, ok := secrets[name]; return value, ok }
	const retry = ", timeout: 300ms, retry: {min: 1ms, max: 1ms}"
	text := orders("storage: {in_memory: true}\n") + outputs(
		"name: hook, type: webhook, url: '"+receiver.URL+"/path-7f3a?token=token-7f3a', secret: '${SECRET}'"+retry,
		"name: nobody, type: webhook, url: 'http://127.0.0.1:1/path-7f3a', secret: '${SECRET}'"+retry,
		"name: topic, type: kafka, brokers: ['"+fake.ListenAddrs()[0]+"'], topic: results, sasl: {mechanism: plain, username: writer, password: '${PASSWORD}'}"+retry,
	)
	path := writeConfig(t, text)
	p := startProcess(t, path, settings{lookupEnv: lookupEnv})
	p.decide(`{"id": "id-7f3a", "at": "2026-03-14T09:26:53.120Z", "user": "user-7f3a", "amount": 100}`)
	for _, output := range []string{"hook", "nobody", "topic"} {
		waitFor(t, "failure of "+output, func() bool {
			return slices.ContainsFunc(p.log.lines("messages are not delivered"), func(line string) bool {
				return strings.Contains(line, `"output":"`+output+`"`) && strings.Contains(line, `"count":1`) && strings.Contains(line, `"error":"`)
			})
		})
	}
	waitFor(t, "requests", func() bool { mu.Lock(); defer mu.Unlock(); return asked > 3 })
	// Configs that are refused tell the key.
	for i, next := range []struct{ old, new, want string }{
		{"/path-7f3a?token", "/%zz-7f3a?token", "outputs[0].url"},
		{"'${PASSWORD}'", "[password-list-7f3a]", "outputs[2].sasl.password"},
		{"'" + fake.ListenAddrs()[0] + "'", "'user-7f3a@host:1:2'", "outputs[2].brokers"},
	} {
		changed := strings.Replace(text, next.old, next.new, 1)
		if changed == text {
			t.Fatalf("the config has no %s", next.old)
		}
		if err := os.WriteFile(path, []byte(changed), 0o600); err != nil {
			t.Fatal(err)
		}
		p.reloads <- syscall.SIGHUP
		waitFor(t, "line about the refusal", func() bool { return len(p.log.lines("the config is not reloaded")) == i+1 })
		if line := p.log.lines("the config is not reloaded")[i]; !strings.Contains(line, next.want) {
			t.Errorf("the refusal does not name %s: %s", next.want, line)
		}
		code, stdout, stderr := execute([]string{"validate", "-c", path}, lookupEnv)
		if code != exitUsage || !strings.Contains(stderr, next.want) || strings.Contains(stdout+stderr, "7f3a") {
			t.Errorf("validate: exit code %d, want %d and %s without the value\n%s%s", code, exitUsage, next.want, stdout, stderr)
		}
	}
	p.stop()
	said := p.log.String()
	if at := strings.Index(said, "7f3a"); at >= 0 {
		t.Errorf("the log has a secret or the data of an event: ...%s...", said[max(0, at-200):min(len(said), at+50)])
	}
	if strings.Contains(said, receiver.Listener.Addr().String()) {
		t.Error("the log has the address of the webhook")
	}
}

// TestRun_stdout has the messages on the standard output and the log on the
// error output, and nothing of one in the other.
func TestRun_stdout(t *testing.T) {
	checkGoroutines(t)
	out := &logBuffer{}
	path := writeConfig(t, orders("storage: {in_memory: true}\n")+outputs("name: out, type: stdout"))
	p := startProcess(t, path, settings{stdout: out})
	p.decide(order("o1", 100) + "\n" + order("o2", 5) + "\n" + order("o3", 500))
	waitFor(t, "delivery", func() bool { return len(out.lines("")) == 2 })
	p.stop()
	if got, want := eventsIn(t, out.String()), []string{"o1", "o3"}; !slices.Equal(got, want) {
		t.Errorf("the output has the events %v, want %v", got, want)
	}
	for _, line := range p.log.lines("") {
		if !strings.HasPrefix(line, `{"time":`) || strings.Contains(line, `"event_id"`) {
			t.Errorf("the log has the line %s", line)
		}
	}
}

// TestRun_relayStorageFails breaks the storage under a relay: the process ends
// with the code 1 and tells the output and the key.
func TestRun_relayStorageFails(t *testing.T) {
	checkGoroutines(t)
	broken := errors.New("disk is full")
	path := writeConfig(t, orders("storage: {in_memory: true}\n")+outputs("name: out, type: stdout"))
	p := startProcess(t, path, settings{before: func(number int) error {
		// The first write is the one of the batch.
		if number > 1 {
			return broken
		}
		return nil
	}})
	p.decide(order("o1", 100))
	if code := p.wait(); code != exitFailure {
		t.Errorf("exit code %d, want %d", code, exitFailure)
	}
	lines := p.log.lines("the engine failed")
	if len(lines) != 1 || !strings.Contains(lines[0], broken.Error()) || !strings.Contains(lines[0], "output out: ") || !strings.Contains(lines[0], "x/out/00000000000000000001") {
		t.Errorf("the log has %v, want the output, the key and the error of the storage", lines)
	}
}

// TestRun_stopWithMessageOnItsWay stops the process while a receiver thinks: the
// storage closes only after the relay has deleted what is delivered.
func TestRun_stopWithMessageOnItsWay(t *testing.T) {
	checkGoroutines(t)
	entered, answer := make(chan struct{}, 10), make(chan struct{})
	receiver := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		entered <- struct{}{}
		<-answer
	}))
	defer receiver.Close()
	release := sync.OnceFunc(func() { close(answer) })
	defer release()
	directory := t.TempDir()
	p := startProcess(t, writeConfig(t, orders(disk(directory))+outputs("name: hook, type: webhook, url: '"+receiver.URL+"', timeout: 60s")), settings{})
	p.decide(order("o1", 100) + "\n" + order("o2", 100))
	<-entered
	p.stops <- syscall.SIGTERM
	waitFor(t, "line about the stop", func() bool { return len(p.log.lines("the engine stops")) == 1 })
	release()
	if code := p.wait(); code != exitOK {
		t.Errorf("exit code %d, want 0: %s", code, p.log)
	}
	s := openDirectory(t, directory)
	if got, want := waiting(t, s), []string{"x/hook/00000000000000000002"}; !slices.Equal(got, want) {
		t.Errorf("the queue has %v, want %v", got, want)
	}
	if err := s.Close(); err != nil {
		t.Error(err)
	}
}

// childOfTest is set for the process that a test starts from its own binary.
const childOfTest = "UNIFRAUD_CHILD_OF_TEST"

// TestRun_brokenPipe has a real process whose standard output goes into a pipe
// that is closed: a system would end the process with a signal at the next write.
// It works on instead, and its messages wait.
func TestRun_brokenPipe(t *testing.T) {
	if path := os.Getenv(childOfTest); path != "" {
		os.Exit(run([]string{"run", "-c", path}, os.Stdout, os.Stderr, os.LookupEnv))
	}
	directory := t.TempDir()
	path := writeConfig(t, orders(disk(directory)+"server: {listen: '127.0.0.1:0'}\n")+outputs("name: out, type: stdout, retry: {min: 1ms, max: 1ms}"))
	child := exec.Command(os.Args[0], "-test.run=^TestRun_brokenPipe$")
	child.Env = append(os.Environ(), childOfTest+"="+path)
	log := &logBuffer{}
	child.Stderr = log
	stdout, err := child.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = child.Process.Kill() }()
	waitFor(t, "line about the start", func() bool { return len(log.lines("the engine has started")) == 1 })
	var started struct{ Listen string }
	if err := json.Unmarshal([]byte(log.lines("the engine has started")[0]), &started); err != nil {
		t.Fatal(err)
	}
	p := &process{t: t, url: "http://" + started.Listen}
	p.decide(order("o1", 100))
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if got := eventsIn(t, line); err != nil || !slices.Equal(got, []string{"o1"}) {
		t.Fatalf("the pipe has %s, error %v", line, err)
	}
	if err := stdout.Close(); err != nil {
		t.Fatal(err)
	}
	p.decide(order("o2", 100))
	waitFor(t, "line about the failure", func() bool { return len(log.lines("messages are not delivered")) > 0 })
	if got := log.lines("messages are not delivered")[0]; !strings.Contains(got, "broken pipe") || !strings.Contains(got, `"output":"out"`) {
		t.Errorf("the log has %s", got)
	}
	// The process is alive and stops as usual.
	p.decide(order("o3", 100))
	if err := child.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := child.Wait(); err != nil {
		t.Fatalf("the process ended with %v: %s", err, log)
	}
	s := openDirectory(t, directory)
	if got := waiting(t, s); len(got) != 2 {
		t.Errorf("the queue has %v, want the two messages that nobody has read", got)
	}
	if err := s.Close(); err != nil {
		t.Error(err)
	}
}
