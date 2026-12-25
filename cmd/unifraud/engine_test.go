package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/rule"
	"github.com/MoloF/unifraud/internal/source"
	"github.com/MoloF/unifraud/internal/store"
)

// waitLimit is how long a test waits for what must happen. It is far above
// what any step takes, so that a busy machine does not fail a test.
const waitLimit = 60 * time.Second

func waitFor(t testing.TB, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(waitLimit)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatalf("no %s in %v", what, waitLimit)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// checkGoroutines fails the test when a goroutine of the engine is alive after
// everything the test started is closed. It is called first, so its check runs
// last.
func checkGoroutines(t *testing.T) {
	t.Helper()
	t.Cleanup(func() {
		if t.Failed() {
			return
		}
		deadline := time.Now().Add(10 * time.Second)
		for {
			left := goroutinesIn("internal/engine.", "internal/source.", "internal/output.", "internal/store.", "internal/model.", "main.(*server)", "/pkg/kgo.", "badger/v4.")
			if len(left) == 0 {
				return
			}
			if time.Now().After(deadline) {
				t.Errorf("%d goroutines are left:\n%s", len(left), strings.Join(left, "\n\n"))
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	})
}

// goroutinesIn returns the stacks of the goroutines that are in a function with
// one of the texts in its name.
func goroutinesIn(texts ...string) []string {
	stacks := make([]byte, 4<<20)
	stacks = stacks[:runtime.Stack(stacks, true)]
	var found []string
	for _, stack := range strings.Split(string(stacks), "\n\n") {
		if slices.ContainsFunc(texts, func(text string) bool { return strings.Contains(stack, text) }) {
			found = append(found, stack)
		}
	}
	return found
}

// logBuffer collects what a command writes to stderr.
type logBuffer struct {
	mu   sync.Mutex
	data bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.data.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.data.String()
}

// lines returns the lines that hold a text.
func (b *logBuffer) lines(text string) []string {
	var found []string
	for _, line := range strings.Split(b.String(), "\n") {
		if line != "" && strings.Contains(line, text) {
			found = append(found, line)
		}
	}
	return found
}

// probe is the storage of a process: the test reads it while the process works,
// and stops an Apply when it wants to.
type probe struct {
	store.Store
	// before is called in front of an Apply with its number, from 1; an
	// error is returned instead of the Apply.
	before func(number int) error
	// beforeGet is called in front of a Get; an error is returned instead of
	// it.
	beforeGet func() error

	mu      sync.Mutex
	applies int
}

func (p *probe) Apply(ctx context.Context, b *store.Batch) error {
	p.mu.Lock()
	p.applies++
	number := p.applies
	p.mu.Unlock()
	if p.before != nil {
		if err := p.before(number); err != nil {
			return err
		}
	}
	return p.Store.Apply(ctx, b)
}

func (p *probe) Get(ctx context.Context, key []byte) ([]byte, bool, error) {
	if p.beforeGet != nil {
		if err := p.beforeGet(); err != nil {
			return nil, false, err
		}
	}
	return p.Store.Get(ctx, key)
}

// process is the command run at work inside the test.
type process struct {
	t   *testing.T
	log *logBuffer
	// stops and reloads take the signals.
	stops, reloads chan os.Signal
	// store and url are there when the process has started.
	store *probe
	url   string
	code  chan int
}

// settings are what a test changes in a process.
type settings struct {
	before    func(number int) error
	beforeGet func() error
	lookupEnv func(string) (string, bool)
	// stdout is the standard output; nil throws away what comes.
	stdout io.Writer
}

// startProcess runs the command with a config and waits until the server
// listens. The test ends the process with stop or waits for its end with wait.
func startProcess(t *testing.T, path string, change settings) *process {
	t.Helper()
	p := &process{t: t, log: &logBuffer{}, stops: make(chan os.Signal, 1), reloads: make(chan os.Signal, 1), code: make(chan int, 1)}
	if change.lookupEnv == nil {
		change.lookupEnv = noEnv
	}
	if change.stdout == nil {
		change.stdout = io.Discard
	}
	opened, listening := make(chan *probe, 1), make(chan string, 1)
	sys := system{
		notify: func() (stops, reloads <-chan os.Signal, off func()) { return p.stops, p.reloads, func() {} },
		openStore: func(settings config.Storage, log *slog.Logger) (store.Store, error) {
			under, err := openStore(settings, log)
			if err != nil {
				return nil, err
			}
			storage := &probe{Store: under, before: change.before, beforeGet: change.beforeGet}
			opened <- storage
			return storage, nil
		},
		listen: func(string) (net.Listener, error) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err == nil {
				listening <- listener.Addr().String()
			}
			return listener, err
		},
	}
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		p.code <- runEngine([]string{"-c", path}, change.stdout, p.log, change.lookupEnv, sys)
	}()
	t.Cleanup(func() {
		select {
		case <-ended:
		case p.stops <- syscall.SIGTERM:
			<-ended
		}
	})
	select {
	case address := <-listening:
		p.url = "http://" + address
		p.store = <-opened
	case <-ended:
		t.Fatalf("the process has ended at the start: %s", p.log)
	case <-time.After(waitLimit):
		t.Fatalf("the process does not listen in %v", waitLimit)
	}
	return p
}

func (p *process) wait() int {
	p.t.Helper()
	select {
	case code := <-p.code:
		return code
	case <-time.After(waitLimit):
		p.t.Fatalf("the process did not end in %v", waitLimit)
		return 0
	}
}

func (p *process) stop() {
	p.t.Helper()
	p.stops <- syscall.SIGTERM
	if code := p.wait(); code != exitOK {
		p.t.Fatalf("exit code %d after a signal to stop: %s", code, p.log)
	}
}

// answer is an answer of the server.
type answer struct {
	status int
	body   string
	err    error
}

// post sends records to the intake.
func (p *process) post(target, body string) answer {
	// A connection of its own: a server that stops does not wait for it.
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: waitLimit}
	got, err := client.Post(p.url+"/api/v1/ingest/"+target, "application/x-ndjson", strings.NewReader(body))
	if err != nil {
		return answer{err: err}
	}
	defer got.Body.Close()
	text, err := io.ReadAll(got.Body)
	return answer{got.StatusCode, string(text), err}
}

// decision is what the tests look at in a decision.
type decision struct {
	EventID   string   `json:"event_id"`
	EventType string   `json:"event_type"`
	Level     string   `json:"level"`
	Rules     []string `json:"rules"`
}

// decide sends one record and returns the decisions on it.
func (p *process) decide(body string) []decision {
	p.t.Helper()
	a := p.post("t?sync=1", body)
	if a.err != nil || a.status != http.StatusOK {
		p.t.Fatalf("answer %d %s, error %v", a.status, a.body, a.err)
	}
	var reply struct{ Decisions []decision }
	if err := json.Unmarshal([]byte(a.body), &reply); err != nil {
		p.t.Fatalf("decode %s: %v", a.body, err)
	}
	return reply.Decisions
}

func (p *process) position(topic string, partition int32) int64 {
	p.t.Helper()
	next, found, err := source.ReadPosition(context.Background(), p.store, "main", topic, partition)
	if err != nil {
		p.t.Fatalf("read position: %v", err)
	}
	if !found {
		return -1
	}
	return next
}

// dump returns everything under the prefixes of a storage.
func dump(t *testing.T, s store.Store) map[string]string {
	t.Helper()
	found := make(map[string]string)
	err := s.Scan(context.Background(), nil, nil, func(key, value []byte) (bool, error) {
		found[string(key)] = string(value)
		return true, nil
	})
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	return found
}

// openDirectory opens the data directory of a process that has ended.
func openDirectory(t *testing.T, directory string) store.Store {
	t.Helper()
	s, err := openStore(config.Storage{Path: directory, MemtableMB: 8, BlockCacheMB: 8}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("open the data directory: %v", err)
	}
	return s
}

// orders is the config of a route and a pipeline whose rule fires on orders of
// 100 and more. head holds the sections before them.
func orders(head string) string {
	return head + `routes:
  - name: orders
    topics: [t]
    event: {id: =body.id, time: =body.at, type: orders.created, entity: {type: user, id: =body.user}, attrs: {amount: =body.amount}}
pipelines:
  - name: user-orders
    entity_type: user
    model: {train: {every: 0}}
    features: [{name: orders_1h, agg: count, window: 1h}]
    rules:
      - {name: big, when: e.amount >= 100}
`
}

func disk(directory string) string {
	return "storage: {path: " + directory + ", memtable_mb: 8, block_cache_mb: 8}\n"
}

func order(id string, amount int) string {
	return fmt.Sprintf(`{"id": %q, "at": "2026-03-14T09:26:53.120Z", "user": "u1", "amount": %d}`, id, amount)
}

// broker is a broker of Kafka inside the test.
type broker struct {
	t      *testing.T
	fake   *kfake.Cluster
	client *kgo.Client
}

const partitions = 3

func newBroker(t *testing.T) *broker {
	t.Helper()
	fake, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(partitions, "t"))
	if err != nil {
		t.Fatalf("start the broker: %v", err)
	}
	t.Cleanup(fake.Close)
	client, err := kgo.NewClient(kgo.SeedBrokers(fake.ListenAddrs()...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatalf("open a client: %v", err)
	}
	t.Cleanup(client.Close)
	return &broker{t: t, fake: fake, client: client}
}

// produce writes count orders to every partition, with the numbers from first
// on; every third one fires the rule.
func (b *broker) produce(first, count int) {
	b.t.Helper()
	var records []*kgo.Record
	for partition := range int32(partitions) {
		for i := first; i < first+count; i++ {
			body := fmt.Sprintf(`{"id": "o%d-%d", "at": "2026-03-14T%02d:26:53.120Z", "user": "u%d", "amount": %d}`, partition, i, i%24, i%5, 60+i%3*20)
			records = append(records, &kgo.Record{Topic: "t", Partition: partition, Value: []byte(body)})
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	defer cancel()
	if err := b.client.ProduceSync(ctx, records...).FirstErr(); err != nil {
		b.t.Fatalf("produce: %v", err)
	}
}

func (b *broker) source(group, start string) string {
	return fmt.Sprintf("sources:\n  - {name: main, type: kafka, brokers: [%q], group: %s, start: %s}\n", b.fake.ListenAddrs()[0], group, start)
}

// waitPositions waits until every partition has a position in the storage.
func (p *process) waitPositions(want int64) {
	p.t.Helper()
	waitFor(p.t, fmt.Sprintf("position %d of every partition", want), func() bool {
		for partition := range int32(partitions) {
			if p.position("t", partition) != want {
				return false
			}
		}
		return true
	})
}

// TestRun_applyError has a storage that fails in the middle of a stream: the
// process ends with the code 1, and neither Kafka nor the client of HTTP hears
// that the records are taken. The next process reads on, and the storage ends as
// after a run without a failure.
func TestRun_applyError(t *testing.T) {
	checkGoroutines(t)
	b := newBroker(t)
	b.produce(0, 40)
	config := func(directory, group string) string {
		return writeConfig(t, orders(disk(directory)+"engine: {max_batch: 10}\n"+b.source(group, "earliest")))
	}
	whole := t.TempDir()
	p := startProcess(t, config(whole, "whole"), settings{})
	p.waitPositions(40)
	want := dump(t, p.store)
	p.stop()

	directory := t.TempDir()
	broken := errors.New("disk is full")
	for _, failure := range []int{3, 1, 6} {
		p = startProcess(t, config(directory, "failing"), settings{before: func(number int) error {
			if number >= failure {
				return broken
			}
			return nil
		}})
		if code := p.wait(); code != exitFailure {
			t.Fatalf("exit code %d, want %d", code, exitFailure)
		}
		if lines := p.log.lines(broken.Error()); len(lines) != 1 || !strings.Contains(lines[0], `"level":"ERROR"`) {
			t.Errorf("the log tells of the storage in %q, want one error", lines)
		}
		saved := openDirectory(t, directory)
		committed, err := kadm.NewClient(b.client).FetchOffsets(context.Background(), "failing")
		if err != nil {
			t.Fatal(err)
		}
		committed.Each(func(o kadm.OffsetResponse) {
			next, _, err := source.ReadPosition(context.Background(), saved, "main", o.Topic, o.Partition)
			if err != nil || o.At > next {
				t.Errorf("Kafka has the offset %d of the partition %d, the storage %d, error %v", o.At, o.Partition, next, err)
			}
		})
		if err := saved.Close(); err != nil {
			t.Fatal(err)
		}
	}
	p = startProcess(t, config(directory, "failing"), settings{})
	p.waitPositions(40)
	if got := dump(t, p.store); !reflect.DeepEqual(got, want) {
		t.Errorf("the storage differs from the one of a run without a failure:\n%v, want\n%v", got, want)
	}
	p.stop()

	// A request whose records are not written gets no 200.
	p = startProcess(t, writeConfig(t, orders("storage: {in_memory: true}\n")), settings{before: func(int) error { return broken }})
	if a := p.post("t", order("o1", 1)); a.err != nil || a.status != http.StatusServiceUnavailable {
		t.Errorf("answer %d %s, error %v; want 503", a.status, a.body, a.err)
	}
	if code := p.wait(); code != exitFailure {
		t.Errorf("exit code %d, want %d", code, exitFailure)
	}
	if lines := p.log.lines(broken.Error()); len(lines) != 1 {
		t.Errorf("the log tells of the storage in %q, want one error", lines)
	}
}

// TestRun_reloadReadError has a storage that does not read when the config is
// read again: the process ends with the code 1, and the log has the error once
// and does not tell that the former config holds.
func TestRun_reloadReadError(t *testing.T) {
	checkGoroutines(t)
	broken := errors.New("disk is broken")
	var fails atomic.Bool
	text := orders("storage: {in_memory: true}\n")
	path := writeConfig(t, text)
	p := startProcess(t, path, settings{beforeGet: func() error {
		if fails.Load() {
			return broken
		}
		return nil
	}})
	// A request without its end holds the process until the reload is over.
	client := p.send("POST /api/v1/ingest/t HTTP/1.1\r\nHost: engine\r\nContent-Length: 1000\r\n\r\n{")
	waitFor(t, "request in the intake", func() bool { return len(goroutinesIn("source.(*Ingest).ServeHTTP")) == 1 })
	fails.Store(true)
	// The rules of the administrator for a new pipeline are read.
	if err := os.WriteFile(path, []byte(text+"  - {name: others, model: {train: {every: 0}}, entity_type: user}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	p.reloads <- syscall.SIGHUP
	waitFor(t, "end of the reload", func() bool { return len(goroutinesIn("(*server).reloadOn")) == 0 })
	client.Close()
	if code := p.wait(); code != exitFailure {
		t.Errorf("exit code %d, want %d", code, exitFailure)
	}
	if lines := p.log.lines(broken.Error()); len(lines) != 1 || !strings.Contains(lines[0], `"level":"ERROR"`) {
		t.Errorf("the log tells of the storage in %q, want one error", lines)
	}
	if lines := p.log.lines("the config is not reloaded"); len(lines) != 0 {
		t.Errorf("the log has %q, and the process has ended", lines)
	}
}

// TestRun_sigterm stops a process while a batch is being written: the batch is
// written and acknowledged, the requests that wait are refused, the code is 0.
func TestRun_sigterm(t *testing.T) {
	checkGoroutines(t)
	directory := t.TempDir()
	held, release := make(chan struct{}), make(chan struct{})
	open := sync.OnceFunc(func() { close(release) })
	defer open()
	p := startProcess(t, writeConfig(t, orders(disk(directory)+"engine: {linger: 0}\n")), settings{before: func(int) error {
		held <- struct{}{}
		<-release
		return nil
	}})
	post := func(id string) chan answer {
		answers := make(chan answer, 1)
		go func() { answers <- p.post("t", order(id, 1)) }()
		return answers
	}
	taken := post("o1")
	<-held
	waiting := []chan answer{post("o2"), post("o3")}
	waitFor(t, "requests that wait in the intake", func() bool { return len(goroutinesIn("source.(*Ingest).ServeHTTP")) == 3 })
	p.stops <- syscall.SIGTERM
	waitFor(t, "line about the stop", func() bool { return len(p.log.lines("the engine stops")) == 1 })
	select {
	case code := <-p.code:
		t.Fatalf("the process has ended with the code %d in the middle of a batch", code)
	case <-time.After(50 * time.Millisecond):
	}
	open()
	if a := <-taken; a.err != nil || a.status != http.StatusOK {
		t.Errorf("the taken request got %d %s, error %v; want 200", a.status, a.body, a.err)
	}
	for _, answers := range waiting {
		if a := <-answers; a.err != nil || a.status != http.StatusServiceUnavailable {
			t.Errorf("a waiting request got %d %s, error %v; want 503", a.status, a.body, a.err)
		}
	}
	if code := p.wait(); code != exitOK {
		t.Errorf("exit code %d, want 0: %s", code, p.log)
	}
	saved := openDirectory(t, directory)
	defer saved.Close()
	if next, _, err := source.ReadPosition(context.Background(), saved, "http", "t", -1); err != nil || next != 1 {
		t.Errorf("position %d, error %v; want 1", next, err)
	}
}

// TestRun_reloadDoesNotHoldStop has a reload that hangs at reading the config:
// the process stops without it.
func TestRun_reloadDoesNotHoldStop(t *testing.T) {
	hangs, open := make(chan struct{}), make(chan struct{})
	var mu sync.Mutex
	calls := 0
	path := writeConfig(t, orders("storage: {in_memory: true}\nserver: {listen: '${LISTEN}'}\n"))
	p := startProcess(t, path, settings{lookupEnv: func(string) (string, bool) {
		mu.Lock()
		calls++
		first := calls == 1
		mu.Unlock()
		if !first {
			close(hangs)
			<-open
		}
		return ":0", true
	}})
	defer close(open)
	p.reloads <- syscall.SIGHUP
	<-hangs
	p.stop()
}

// TestRun_latestPosition has a source that starts from the end of the log: the
// place is saved before the first record, so what comes while the process is
// down is read by the next one.
func TestRun_latestPosition(t *testing.T) {
	checkGoroutines(t)
	b := newBroker(t)
	b.produce(0, 5)
	path := writeConfig(t, orders(disk(t.TempDir())+b.source("late", "latest")))
	p := startProcess(t, path, settings{})
	p.waitPositions(5)
	if got := dump(t, p.store); len(got) != partitions {
		t.Errorf("the storage has %v, want the positions alone", got)
	}
	p.stop()

	b.produce(5, 7)
	p = startProcess(t, path, settings{})
	p.waitPositions(12)
	events := 0
	for key, value := range dump(t, p.store) {
		if !strings.HasPrefix(key, "n/") {
			continue
		}
		var hour struct{ Events int }
		if err := json.Unmarshal([]byte(value), &hour); err != nil {
			t.Fatal(err)
		}
		events += hour.Events
	}
	if want := 7 * partitions; events != want {
		t.Errorf("%d events are processed, want the %d that came between the runs", events, want)
	}
	p.stop()
}

// TestRun_reload sends SIGHUP with configs that must not be taken and with one
// that must.
func TestRun_reload(t *testing.T) {
	checkGoroutines(t)
	directory := t.TempDir()
	good := orders(disk(directory) + "server: {admin_token: '${TOKEN}'}\n")
	path := writeConfig(t, good)
	// The storage has an overlay with a rule of its own.
	saved := openDirectory(t, directory)
	writes := store.NewBatch()
	overlay := rule.Overlay{Added: []rule.Rule{{Name: "added", When: "e.amount >= 200"}}, Time: time.Unix(1773480413, 0)}
	if err := rule.Put(writes, "user-orders", 1, overlay); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(saved.Apply(context.Background(), writes), saved.Close()); err != nil {
		t.Fatal(err)
	}
	const token = "token-7f3a"
	p := startProcess(t, path, settings{lookupEnv: func(string) (string, bool) { return token, true }})
	number := 0
	rules := func(amount int) []string {
		t.Helper()
		number++
		decisions := p.decide(order(fmt.Sprintf("o%d", number), amount))
		if len(decisions) != 1 {
			t.Fatalf("%d decisions on a record", len(decisions))
		}
		return decisions[0].Rules
	}
	if got := rules(200); !reflect.DeepEqual(got, []string{"big", "added"}) {
		t.Fatalf("rules %q at the start, want big and added", got)
	}

	tests := []struct {
		name, text string
		// want are the parts of the line of the log.
		want []string
	}{
		{"broken expression", strings.Replace(good, "e.amount >= 100", "e.amount >=", 1), []string{"pipelines[0].rules[0].when"}},
		{"name of an added rule", good + "      - {name: added, when: 'true'}\n", []string{"pipeline user-orders", "rule added"}},
		{"engine", "engine: {max_batch: 777}\n" + good, []string{"engine.max_batch", "restart"}},
		{"token", strings.Replace(good, "'${TOKEN}'", "another-token", 1), []string{"server.admin_token"}},
		{"unknown key", "engines: {}\n" + good, []string{"engines"}},
	}
	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// The route of a refused file must not come alone either.
			text := strings.Replace(tt.text, "type: orders.created", "type: orders.other", 1)
			if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
				t.Fatal(err)
			}
			p.reloads <- syscall.SIGHUP
			waitFor(t, "line about the refusal", func() bool { return len(p.log.lines("the config is not reloaded")) == i+1 })
			line := p.log.lines("the config is not reloaded")[i]
			for _, want := range append(tt.want, `"level":"WARN"`) {
				if !strings.Contains(line, want) {
					t.Errorf("the line %s has no %q", line, want)
				}
			}
			// The time of the line and the path of the file have digits of
			// their own.
			var told struct{ Error string }
			if err := json.Unmarshal([]byte(line), &told); err != nil {
				t.Fatal(err)
			}
			reason := strings.ReplaceAll(told.Error, path, "")
			for _, value := range []string{"777", token, "another-token"} {
				if reason == "" || strings.Contains(reason, value) {
					t.Errorf("the reason %q is empty or has the value %s", reason, value)
				}
			}
			decisions := p.decide(order("refused-"+fmt.Sprint(i), 200))
			if len(decisions) != 1 || decisions[0].EventType != "orders.created" || !reflect.DeepEqual(decisions[0].Rules, []string{"big", "added"}) {
				t.Errorf("decisions %+v, want one by the former config", decisions)
			}
		})
	}

	// A new route and another rule. The requests go on all the time, and each
	// batch sees one config whole: a decision by the new rule comes with one on
	// the event of the new route.
	next := strings.Replace(good, "e.amount >= 100", "e.amount >= 50", 1)
	next = strings.Replace(next, "pipelines:", `  - {name: visits, topics: [t], event: {id: =body.id, time: =body.at, type: users.seen, entity: {type: user, id: =body.user}}}
pipelines:`, 1)
	if err := os.WriteFile(path, []byte(next), 0o600); err != nil {
		t.Fatal(err)
	}
	p.reloads <- syscall.SIGHUP
	waitFor(t, "decision by the new config", func() bool {
		number++
		// The attribute is absent in an event of the new route.
		body := order(fmt.Sprintf("o%d", number), 70)
		decisions := p.decide(body + "\n" + strings.Replace(body, `"o`, `"p`, 1))
		var got []string
		for _, d := range decisions {
			got = append(got, d.EventType+" "+strings.Join(d.Rules, ","))
		}
		old := []string{"orders.created ", "orders.created "}
		new := []string{"orders.created big", "users.seen ", "orders.created big", "users.seen "}
		if !reflect.DeepEqual(got, old) && !reflect.DeepEqual(got, new) {
			t.Fatalf("a batch is processed by two configs: %q", got)
		}
		return reflect.DeepEqual(got, new)
	})
	waitFor(t, "line about the reload", func() bool { return len(p.log.lines("the config is reloaded")) == 1 })
	p.stop()
}

// runToFail runs the command where it must not start. A signal to stop waits for
// it: if it starts all the same, it ends at once with the code 0.
func runToFail(args ...string) (code int, stdout, stderr string) {
	sys := realSystem()
	sys.notify = func() (stops, reloads <-chan os.Signal, off func()) {
		waiting := make(chan os.Signal, 1)
		waiting <- syscall.SIGTERM
		return waiting, nil, func() {}
	}
	var out, errOut bytes.Buffer
	code = runEngine(args, &out, &errOut, noEnv, sys)
	return code, out.String(), errOut.String()
}

// TestRun_badOverlay has a storage whose overlay or override does not go
// together with the file: the process does not start and tells where the
// trouble is.
func TestRun_badOverlay(t *testing.T) {
	overlay := func(rules ...rule.Rule) func(b *store.Batch) error {
		return func(b *store.Batch) error {
			return rule.Put(b, "user-orders", 3, rule.Overlay{Added: rules, Time: time.Unix(1773480413, 0)})
		}
	}
	override := func(value string) func(b *store.Batch) error {
		return func(b *store.Batch) error {
			b.Put([]byte("p/user-orders"), []byte(value))
			return nil
		}
	}
	tests := []struct {
		name string
		put  func(b *store.Batch) error
		want []string
	}{
		{"no such feature", overlay(rule.Rule{Name: "lost", When: "f.orders_9h > 1"}), []string{"pipeline user-orders", "rule lost", "orders_9h"}},
		{"a name of the file", overlay(rule.Rule{Name: "big", When: "true"}), []string{"pipeline user-orders", "rule big"}},
		{"flag_at above act_at", override(`{"v":1,"flag_at":0.9995}`), []string{"pipeline user-orders", "policy.flag_at"}},
		{"act_at above 1", override(`{"v":1,"act_at":1.5}`), []string{"pipeline user-orders", "policy.act_at"}},
		{"unknown mode", override(`{"v":1,"mode":"loud"}`), []string{"pipeline user-orders", "policy.mode"}},
		{"broken overlay", func(b *store.Batch) error { b.Put([]byte("r/user-orders"), []byte(`{"v":1`)); return nil }, []string{"r/user-orders"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			directory := t.TempDir()
			saved := openDirectory(t, directory)
			writes := store.NewBatch()
			if err := errors.Join(tt.put(writes), saved.Apply(context.Background(), writes), saved.Close()); err != nil {
				t.Fatal(err)
			}
			code, stdout, stderr := runToFail("-c", writeConfig(t, orders(disk(directory)+"server: {listen: '127.0.0.1:0'}\n")))
			if code != exitFailure || stdout != "" {
				t.Fatalf("exit code %d, want %d\nstdout: %s\nstderr: %s", code, exitFailure, stdout, stderr)
			}
			for _, want := range tt.want {
				if !strings.Contains(stderr, want) {
					t.Errorf("stderr has no %q: %s", want, stderr)
				}
			}
		})
	}
}

// TestRun_codes goes through the ends of the command, with the signals, the
// storage and the network of the system.
func TestRun_codes(t *testing.T) {
	checkGoroutines(t)
	busyDirectory := t.TempDir()
	saved := openDirectory(t, busyDirectory)
	defer saved.Close()
	busyAddress, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer busyAddress.Close()
	free := "server: {listen: '127.0.0.1:0'}\n"
	tests := []struct {
		name, text string
		args       []string
		code       int
		want       string
	}{
		{"busy data directory", orders(free + disk(busyDirectory)), nil, 1, busyDirectory},
		{"data directory in a file", orders(free + disk(filepath.Join(writeConfig(t, ""), "data"))), nil, 1, "open storage"},
		{"busy address", orders("server: {listen: '" + busyAddress.Addr().String() + "'}\n" + disk(t.TempDir())), nil, 1, "server.listen"},
		{"wrong config", orders("engine: {max_batch: 0}\n"), nil, 2, "engine.max_batch"},
		{"unknown flag", orders(""), []string{"--port", "80"}, 2, "-port"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			code, stdout, stderr := runToFail(append([]string{"-c", writeConfig(t, tt.text)}, tt.args...)...)
			if code != tt.code || stdout != "" || !strings.Contains(stderr, tt.want) {
				t.Errorf("exit code %d, want %d with %q in stderr\nstdout: %s\nstderr: %s", code, tt.code, tt.want, stdout, stderr)
			}
		})
	}
	for _, signal := range []syscall.Signal{syscall.SIGTERM, syscall.SIGINT} {
		t.Run(signal.String(), func(t *testing.T) {
			log := &logBuffer{}
			done := make(chan int, 1)
			path := writeConfig(t, orders(free+disk(t.TempDir())))
			go func() { done <- run([]string{"run", "-c", path}, io.Discard, log, noEnv) }()
			// The signals of the whole test process go to the command from
			// the moment it takes them.
			waitFor(t, "line about the start", func() bool { return len(log.lines("the engine has started")) == 1 })
			for _, next := range []syscall.Signal{syscall.SIGHUP, signal} {
				if err := syscall.Kill(os.Getpid(), next); err != nil {
					t.Fatal(err)
				}
				if next == syscall.SIGHUP {
					waitFor(t, "line about the reload", func() bool { return len(log.lines("the config is reloaded")) == 1 })
				}
			}
			select {
			case code := <-done:
				if code != exitOK {
					t.Errorf("exit code %d, want 0: %s", code, log)
				}
			case <-time.After(waitLimit):
				t.Fatalf("the process did not end in %v", waitLimit)
			}
		})
	}
}

// TestRun_signalsAtStart has the signals of the system come while the storage
// opens, reloads before the stop: the stop is not lost among them.
func TestRun_signalsAtStart(t *testing.T) {
	checkGoroutines(t)
	opening, open := make(chan struct{}), make(chan struct{})
	sys := realSystem()
	sys.openStore = func(settings config.Storage, log *slog.Logger) (store.Store, error) {
		close(opening)
		<-open
		return openStore(settings, log)
	}
	log := &logBuffer{}
	done := make(chan int, 1)
	path := writeConfig(t, orders("server: {listen: '127.0.0.1:0'}\nstorage: {in_memory: true}\n"))
	go func() { done <- runEngine([]string{"-c", path}, io.Discard, log, noEnv, sys) }()
	<-opening
	// The test hears the signals too: it goes on when they have come.
	heard := make(chan os.Signal, 2)
	signal.Notify(heard, syscall.SIGHUP, syscall.SIGTERM)
	defer signal.Stop(heard)
	for _, next := range []syscall.Signal{syscall.SIGHUP, syscall.SIGTERM} {
		if err := syscall.Kill(os.Getpid(), next); err != nil {
			t.Fatal(err)
		}
		if got := <-heard; got != next {
			t.Fatalf("the signal %v came, want %v", got, next)
		}
	}
	close(open)
	select {
	case code := <-done:
		if code != exitOK {
			t.Errorf("exit code %d, want 0: %s", code, log)
		}
	case <-time.After(waitLimit):
		t.Fatalf("the process did not end in %v: %s", waitLimit, log)
	}
}

// TestRun_logs looks for secrets and for the data of events in everything the
// process says from its start to its end.
func TestRun_logs(t *testing.T) {
	checkGoroutines(t)
	b := newBroker(t)
	secrets := map[string]string{"TOKEN": "token-7f3a", "PASSWORD": "password-7f3a", "BROKEN": "broken-7f3a\nengine: {workers: 1}"}
	lookupEnv := func(name string) (string, bool) { value, ok := secrets[name]; return value, ok }
	text := orders(disk(t.TempDir()) + `server: {admin_token: '${TOKEN}'}
sources:
  - {name: main, type: kafka, brokers: ["` + b.fake.ListenAddrs()[0] + `"], sasl: {mechanism: plain, username: reader-7f3a, password: '${PASSWORD}'}}
`)
	path := writeConfig(t, text)
	p := startProcess(t, path, settings{lookupEnv: lookupEnv})
	records := []string{
		`{"id": "o1", "at": "2026-03-14T09:26:53.120Z", "user": "u1", "amount": "amount-7f3a"}`,
		`{"id": "o2", "at": "at-7f3a", "user": "u1", "amount": 1}`,
		`body-7f3a`,
	}
	if a := p.post("t?sync=1", strings.Join(records, "\n")); a.status != http.StatusOK || !strings.Contains(a.body, `"dlq":2`) {
		t.Fatalf("answer %d %s, error %v", a.status, a.body, a.err)
	}
	for i, next := range []string{
		strings.Replace(text, "'${TOKEN}'", "changed-7f3a", 1),
		strings.Replace(text, "'${TOKEN}'", "${BROKEN}", 1),
		strings.Replace(text, "'${TOKEN}'", "[token-list-7f3a]", 1),
		strings.Replace(text, "type: user,", "type: user, id: 1,", 1),
	} {
		if err := os.WriteFile(path, []byte(next), 0o600); err != nil {
			t.Fatal(err)
		}
		p.reloads <- syscall.SIGHUP
		waitFor(t, "line about the refusal", func() bool { return len(p.log.lines("the config is not reloaded")) == i+1 })
	}
	if err := os.WriteFile(path, []byte(strings.Replace(text, "e.amount >= 100", "e.amount >= 50", 1)), 0o600); err != nil {
		t.Fatal(err)
	}
	p.reloads <- syscall.SIGHUP
	waitFor(t, "line about the reload", func() bool { return len(p.log.lines("the config is reloaded")) == 1 })
	p.stop()

	said := p.log.String()
	if at := strings.Index(said, "7f3a"); at >= 0 {
		t.Errorf("the log has a secret or the data of an event: ...%s...", said[max(0, at-200):min(len(said), at+50)])
	}
	if lines := p.log.lines("does not check server.admin_token"); len(lines) != 1 || !strings.Contains(lines[0], `"level":"WARN"`) {
		t.Errorf("lines about the token that is not checked: %v", lines)
	}
	for _, line := range p.log.lines("") {
		if !json.Valid([]byte(line)) {
			t.Errorf("a line of the log is not JSON: %s", line)
		}
	}
	for _, want := range []string{"the engine has started", "records went to the DLQ", "the engine stops", "the engine has stopped"} {
		if len(p.log.lines(want)) == 0 {
			t.Errorf("the log has no line %q", want)
		}
	}
}

// TestRun_startsWithAccepted gives the command configs at the limits of the
// check: what validate takes, run must start with.
func TestRun_startsWithAccepted(t *testing.T) {
	checkGoroutines(t)
	kafka := func(keys string) string {
		return "sources:\n  - {name: main, type: kafka, brokers: ['127.0.0.1:1'], " + keys + "}\n"
	}
	const memory = "storage: {in_memory: true}\n"
	long := strings.Repeat("x", 249)
	for name, text := range map[string]string{
		"longest names":              memory + kafka("topics: ["+long+"], dlq_topic: "+strings.Repeat("y", 249)+", group: "+strings.Repeat("g", 16382)),
		"longest name and a pattern": memory + kafka("topics: ["+long+", '*"+long+"*']"),
		"signs in a pattern":         memory + kafka(`topics: ['(*', '[a', '\*', 'a b']`),
		"every form of an address":   memory + strings.Replace(kafka("topics: [a]"), "'127.0.0.1:1'", "'127.0.0.1:1', '::1', '[::1]', '[::1]:1', 127.0.0.1", 1),
		"memory of any size":         "storage: {in_memory: true, path: '', memtable_mb: 9223372036854775807, block_cache_mb: 9223372036854775807, cache_entities: 9223372036854775807}\n",
		"most workers":               memory + "engine: {workers: 1024}\npipelines:\n  - {name: user-orders, entity_type: user}\n",
		"batches of any size":        memory + "engine: {max_batch: 9223372036854775807, linger: 0, watchdog: 0}\n" + kafka("topics: [a]"),
		"outputs of any size": memory + `outputs:
  - {name: topic, type: kafka, brokers: ['127.0.0.1:1'], topic: ` + long + `, batch: 9223372036854775807, timeout: 1ns, retry: {min: 1ns, max: 106751d, jitter: 0.99}}
  - {name: topic-2, type: kafka, brokers: ['::1'], topic: a, batch: 1, timeout: 106751d, retry: {min: 106751d, max: 106751d, jitter: 0}}
  - {name: hook, type: webhook, url: 'http://127.0.0.1:1/a?b=c', batch: 9223372036854775807, timeout: 106751d}
  - {name: file, type: file, path: ` + t.TempDir() + `/none/a.jsonl, timeout: 1ns}
  - {name: out, type: stdout}
`,
		"lifetimes of any length": "storage: {path: " + t.TempDir() + ", memtable_mb: 8, block_cache_mb: 8, decision_ttl: 106751d, dlq_ttl: 106751d, gc_every: 0}\n",
	} {
		t.Run(name, func(t *testing.T) {
			path := writeConfig(t, text)
			if code, _, stderr := execute([]string{"validate", "-c", path}, noEnv); code != exitOK {
				t.Fatalf("validate: exit code %d, %s", code, stderr)
			}
			startProcess(t, path, settings{}).stop()
		})
	}
	// The process of the test listens where the test says, so the address is
	// tried apart.
	for _, address := range []string{"127.0.0.1:0", "localhost:0", "[127.0.0.1]:0", "127.0.0.1:00000"} {
		cfg, _, err := config.Load(writeConfig(t, "server: {listen: '"+address+"'}\n"), noEnv)
		if err != nil {
			t.Fatalf("%s: %v", address, err)
		}
		listener, err := realSystem().listen(cfg.Server.Listen)
		if err != nil {
			t.Errorf("%s: %v", address, err)
			continue
		}
		if err := listener.Close(); err != nil {
			t.Errorf("%s: close: %v", address, err)
		}
	}
}
