package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/output"
	"github.com/MoloF/unifraud/internal/store"
)

// flagBig is a rule of oneConfig: it flags the amounts above 5.
const flagBig = "      - {name: big, when: e.amount > 5}\n"

// withOutputs adds outputs to the text of a config.
func withOutputs(text string, outputs ...string) string {
	text += "outputs:\n"
	for _, described := range outputs {
		text += "  - {" + described + "}\n"
	}
	return text
}

// bigOrder is a record for oneConfig that the rule flagBig flags. Every one has
// its own ID and entity.
func bigOrder(number int) string { return anOrder(number, 10) }

func anOrder(number, amount int) string {
	at := start.Add(time.Duration(number) * time.Second).Format(time.RFC3339Nano)
	return fmt.Sprintf(`{"id": "o%d", "at": %q, "user": "u%d", "amount": %d}`, number, at, number%7, amount)
}

func bigOrders(from, count int) []string {
	bodies := make([]string, count)
	for i := range bodies {
		bodies[i] = bigOrder(from + i)
	}
	return bodies
}

// message is what the tests read of a message of an output.
type message struct {
	ID       string      `json:"id"`
	Kind     string      `json:"kind"`
	Pipeline string      `json:"pipeline"`
	EventID  string      `json:"event_id"`
	Level    event.Level `json:"level"`
	RawLevel event.Level `json:"raw_level"`
	text     string
}

func readMessage(t testing.TB, text string) message {
	t.Helper()
	m := message{text: text}
	if err := json.Unmarshal([]byte(text), &m); err != nil {
		t.Fatalf("read a message: %v\n%s", err, text)
	}
	return m
}

func eventsOf(messages []message) []string {
	events := make([]string, len(messages))
	for i := range messages {
		events[i] = messages[i].EventID
	}
	return events
}

// eventIDs are the IDs of the events of bigOrders.
func eventIDs(from, count int) []string {
	ids := make([]string, count)
	for i := range ids {
		ids[i] = fmt.Sprintf("o%d", from+i)
	}
	return ids
}

// receiver is the receiver of a webhook.
type receiver struct {
	*httptest.Server
	t testing.TB

	mu sync.Mutex
	// got are the messages that are acknowledged, asked the number of requests.
	got   []message
	asked int
	// status is the answer; 0 is 200.
	status int
	// entered gets a value when a request has come, and hold lets it be
	// answered; both are nil for a receiver that does not hang.
	entered, hold chan struct{}

	opened, closed atomic.Int64
}

func newReceiver(t testing.TB) *receiver {
	t.Helper()
	r := &receiver{t: t}
	r.Server = httptest.NewUnstartedServer(http.HandlerFunc(r.serve))
	r.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateNew:
			r.opened.Add(1)
		case http.StateClosed:
			r.closed.Add(1)
		}
	}
	r.Start()
	t.Cleanup(r.Close)
	return r
}

func (r *receiver) serve(w http.ResponseWriter, request *http.Request) {
	body, err := io.ReadAll(request.Body)
	if err != nil {
		r.t.Errorf("read a request: %v", err)
		return
	}
	r.mu.Lock()
	r.asked++
	entered, hold := r.entered, r.hold
	r.mu.Unlock()
	if hold != nil {
		entered <- struct{}{}
		<-hold
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.status != 0 {
		w.WriteHeader(r.status)
		return
	}
	m := readMessage(r.t, string(body))
	if key := request.Header.Get("Idempotency-Key"); key != m.ID {
		r.t.Errorf("the request has the key %q, and the message the ID %q", key, m.ID)
	}
	r.got = append(r.got, m)
}

// hang makes the receiver hold its answers. The function it returns lets it
// answer again and may be called several times.
func (r *receiver) hang() (release func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	hold := make(chan struct{})
	r.entered, r.hold = make(chan struct{}, 1000), hold
	return sync.OnceFunc(func() {
		r.mu.Lock()
		r.hold = nil
		r.mu.Unlock()
		close(hold)
	})
}

func (r *receiver) messages() []message {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.got)
}

func (r *receiver) requests() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.asked
}

// hook describes an output into the receiver, with short delays and a timeout no
// test comes to.
func (r *receiver) hook(name, more string) string {
	return fmt.Sprintf("name: %s, type: webhook, url: %q, timeout: 60s, retry: {min: 1ms, max: 1ms}%s", name, r.URL, more)
}

// heldOut is a standard output that holds what is written until the test lets it
// go. Unlike a receiver it needs no network, so that synctest can tell when
// everybody else has nothing left to do.
type heldOut struct {
	logBuffer
	entered, hold chan struct{}
	writes        atomic.Int64
}

func newHeldOut() *heldOut {
	return &heldOut{entered: make(chan struct{}, 1000), hold: make(chan struct{})}
}

func (o *heldOut) Write(text []byte) (int, error) {
	o.writes.Add(1)
	o.entered <- struct{}{}
	<-o.hold
	return o.logBuffer.Write(text)
}

// release lets go what is written and what will be.
func (o *heldOut) release() { close(o.hold) }

// readMessages reads messages, a line each.
func readMessages(t testing.TB, lines []string) []message {
	t.Helper()
	messages := make([]message, len(lines))
	for i, line := range lines {
		messages[i] = readMessage(t, line)
	}
	return messages
}

// queued returns the messages of a queue in their order.
func queued(t testing.TB, s store.Store, name string) []message {
	t.Helper()
	entries := scan(t, s, store.KeyPrefix(store.PrefixOutbox, name))
	messages := make([]message, 0, len(entries))
	for _, key := range slices.Sorted(maps.Keys(entries)) {
		_, body, found := strings.Cut(entries[key], "\n")
		if !found {
			t.Fatalf("the value of %s is %s", key, entries[key])
		}
		messages = append(messages, readMessage(t, body))
	}
	return messages
}

// decisions returns the saved decisions by their IDs.
func decisions(t testing.TB, s store.Store) map[string]string {
	t.Helper()
	found := make(map[string]string)
	for key, value := range scan(t, s, store.KeyPrefix(store.PrefixDecision)) {
		found[key[strings.LastIndex(key, "/")+1:]] = value
	}
	return found
}

// TestEngine_outboxCommit has a storage that does not take a batch, or takes it
// and does not make it last. The receiver must not hear of its decisions.
func TestEngine_outboxCommit(t *testing.T) {
	broken := errors.New("disk is full")
	t.Run("not written", func(t *testing.T) {
		checkGoroutines(t)
		storage, to := newProbe(newMemory(t, store.Budget{})), newReceiver(t)
		storage.before = func(int, *store.Batch) error { return broken }
		log := newRecordLog("main", "t", bigOrders(0, 3)...)
		cfg := loadConfig(t, withOutputs(oneConfig(flagBig, lowPolicy), to.hook("results", "")))
		if err := run(t, newEngine(t, cfg, storage, map[string]*recordLog{"main": log})).wait(); !errors.Is(err, broken) {
			t.Fatalf("Run returned %v, want the error of the storage", err)
		}
		if got := queued(t, storage, "results"); len(got) != 0 || to.requests() != 0 {
			t.Errorf("%d messages are in the queue and %d requests are made, want none", len(got), to.requests())
		}
	})
	t.Run("written and not synced", func(t *testing.T) {
		// Without a network the test can tell that the relay has nothing to do.
		synctest.Test(t, func(t *testing.T) {
			storage, out := newProbe(newMemory(t, store.Budget{})), &logBuffer{}
			syncs := 0
			storage.onSync = func() error {
				// The messages are in the storage and the relay is at work: it has
				// the time to send them if it may.
				syncs++
				if got := queued(t, storage.Store, "results"); len(got) == 0 {
					t.Error("no messages are in the queue at the sync; the test checks nothing")
				}
				synctest.Wait()
				if got, want := len(out.lines("")), (syncs-1)*3; got != want {
					t.Errorf("at sync %d the output has %d messages, want %d", syncs, got, want)
				}
				if syncs == 3 {
					return broken
				}
				return nil
			}
			log := newRecordLog("main", "t", bigOrders(0, 3)...)
			o := options(loadConfig(t, withOutputs(oneConfig(flagBig, lowPolicy), "name: results, type: stdout")), storage, map[string]*recordLog{"main": log}, &logBuffer{})
			o.Stdout = out
			started := storage.skipStart()
			e, err := New(context.Background(), o)
			started()
			if err != nil {
				t.Fatal(err)
			}
			r := run(t, e)
			for sent := 3; sent <= 6; sent += 3 {
				waitFor(t, "delivery", func() bool { return len(out.lines("")) == sent })
				log.add(bigOrders(sent, 3)...)
			}
			if err := r.wait(); !errors.Is(err, broken) {
				t.Fatalf("Run returned %v, want the error of the storage", err)
			}
			if got := eventsOf(readMessages(t, out.lines(""))); !slices.Equal(got, eventIDs(0, 6)) {
				t.Errorf("the output has got %v", got)
			}
			if got := eventsOf(queued(t, storage, "results")); !slices.Equal(got, eventIDs(6, 3)) {
				t.Errorf("the queue has %v, want what is not synced", got)
			}
		})
	})
	t.Run("without sync", func(t *testing.T) {
		checkGoroutines(t)
		storage, to := newProbe(newMemory(t, store.Budget{})), newReceiver(t)
		log := newRecordLog("main", "t", bigOrders(0, 3)...)
		cfg := loadConfig(t, "storage: {fsync: false}\n"+withOutputs(oneConfig(flagBig, lowPolicy), to.hook("results", "")))
		r := run(t, newEngine(t, cfg, storage, map[string]*recordLog{"main": log}))
		waitFor(t, "delivery", func() bool { return len(to.messages()) == 3 })
		r.stop()
		if _, syncs := storage.counts(); syncs != 0 {
			t.Errorf("%d syncs, want none", syncs)
		}
	})
}

// TestEngine_outboxStart looks at what the start does with the storage: the
// sync is there also when the config has turned it off for the work.
func TestEngine_outboxStart(t *testing.T) {
	broken := errors.New("disk is full")
	for _, fsync := range []bool{true, false} {
		cfg := loadConfig(t, fmt.Sprintf("storage: {fsync: %v}\n", fsync)+oneConfig("", `{}`))
		storage := newProbe(newMemory(t, store.Budget{}))
		if _, err := New(context.Background(), options(cfg, storage, nil, &logBuffer{})); err != nil {
			t.Fatal(err)
		}
		if applies, syncs := storage.counts(); applies != 0 || syncs != 1 {
			t.Errorf("fsync %v: the start made %d writes and %d syncs, want 0 and 1", fsync, applies, syncs)
		}
		storage.onSync = func() error { return broken }
		if _, err := New(context.Background(), options(cfg, storage, nil, &logBuffer{})); !errors.Is(err, broken) {
			t.Errorf("fsync %v: the start returned %v, want the error of the storage", fsync, err)
		}
	}
}

// TestEngine_outboxRestart commits a batch and ends the process before the relay
// has made a round. The next process delivers what is left.
func TestEngine_outboxRestart(t *testing.T) {
	directory := t.TempDir()
	path := filepath.Join(directory, "results.jsonl")
	open := func() *store.Badger {
		disk, err := store.OpenBadger(store.BadgerOptions{Path: filepath.Join(directory, "data"), MemtableMB: 8, BlockCacheMB: 8, Log: slog.New(slog.DiscardHandler)})
		if err != nil {
			t.Fatal(err)
		}
		return disk
	}
	cfg := loadConfig(t, withOutputs(oneConfig(flagBig, lowPolicy), "name: results, type: file, path: "+path))
	log := newRecordLog("main", "t", bigOrders(0, 5)...)
	disk := open()
	if err := feedAll(newEngine(t, cfg, disk, nil), disk, log, 100); err != nil {
		t.Fatal(err)
	}
	if err := disk.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("the file is there before a round of the relay: %v", err)
	}

	disk = open()
	defer func() {
		if err := disk.Close(); err != nil {
			t.Error(err)
		}
	}()
	e := newEngine(t, cfg, disk, map[string]*recordLog{"main": log})
	r := run(t, e)
	waitFor(t, "delivery", func() bool { return e.Counts().Outputs["results"].Depth == 0 })
	r.stop()
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	saved, got := decisions(t, disk), strings.Split(strings.TrimSuffix(string(content), "\n"), "\n")
	if len(got) != 5 || len(saved) != 5 {
		t.Fatalf("the file has %d lines, and the storage %d decisions, want 5", len(got), len(saved))
	}
	for i, line := range got {
		m := readMessage(t, line)
		if m.Kind != output.KindDecision || m.EventID != fmt.Sprintf("o%d", i) || saved[m.ID] != line {
			t.Errorf("line %d is\n%s\nand the decision\n%s", i, line, saved[m.ID])
		}
	}
	if got := queued(t, disk, "results"); len(got) != 0 {
		t.Errorf("%d messages are left in the queue", len(got))
	}
}

// TestEngine_outboxChunks has a batch over the budget of the storage: every
// message is in the transaction of its decision. The same records give the same
// IDs again, and two outputs have one ID for a message.
func TestEngine_outboxChunks(t *testing.T) {
	cfg := loadConfig(t, withOutputs(oneConfig(flagBig, lowPolicy), "name: a, type: stdout", "name: b, type: stdout"))
	log := newRecordLog("main", "t", bigOrders(0, 20)...)
	var first []message
	for range 2 {
		storage := newProbe(newMemory(t, store.Budget{Ops: 12}))
		storage.after = func(number int) error {
			saved := decisions(t, storage.Store)
			for _, name := range []string{"a", "b"} {
				waiting := queued(t, storage.Store, name)
				if len(waiting) != len(saved) {
					t.Errorf("after write %d there are %d decisions and %d messages for %s", number, len(saved), len(waiting), name)
				}
				for _, m := range waiting {
					if saved[m.ID] != m.text {
						t.Errorf("after write %d the message is\n%s\nand its decision\n%s", number, m.text, saved[m.ID])
					}
				}
			}
			return nil
		}
		if err := feedAll(newEngine(t, cfg, storage, nil), storage, log, 100); err != nil {
			t.Fatal(err)
		}
		if applies, _ := storage.counts(); applies < 3 {
			t.Fatalf("the batch took %d writes; the test checks too little", applies)
		}
		a, b := queued(t, storage, "a"), queued(t, storage, "b")
		if !slices.Equal(a, b) || !slices.Equal(eventsOf(a), eventIDs(0, 20)) {
			t.Fatalf("one queue has\n%v\nand the other\n%v", a, b)
		}
		if first == nil {
			first = a
		} else if !slices.Equal(first, a) {
			t.Errorf("the second time the messages are\n%v\nand the first time\n%v", a, first)
		}
	}
}

// TestEngine_outboxGrowth counts what the outputs cost a transaction: the
// entries of the queues that take the messages, and nothing else.
func TestEngine_outboxGrowth(t *testing.T) {
	log := newRecordLog("main", "t", append(bigOrders(0, 10), anOrder(10, 1))...)
	costs := func(emit string, outputs ...string) (operations int, bytes int64, entries map[string]string) {
		t.Helper()
		storage := newProbe(newMemory(t, store.Budget{}))
		storage.before = func(_ int, b *store.Batch) error {
			operations, bytes = operations+b.Len(), bytes+b.Size()
			return nil
		}
		text := strings.Replace(oneConfig(flagBig, lowPolicy), "entity_type: user", "entity_type: user\n    emit: "+emit, 1)
		if len(outputs) > 0 {
			text = withOutputs(text, outputs...)
		}
		if err := feedAll(newEngine(t, loadConfig(t, text), storage, nil), storage, log, 100); err != nil {
			t.Fatal(err)
		}
		return operations, bytes, scan(t, storage, store.KeyPrefix(store.PrefixOutbox))
	}
	const a, b, verdicts = "name: a, type: stdout", "name: b, type: stdout", "name: verdicts, type: stdout, kinds: [verdict]"
	for _, emit := range []string{"flagged", "all"} {
		operations, bytes, _ := costs(emit)
		for _, test := range []struct {
			outputs []string
			want    int
		}{
			{[]string{a}, 10}, {[]string{a, b}, 20}, {[]string{verdicts}, 0}, {[]string{a, verdicts}, 10},
		} {
			want := test.want
			if emit == "all" {
				want = want / 10 * 11
			}
			moreOperations, moreBytes, entries := costs(emit, test.outputs...)
			added := store.NewBatch()
			for key, value := range entries {
				added.Put([]byte(key), []byte(value))
			}
			if len(entries) != want || moreOperations-operations != want || moreBytes-bytes != added.Size() {
				t.Errorf("emit %s, outputs %s: %d messages, %d operations and %d bytes more, want %d messages, as many operations and %d bytes",
					emit, strings.Join(test.outputs, "; "), len(entries), moreOperations-operations, moreBytes-bytes, want, added.Size())
			}
		}
	}
}

// TestEngine_filters looks at which decisions get into which queue.
func TestEngine_filters(t *testing.T) {
	// The order of 1 gives the level none, and the one of 10 flag; in the mode
	// shadow both give none, and the raw level tells them apart.
	config := func(mode, emit string, outputs ...string) string {
		text := `sources:
  - {name: main, type: kafka, brokers: ["127.0.0.1:1"], topics: [t]}
routes:
  - {name: orders, topics: [t], event: {id: =body.id, time: =body.at, type: orders.created, entity: {type: user, id: =body.user}, attrs: {amount: =body.amount}}}
pipelines:
`
		for _, name := range []string{"a", "b"} {
			text += fmt.Sprintf("  - {name: %s, model: {train: {every: 0}}, entity_type: user, emit: %s, rules: [{name: big, when: e.amount > 5}], policy: {mode: %s}}\n", name, emit, mode)
		}
		if len(outputs) == 0 {
			return text
		}
		return withOutputs(text, outputs...)
	}
	const results = "name: results, type: stdout"
	for _, test := range []struct {
		name, text string
		// want are the pipeline, the level, the raw level and the event of the
		// messages of the queue results.
		want []string
	}{
		{"no outputs", config("active", "all"), nil},
		{"everything flagged", config("active", "flagged", results), []string{"a flag flag o2", "b flag flag o2"}},
		{"everything", config("active", "all", results), []string{"a none none o1", "b none none o1", "a flag flag o2", "b flag flag o2"}},
		{"shadow, flagged", config("shadow", "flagged", results), nil},
		{"shadow, all", config("shadow", "all", results), []string{"a none none o1", "b none none o1", "a none flag o2", "b none flag o2"}},
		{"one pipeline", config("active", "flagged", results+", pipelines: [b]"), []string{"b flag flag o2"}},
		{"the kind", config("active", "flagged", results+", kinds: [case, decision]"), []string{"a flag flag o2", "b flag flag o2"}},
		{"other kinds", config("active", "all", results+", kinds: [verdict, case]"), nil},
		{"the kind and the pipeline", config("active", "all", results+", kinds: [decision], pipelines: [a]"), []string{"a none none o1", "a flag flag o2"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			memory := newMemory(t, store.Budget{})
			log := newRecordLog("main", "t", anOrder(1, 1), anOrder(2, 10))
			if err := feedAll(newEngine(t, loadConfig(t, test.text), memory, nil), memory, log, 10); err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, m := range queued(t, memory, "results") {
				got = append(got, fmt.Sprintf("%s %s %s %s", m.Pipeline, m.Level, m.RawLevel, m.EventID))
			}
			if !slices.Equal(got, test.want) {
				t.Errorf("the queue has %v, want %v", got, test.want)
			}
			if all := scan(t, memory, store.KeyPrefix(store.PrefixOutbox)); len(all) != len(test.want) {
				t.Errorf("there are %d messages in all queues, want %d", len(all), len(test.want))
			}
			// What the storage keeps does not depend on the outputs.
			if saved := decisions(t, memory); len(saved) != 2 {
				t.Errorf("%d decisions are saved, want 2", len(saved))
			}
		})
	}
}

// TestEngine_deadOutput has two outputs, and one of them never takes anything.
// The records, the requests and the other output go on.
func TestEngine_deadOutput(t *testing.T) {
	checkGoroutines(t)
	dead, alive := newReceiver(t), newReceiver(t)
	dead.status = http.StatusInternalServerError
	memory, now := newMemory(t, store.Budget{}), &clock{now: serverTime}
	log := newRecordLog("main", "t")
	cfg := loadConfig(t, withOutputs(oneConfig(flagBig, lowPolicy), dead.hook("dead", ""), alive.hook("alive", ""), "name: idle, type: stdout, kinds: [verdict]"))
	o := options(cfg, memory, map[string]*recordLog{"main": log}, &logBuffer{})
	o.Now = now.Now
	e, err := New(context.Background(), o)
	if err != nil {
		t.Fatal(err)
	}
	r, server := run(t, e), serve(t, e)
	for i := range 10 {
		log.add(bigOrders(10*i, 10)...)
		waitPosition(t, memory, log)
		now.add(time.Second)
	}
	status, body, err := post(server, "t?sync=1", bigOrder(100))
	if err != nil || status != http.StatusOK || !strings.Contains(body, `"event_id":"o100"`) {
		t.Fatalf("answer %d %s, error %v", status, body, err)
	}
	waitFor(t, "delivery", func() bool { return e.Counts().Outputs["alive"].Depth == 0 })
	if got := eventsOf(alive.messages()); !slices.Equal(got, eventIDs(0, 101)) {
		t.Errorf("the output that is alive has got %v", got)
	}
	waitFor(t, "attempts", func() bool { return dead.requests() > 3 })
	want := map[string]output.Counts{"dead": {Depth: 101, OldestAge: 10 * time.Second}, "alive": {}, "idle": {}}
	if got := e.Counts().Outputs; !maps.Equal(got, want) {
		t.Errorf("the outputs are counted as %v, want %v", got, want)
	}
	now.add(time.Hour)
	if got := e.Counts().Outputs["dead"].OldestAge; got != time.Hour+10*time.Second {
		t.Errorf("an hour later the age is %v", got)
	}
	// It comes to life, and nothing is lost.
	dead.mu.Lock()
	dead.status = 0
	dead.mu.Unlock()
	waitFor(t, "delivery", func() bool { return e.Counts().Outputs["dead"].Depth == 0 })
	r.stop()
	if got := eventsOf(dead.messages()); !slices.Equal(got, eventIDs(0, 101)) {
		t.Errorf("the output that was dead has got %v", got)
	}
}

// TestEngine_reloadOutput changes an output while its place hangs. The loop goes
// on at once, the new relay waits for the old one, and the queue keeps its order.
func TestEngine_reloadOutput(t *testing.T) {
	for _, test := range []struct {
		name string
		// steps are the configs one after another: the place of the output results,
		// or no such output.
		steps []string
	}{
		{"changed", []string{"new"}},
		{"changed twice", []string{"other", "new"}},
		{"gone and back", []string{"", "old"}},
		{"gone and back to another", []string{"", "new"}},
		{"back and gone", []string{"", "old", ""}},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { reloadOutput(t, test.steps) })
		})
	}
}

func reloadOutput(t *testing.T, steps []string) {
	directory, old := t.TempDir(), newHeldOut()
	places := map[string]string{"old": "type: stdout"}
	for _, name := range []string{"new", "other"} {
		places[name] = "type: file, path: " + filepath.Join(directory, name)
	}
	// written returns what a place has got. A file is made by the first message.
	written := func(name string) []message {
		if name == "old" {
			return readMessages(t, old.lines(""))
		}
		content, err := os.ReadFile(filepath.Join(directory, name))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
		return readMessages(t, slices.Collect(strings.Lines(string(content))))
	}
	text := oneConfig(flagBig, lowPolicy)
	configOf := func(step string) *config.Config {
		if step == "" {
			return loadConfig(t, text)
		}
		return loadConfig(t, withOutputs(text, "name: results, batch: 1, timeout: 60s, retry: {min: 1ms, max: 1ms}, "+places[step]))
	}
	memory, lines := newMemory(t, store.Budget{}), &logBuffer{}
	log := newRecordLog("main", "t", bigOrders(0, 5)...)
	o := options(configOf("old"), memory, map[string]*recordLog{"main": log}, lines)
	o.Stdout = old
	e, err := New(context.Background(), o)
	if err != nil {
		t.Fatal(err)
	}
	r := run(t, e)
	receive(t, "write", old.entered)
	lost := 0
	for _, step := range steps {
		if err := e.Reload(context.Background(), configOf(step)); err != nil {
			t.Fatal(err)
		}
		if _, counted := e.Counts().Outputs["results"]; counted != (step != "") {
			t.Errorf("after the step to %q the output is counted: %v", step, counted)
		}
		if step == "" {
			lost++
		}
	}
	// The loop works, and nobody else touches the queue yet, with all the time
	// there is.
	log.add(bigOrders(5, 3)...)
	waitPosition(t, memory, log)
	synctest.Wait()
	if writes := old.writes.Load(); writes != 1 {
		t.Errorf("there are %d writes to the place that hangs, want 1", writes)
	}
	for _, name := range []string{"new", "other"} {
		if got := written(name); len(got) != 0 {
			t.Errorf("the place %s has got %d messages while the old one hangs", name, len(got))
		}
	}
	old.release()
	// Without the output the messages stay from the one on that was on its way,
	// and new ones do not come.
	count, left := 8, 0
	if steps[len(steps)-1] == "" {
		count, left = 1, 4
	}
	waitFor(t, "delivery", func() bool { return len(queued(t, memory, "results")) == left })
	r.stop()
	if got := len(queued(t, memory, "results")); got != left {
		t.Errorf("%d messages are left, want %d", got, left)
	}
	if got := eventsOf(slices.Concat(written("old"), written("other"), written("new"))); !slices.Equal(got, eventIDs(0, count)) {
		t.Errorf("the places have got %v, want %v", got, eventIDs(0, count))
	}
	if got := lines.lines("messages wait for an output that is not in the config"); len(got) != lost {
		t.Errorf("the log has %v, want %d lines", got, lost)
	}
}

// TestEngine_reloadFilters changes only what an output takes: its relay stays,
// and the new messages go by the new filter.
func TestEngine_reloadFilters(t *testing.T) {
	checkGoroutines(t)
	to := newReceiver(t)
	text, memory := oneConfig(flagBig, lowPolicy), newMemory(t, store.Budget{})
	log := newRecordLog("main", "t", bigOrder(0))
	e := newEngine(t, loadConfig(t, withOutputs(text, to.hook("results", ""))), memory, map[string]*recordLog{"main": log})
	r := run(t, e)
	waitPosition(t, memory, log)
	// A task that has been answered is over, so the loop does not touch the
	// slots.
	reload := func(described string) *slot {
		t.Helper()
		if err := e.Reload(context.Background(), loadConfig(t, withOutputs(text, described))); err != nil {
			t.Fatal(err)
		}
		return e.relays["results"]
	}
	relay := reload(to.hook("results", ", kinds: [verdict]"))
	log.add(bigOrder(1))
	waitPosition(t, memory, log)
	if again := reload(to.hook("results", ", kinds: [decision], pipelines: [user-orders]")); again != relay {
		t.Error("another filter gives another relay")
	}
	log.add(bigOrder(2))
	waitFor(t, "delivery", func() bool { return len(to.messages()) == 2 })
	if changed := reload(to.hook("results", ", batch: 7")); changed == relay {
		t.Error("another batch keeps the relay")
	}
	r.stop()
	if got, want := eventsOf(to.messages()), []string{"o0", "o2"}; !slices.Equal(got, want) {
		t.Errorf("the receiver has got %v, want %v", got, want)
	}
}

// TestEngine_reloadBadOutput has a config whose output cannot be prepared:
// nothing changes.
func TestEngine_reloadBadOutput(t *testing.T) {
	checkGoroutines(t)
	to := newReceiver(t)
	text, memory := oneConfig(flagBig, lowPolicy), newMemory(t, store.Budget{})
	log := newRecordLog("main", "t")
	e := newEngine(t, loadConfig(t, withOutputs(text, to.hook("results", ""))), memory, map[string]*recordLog{"main": log})
	r := run(t, e)
	bad := loadConfig(t, withOutputs(text, `name: topic, type: kafka, brokers: ["127.0.0.1:1"], topic: t, tls: {enabled: true, ca_file: none.pem}`))
	if err := e.Reload(context.Background(), bad); err == nil || !strings.Contains(err.Error(), "output topic: tls.ca_file: ") {
		t.Fatalf("the reload returned %v", err)
	}
	if _, err := New(context.Background(), options(bad, memory, nil, &logBuffer{})); err == nil || !strings.Contains(err.Error(), "output topic: tls.ca_file: ") {
		t.Errorf("the start returned %v", err)
	}
	log.add(bigOrder(0))
	waitFor(t, "delivery", func() bool { return len(to.messages()) == 1 })
	r.stop()
}

// TestEngine_relayStorageFails breaks the storage under a relay: whatever the
// relay does then, the process ends with the error.
func TestEngine_relayStorageFails(t *testing.T) {
	broken := errors.New("disk is full")
	for _, test := range []struct {
		name string
		// then happens while a message is on its way.
		then func(t *testing.T, r *running, text string)
	}{
		{"at work", func(*testing.T, *running, string) {}},
		{"without its output", func(t *testing.T, r *running, text string) {
			if err := r.engine.Reload(context.Background(), loadConfig(t, text)); err != nil {
				t.Fatal(err)
			}
		}},
		{"at the stop", func(_ *testing.T, r *running, _ string) {
			r.cancel()
			<-r.engine.stopped
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			checkGoroutines(t)
			to := newReceiver(t)
			release := to.hang()
			defer release()
			storage := newProbe(newMemory(t, store.Budget{}))
			log := newRecordLog("main", "t", bigOrder(0))
			text := oneConfig(flagBig, lowPolicy)
			r := run(t, newEngine(t, loadConfig(t, withOutputs(text, to.hook("results", ""))), storage, map[string]*recordLog{"main": log}))
			receive(t, "request", to.entered)
			test.then(t, r, text)
			storage.mu.Lock()
			storage.before = func(int, *store.Batch) error { return broken }
			storage.mu.Unlock()
			release()
			err := r.wait()
			if !errors.Is(err, broken) || !strings.Contains(err.Error(), "output results: ") || !strings.Contains(err.Error(), "x/results/00000000000000000001") {
				t.Errorf("Run returned %v, want the error of the storage with the output and the key", err)
			}
		})
	}
}

// TestEngine_stopWaitsForRelays ends the engine while a message is on its way:
// Run returns only after the relay, and nobody touches the storage after it.
func TestEngine_stopWaitsForRelays(t *testing.T) {
	broken := errors.New("disk is full")
	for _, test := range []struct {
		name string
		end  func(r *running, storage *probe, log *recordLog)
		want error
	}{
		{"signal", func(r *running, _ *probe, _ *recordLog) { r.cancel() }, nil},
		{"batch that is not written", func(_ *running, storage *probe, log *recordLog) {
			storage.mu.Lock()
			storage.before = func(_ int, b *store.Batch) error {
				// The relay deletes one message at a time, and a batch has a
				// position and a decision at the least.
				if b.Len() > 1 {
					return broken
				}
				return nil
			}
			storage.mu.Unlock()
			log.add(bigOrder(1))
		}, broken},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				out := newHeldOut()
				var over atomic.Bool
				storage := newProbe(newMemory(t, store.Budget{}))
				storage.after = func(int) error {
					if over.Load() {
						t.Error("the storage is written to after the end")
					}
					return nil
				}
				log := newRecordLog("main", "t", bigOrder(0))
				o := options(loadConfig(t, withOutputs(oneConfig(flagBig, lowPolicy), "name: results, type: stdout, timeout: 60s")), storage, map[string]*recordLog{"main": log}, &logBuffer{})
				o.Stdout = out
				e, err := New(context.Background(), o)
				if err != nil {
					t.Fatal(err)
				}
				r := run(t, e)
				receive(t, "write", out.entered)
				test.end(r, storage, log)
				receive(t, "end of the loop", r.engine.stopped)
				synctest.Wait()
				select {
				case <-r.done:
					t.Error("Run has returned before the relay")
				default:
				}
				out.release()
				if err := r.wait(); !errors.Is(err, test.want) {
					t.Errorf("Run returned %v, want %v", err, test.want)
				}
				over.Store(true)
				synctest.Wait()
				// The message that was on its way has come, and it does not go again.
				if got := eventsOf(readMessages(t, out.lines(""))); !slices.Equal(got, []string{"o0"}) {
					t.Errorf("the output has got %v", got)
				}
				if got := queued(t, storage.Store, "results"); len(got) != 0 {
					t.Errorf("%d messages are left", len(got))
				}
			})
		})
	}
}

// TestEngine_outputsLeak has a dead output under a stream of messages and a
// series of reloads: neither goroutines nor connections are left behind, and
// what has got into the queue leaves it in order.
func TestEngine_outputsLeak(t *testing.T) {
	checkGoroutines(t)
	dead, to := newReceiver(t), newReceiver(t)
	dead.status = http.StatusServiceUnavailable
	memory, log := newMemory(t, store.Budget{}), newRecordLog("main", "t")
	text := oneConfig(flagBig, lowPolicy)
	silent := "name: topic, type: kafka, brokers: [%q], topic: t, timeout: 50ms, retry: {min: 1ms, max: 1ms}"
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	silent = fmt.Sprintf(silent, listener.Addr())
	configs := []string{
		withOutputs(text, dead.hook("results", ""), silent),
		withOutputs(text, dead.hook("results", ", batch: 5"), silent+", batch: 5"),
		withOutputs(text, silent),
		withOutputs(text, dead.hook("results", ", batch: 6")),
	}
	e := newEngine(t, loadConfig(t, configs[0]), memory, map[string]*recordLog{"main": log})
	r := run(t, e)
	// An output is missing from one config of four, and its queue is to get a
	// thousand messages all the same.
	const rounds, size, least = 20, 100, 1000
	for i := range rounds {
		log.add(bigOrders(i*size, size)...)
		if err := e.Reload(context.Background(), loadConfig(t, configs[(i+1)%len(configs)])); err != nil {
			t.Fatal(err)
		}
	}
	waitPosition(t, memory, log)
	if err := e.Reload(context.Background(), loadConfig(t, withOutputs(text, to.hook("results", "")))); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "delivery", func() bool { return e.Counts().Outputs["results"].Depth == 0 })
	// The source, the intake, the watchdog, Run, and the relay with its wait.
	waitFor(t, "end of the old relays", func() bool { return len(goroutines()) <= 6 })
	if got := len(e.relays); got > 2 {
		t.Errorf("%d relays are kept, want the one at work and at most one that has just ended", got)
	}
	r.stop()
	for _, server := range []*receiver{dead, to} {
		waitFor(t, "end of the connections", func() bool { return server.opened.Load() == server.closed.Load() })
	}
	if got := dead.requests(); got < rounds/2 {
		t.Errorf("the dead receiver has got %d requests; the test checks too little", got)
	}
	// The rounds in which an output was gone have written nothing for it.
	if got := len(queued(t, memory, "topic")); got < least {
		t.Errorf("the queue of the topic has got %d messages, want at least %d", got, least)
	}
	got := eventsOf(to.messages())
	if len(got) < least || !slices.IsSortedFunc(got, func(a, b string) int {
		var first, second int
		_, _ = fmt.Sscanf(a, "o%d", &first)
		_, _ = fmt.Sscanf(b, "o%d", &second)
		return first - second
	}) {
		t.Errorf("the receiver has got %d messages, want at least %d in their order: %v", len(got), least, got)
	}
	if left := queued(t, memory, "results"); len(left) != 0 {
		t.Errorf("%d messages are left", len(left))
	}
}
