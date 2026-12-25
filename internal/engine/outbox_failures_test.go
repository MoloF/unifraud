package engine

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/MoloF/unifraud/internal/output"
	"github.com/MoloF/unifraud/internal/store"
)

// TestEngine_outboxHalfBatch has a storage that takes some chunks of a batch and
// refuses the next one. The refused messages are not counted, and the written
// ones are not sent: the batch is not over. The next process sends every message
// once, those of the chunks that are written too.
func TestEngine_outboxHalfBatch(t *testing.T) {
	const count = 20
	broken := errors.New("disk is full")
	for refused := 1; refused <= 3; refused++ {
		t.Run(fmt.Sprintf("write %d", refused), func(t *testing.T) {
			checkGoroutines(t)
			storage, to := newProbe(newMemory(t, store.Budget{Ops: 12})), newReceiver(t)
			storage.before = func(number int, _ *store.Batch) error {
				if number == refused {
					return broken
				}
				return nil
			}
			log := newRecordLog("main", "t", bigOrders(0, count)...)
			cfg := loadConfig(t, withOutputs(oneConfig(flagBig, lowPolicy), to.hook("results", "")))
			e := newEngine(t, cfg, storage, map[string]*recordLog{"main": log})
			if err := run(t, e).wait(); !errors.Is(err, broken) {
				t.Fatalf("Run returned %v, want the error of the storage", err)
			}
			written := queued(t, storage.Store, "results")
			if (len(written) == 0) != (refused == 1) || len(written) == count {
				t.Fatalf("%d messages are written before write %d; the test checks the wrong place", len(written), refused)
			}
			if got := e.Counts().Outputs["results"].Depth; got != len(written) {
				t.Errorf("%d messages are counted, and the queue has %d", got, len(written))
			}
			if got := to.requests(); got != 0 {
				t.Errorf("%d messages of a batch that is not over are sent", got)
			}

			storage.mu.Lock()
			storage.before = nil
			storage.mu.Unlock()
			e = newEngine(t, cfg, storage, map[string]*recordLog{"main": log})
			r := run(t, e)
			waitPosition(t, storage, log)
			waitFor(t, "delivery", func() bool { return e.Counts().Outputs["results"].Depth == 0 })
			r.stop()
			if got := eventsOf(to.messages()); !slices.Equal(got, eventIDs(0, count)) {
				t.Errorf("the receiver has got %v, want every event once", got)
			}
		})
	}
}

// TestEngine_silentOutputs has outputs of three types that never answer: the
// loop, the requests and the output that is alive go on, and the stop waits for
// no more than the attempts that are under way.
func TestEngine_silentOutputs(t *testing.T) {
	checkGoroutines(t)
	alive, silent := newReceiver(t), newReceiver(t)
	release := silent.hang()
	defer release()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	pipe := filepath.Join(t.TempDir(), "pipe")
	if err := syscall.Mkfifo(pipe, 0o600); err != nil {
		t.Fatal(err)
	}
	const slow = ", timeout: 300ms, retry: {min: 1ms, max: 1ms}"
	cfg := loadConfig(t, withOutputs(oneConfig(flagBig, lowPolicy),
		fmt.Sprintf("name: hook, type: webhook, url: %q", silent.URL)+slow,
		fmt.Sprintf("name: topic, type: kafka, topic: t, brokers: [%q]", listener.Addr())+slow,
		fmt.Sprintf("name: pipe, type: file, path: %q", pipe)+slow,
		alive.hook("alive", "")))
	memory := newMemory(t, store.Budget{})
	log, lines := newRecordLog("main", "t"), &logBuffer{}
	e, err := New(context.Background(), options(cfg, memory, map[string]*recordLog{"main": log}, lines))
	if err != nil {
		t.Fatal(err)
	}
	r, server := run(t, e), serve(t, e)
	for i := range 10 {
		log.add(bigOrders(10*i, 10)...)
		waitPosition(t, memory, log)
	}
	if status, body, err := post(server, "t?sync=1", bigOrder(100)); err != nil || status != 200 || !strings.Contains(body, `"event_id":"o100"`) {
		t.Fatalf("answer %d %s, error %v", status, body, err)
	}
	waitFor(t, "delivery", func() bool { return len(alive.messages()) == 101 })
	if got := eventsOf(alive.messages()); !slices.Equal(got, eventIDs(0, 101)) {
		t.Errorf("the output that is alive has got %v", got)
	}
	dead := []string{"hook", "topic", "pipe"}
	for _, name := range dead {
		waitFor(t, "failure of "+name, func() bool {
			return slices.ContainsFunc(lines.lines("messages are not delivered"), func(line string) bool {
				return strings.Contains(line, `"output":"`+name+`"`)
			})
		})
	}
	began := time.Now()
	r.stop()
	// The time to spare is for a machine that is busy.
	if took := time.Since(began); took > 10*time.Second {
		t.Errorf("the stop took %v", took)
	}
	for _, name := range dead {
		if got := eventsOf(queued(t, memory, name)); !slices.Equal(got, eventIDs(0, 101)) {
			t.Errorf("the queue %s has %v, want everything", name, got)
		}
	}
	// The write into the pipe ends when somebody reads it.
	content, err := os.ReadFile(pipe)
	if err != nil {
		t.Fatal(err)
	}
	var got []message
	for _, line := range strings.Split(strings.TrimSuffix(string(content), "\n"), "\n") {
		got = append(got, readMessage(t, line))
	}
	if first := eventsOf(got); !slices.Equal(first, eventIDs(0, len(got))) {
		t.Errorf("the late write has %v", first)
	}
}

// TestEngine_reloadTopic gives an output another topic while its pack is on the
// way to the old one. The new relay sends nothing before the old one has ended,
// and goes on with the message behind the pack.
func TestEngine_reloadTopic(t *testing.T) {
	checkGoroutines(t)
	fake, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "old", "new"))
	if err != nil {
		t.Fatal(err)
	}
	defer fake.Close()
	var mu sync.Mutex
	asked := make(map[string]int)
	entered, answer := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(answer) })
	defer release()
	fake.ControlKey(int16(kmsg.Produce), func(request kmsg.Request) (kmsg.Response, error, bool) {
		fake.KeepControl()
		topic := nameOf(fake, request.(*kmsg.ProduceRequest))
		mu.Lock()
		asked[topic]++
		first := topic == "old" && asked[topic] == 1
		mu.Unlock()
		if first {
			close(entered)
			// The broker works on for everybody else.
			fake.SleepControl(func() { <-answer })
		}
		return nil, nil, false
	})
	requests := func(topic string) int {
		mu.Lock()
		defer mu.Unlock()
		return asked[topic]
	}
	text, memory := oneConfig(flagBig, lowPolicy), newMemory(t, store.Budget{})
	configOf := func(topic string) string {
		return withOutputs(text, fmt.Sprintf("name: results, type: kafka, brokers: [%q], topic: %s, batch: 2, timeout: 60s, retry: {min: 1ms, max: 1ms}", fake.ListenAddrs()[0], topic))
	}
	log := newRecordLog("main", "t", bigOrders(0, 5)...)
	e := newEngine(t, loadConfig(t, configOf("old")), memory, map[string]*recordLog{"main": log})
	r := run(t, e)
	receive(t, "request for the old topic", entered)
	if err := e.Reload(context.Background(), loadConfig(t, configOf("new"))); err != nil {
		t.Fatal(err)
	}
	log.add(bigOrders(5, 3)...)
	waitPosition(t, memory, log)
	if got := requests("new"); got != 0 {
		t.Errorf("the new relay has made %d requests while the old one works", got)
	}
	release()
	waitFor(t, "delivery", func() bool { return e.Counts().Outputs["results"].Depth == 0 })
	r.stop()
	if got := requests("old"); got != 1 {
		t.Errorf("the old topic has got %d requests, want 1", got)
	}
	for topic, want := range map[string][]string{"old": eventIDs(0, 2), "new": eventIDs(2, 6)} {
		if got := eventsOf(topicMessages(t, fake, topic, len(want))); !slices.Equal(got, want) {
			t.Errorf("the topic %s has %v, want %v", topic, got, want)
		}
	}
}

// nameOf returns the topic of a request; the newer ones name it by its ID.
func nameOf(fake *kfake.Cluster, request *kmsg.ProduceRequest) string {
	if name := request.Topics[0].Topic; name != "" {
		return name
	}
	for _, name := range []string{"old", "new"} {
		if info := fake.TopicInfo(name); info != nil && info.TopicID == request.Topics[0].TopicID {
			return name
		}
	}
	return "unknown"
}

// topicMessages reads count messages from the start of a topic of one partition
// and whatever comes with them.
func topicMessages(t testing.TB, fake *kfake.Cluster, topic string, count int) []message {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(fake.ListenAddrs()...), kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	defer cancel()
	var messages []message
	for len(messages) < count {
		fetched := client.PollFetches(ctx)
		if err := fetched.Err(); err != nil {
			t.Fatal(err)
		}
		for _, record := range fetched.Records() {
			m := readMessage(t, string(record.Value))
			if m.Kind != output.KindDecision {
				t.Errorf("a record is no decision: %s", record.Value)
			}
			messages = append(messages, m)
		}
	}
	return messages
}
