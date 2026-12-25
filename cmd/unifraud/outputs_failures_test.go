package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/MoloF/unifraud/internal/store"
)

// failingWriter is a standard output that takes nothing while it is broken.
type failingWriter struct {
	logBuffer
	broken atomic.Bool
}

func (w *failingWriter) Write(text []byte) (int, error) {
	if w.broken.Load() {
		return 0, syscall.EPIPE
	}
	return w.logBuffer.Write(text)
}

// TestRun_outputsRecover has an output of every type, and all of them fail: the
// process lives, takes records and keeps the messages. When the causes are gone,
// every output gets everything in order, with the same bytes.
func TestRun_outputsRecover(t *testing.T) {
	checkGoroutines(t)
	var down atomic.Bool
	down.Store(true)
	hooked := &logBuffer{}
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if down.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read a request: %v", err)
		}
		_, _ = hooked.Write(append(body, '\n'))
	}))
	defer receiver.Close()
	fake, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "results"))
	if err != nil {
		t.Fatal(err)
	}
	defer fake.Close()
	fake.ControlKey(int16(kmsg.Produce), func(request kmsg.Request) (kmsg.Response, error, bool) {
		fake.KeepControl()
		if !down.Load() {
			return nil, nil, false
		}
		return notAllowed(request.(*kmsg.ProduceRequest)), nil, true
	})
	stdout := &failingWriter{}
	stdout.broken.Store(true)
	directory, later := t.TempDir(), filepath.Join(t.TempDir(), "later")
	file := filepath.Join(later, "a.jsonl")
	const retry = ", retry: {min: 1ms, max: 20ms}"
	names := []string{"file", "hook", "out", "topic"}
	p := startProcess(t, writeConfig(t, orders(disk(directory))+outputs(
		"name: file, type: file, path: "+file+retry,
		"name: hook, type: webhook, url: '"+receiver.URL+"', timeout: 30s"+retry,
		"name: out, type: stdout"+retry,
		fmt.Sprintf("name: topic, type: kafka, topic: results, timeout: 30s, brokers: [%q]", fake.ListenAddrs()[0])+retry,
	)), settings{stdout: stdout})
	var want []string
	for i := range 5 {
		id := fmt.Sprintf("o%d", i)
		p.decide(order(id, 100))
		want = append(want, id)
	}
	for _, name := range names {
		waitFor(t, "failure of "+name, func() bool {
			return slices.ContainsFunc(p.log.lines("messages are not delivered"), func(line string) bool {
				return strings.Contains(line, `"output":"`+name+`"`) && strings.Contains(line, `"level":"WARN"`)
			})
		})
	}
	// The process works on with all of its outputs down.
	p.decide(order("o5", 100))
	want = append(want, "o5")
	if got := waiting(t, p.store); len(got) != len(names)*len(want) {
		t.Errorf("the queues have %d messages, want %d: %v", len(got), len(names)*len(want), got)
	}

	down.Store(false)
	stdout.broken.Store(false)
	if err := os.Mkdir(later, 0o700); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "delivery", func() bool { return len(waiting(t, p.store)) == 0 })
	p.stop()
	content, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	for name, text := range map[string]string{
		"file": string(content), "hook": hooked.String(), "out": stdout.String(), "topic": valuesOf(t, fake, "results", len(want)),
	} {
		if got := eventsIn(t, text); !slices.Equal(got, want) {
			t.Errorf("the output %s has the events %v, want %v", name, got, want)
		}
		if text != string(content) {
			t.Errorf("the output %s has other bytes than the file:\n%s\nand\n%s", name, text, content)
		}
	}
}

// notAllowed is the answer of a broker that does not let the client write.
func notAllowed(request *kmsg.ProduceRequest) kmsg.Response {
	response := request.ResponseKind().(*kmsg.ProduceResponse)
	for _, topic := range request.Topics {
		answered := kmsg.NewProduceResponseTopic()
		answered.Topic, answered.TopicID = topic.Topic, topic.TopicID
		for _, partition := range topic.Partitions {
			refused := kmsg.NewProduceResponseTopicPartition()
			refused.Partition, refused.ErrorCode = partition.Partition, kerr.TopicAuthorizationFailed.Code
			answered.Partitions = append(answered.Partitions, refused)
		}
		response.Topics = append(response.Topics, answered)
	}
	return response
}

// valuesOf returns the values of the first records of a topic of one partition,
// a line each.
func valuesOf(t *testing.T, fake *kfake.Cluster, topic string, count int) string {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(fake.ListenAddrs()...), kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	defer cancel()
	var text strings.Builder
	for read := 0; read < count; {
		fetched := client.PollFetches(ctx)
		if err := fetched.Err(); err != nil {
			t.Fatal(err)
		}
		for _, record := range fetched.Records() {
			text.Write(record.Value)
			text.WriteByte('\n')
			read++
		}
	}
	return text.String()
}

// TestRun_brokenQueue starts over a queue whose message is spoiled, at the head
// or behind it: the process ends with the code 1 and names the key, cites
// nothing, and the queue stays as it is.
func TestRun_brokenQueue(t *testing.T) {
	for name, spoiled := range map[string]int{"head": 0, "behind the head": 1} {
		t.Run(name, func(t *testing.T) {
			checkGoroutines(t)
			directory := t.TempDir()
			head := orders(disk(directory) + "server: {listen: '127.0.0.1:0'}\n")
			p := startProcess(t, writeConfig(t, head+outputs("name: results, type: file, path: "+filepath.Join(directory, "none", "a.jsonl"))), settings{})
			for i := range 3 {
				p.decide(order(fmt.Sprintf("o%d", i), 100))
			}
			p.stop()
			s := openDirectory(t, directory)
			keys := waiting(t, s)
			if len(keys) != 3 {
				t.Fatalf("the queue has %v, want 3 messages", keys)
			}
			batch := store.NewBatch()
			batch.Put([]byte(keys[spoiled]), []byte(`{"v":2,"id":"secret-7f3a"}`+"\n{}"))
			if err := errors.Join(s.Apply(context.Background(), batch), s.Close()); err != nil {
				t.Fatal(err)
			}

			var code int
			var stdout, stderr string
			ended, path := make(chan struct{}), writeConfig(t, head+outputs("name: results, type: stdout"))
			go func() {
				defer close(ended)
				code, stdout, stderr = execute([]string{"run", "-c", path}, noEnv)
			}()
			select {
			case <-ended:
			case <-time.After(waitLimit):
				t.Fatal("the process works on over a message it cannot read")
			}
			if code != exitFailure || !strings.Contains(stderr, keys[spoiled]) || strings.Contains(stderr, "7f3a") || stdout != "" {
				t.Errorf("exit code %d, stdout %q, want 1, nothing and the key %s without its value: %s", code, stdout, keys[spoiled], stderr)
			}
			s = openDirectory(t, directory)
			if got := waiting(t, s); !slices.Equal(got, keys) {
				t.Errorf("the queue has %v, want %v", got, keys)
			}
			if err := s.Close(); err != nil {
				t.Error(err)
			}
		})
	}
}
