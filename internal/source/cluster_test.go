package source

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/store"
)

// cluster is the Kafka of a test: the one inside the process or a real one.
// The cases of the Kafka source work with both.
type cluster struct {
	t       testing.TB
	brokers []string
	// fake is the broker inside the process, nil for a real one.
	fake *kfake.Cluster
	// prefix starts the names of the topics and groups of the test, so that
	// tests on one real broker do not meet.
	prefix string
	// options are what a client needs to reach the brokers beside their
	// addresses.
	options []kgo.Opt
	client  *kgo.Client
	admin   *kadm.Client
}

// partitionsOfTopic is how many partitions a topic of a test has.
const partitionsOfTopic = 3

func newCluster(t testing.TB, brokers []string, options ...kgo.Opt) *cluster {
	t.Helper()
	random := make([]byte, 6)
	if _, err := rand.Read(random); err != nil {
		t.Fatalf("make a prefix: %v", err)
	}
	client, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(brokers...)}, options...)...)
	if err != nil {
		t.Fatalf("open the client of the test: %v", err)
	}
	c := &cluster{t: t, brokers: brokers, prefix: "unifraud-test-" + hex.EncodeToString(random) + "-", options: options, client: client, admin: kadm.NewClient(client)}
	t.Cleanup(client.Close)
	return c
}

// startFake starts a broker inside the process.
func startFake(t testing.TB, options ...kfake.Opt) *kfake.Cluster {
	t.Helper()
	fake, err := kfake.NewCluster(append([]kfake.Opt{kfake.NumBrokers(1)}, options...)...)
	if err != nil {
		t.Fatalf("start the fake broker: %v", err)
	}
	t.Cleanup(fake.Close)
	return fake
}

// newFakeCluster starts a broker inside the process and opens the client of the
// test to it.
func newFakeCluster(t testing.TB, options ...kfake.Opt) *cluster {
	t.Helper()
	fake := startFake(t, options...)
	c := newCluster(t, fake.ListenAddrs())
	c.fake = fake
	return c
}

func (c *cluster) context() context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	c.t.Cleanup(cancel)
	return ctx
}

// create makes a topic of the test and returns its name. The topic is deleted
// after the test.
func (c *cluster) create(name string) string {
	c.t.Helper()
	topic := c.prefix + name
	c.createTopic(topic)
	c.t.Cleanup(func() {
		// The test may have deleted it itself.
		_, _ = c.admin.DeleteTopics(context.Background(), topic)
	})
	return topic
}

func (c *cluster) createTopic(topic string) {
	c.t.Helper()
	// The name of a topic that was just deleted is free a little later.
	waitFor(c.t, "created topic", func() bool {
		_, err := c.admin.CreateTopic(c.context(), partitionsOfTopic, 1, nil, topic)
		return err == nil
	})
}

func (c *cluster) deleteTopic(topic string) {
	c.t.Helper()
	if _, err := c.admin.DeleteTopic(c.context(), topic); err != nil {
		c.t.Fatalf("delete topic: %v", err)
	}
}

// group returns the name of a consumer group of the test, which is deleted
// after it.
func (c *cluster) group() string {
	name := c.prefix + "group"
	c.t.Cleanup(func() { _, _ = c.admin.DeleteGroups(context.Background(), name) })
	return name
}

// produce writes count records to every partition of a topic, with bodies that
// tell their numbers from first on, and returns their coordinates.
func (c *cluster) produce(topic string, first, count int) []string {
	c.t.Helper()
	var records []*kgo.Record
	for number := range int32(partitionsOfTopic) {
		for i := first; i < first+count; i++ {
			records = append(records, &kgo.Record{Topic: topic, Partition: number, Value: fmt.Appendf(nil, `{"id": "p%d-%d"}`, number, i)})
		}
	}
	return c.send(records...)
}

// send writes records and returns their coordinates.
func (c *cluster) send(records ...*kgo.Record) []string {
	c.t.Helper()
	// A new client knows the topic as it is now: one that was deleted and
	// created again has another ID. A topic that was just created may not
	// be seen at first, and the client would wait five seconds to look for
	// it again.
	client, err := kgo.NewClient(append([]kgo.Opt{
		kgo.SeedBrokers(c.brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.MetadataMinAge(50 * time.Millisecond), kgo.UnknownTopicRetries(-1),
	}, c.options...)...)
	if err != nil {
		c.t.Fatalf("open a producer: %v", err)
	}
	defer client.Close()
	var names []string
	results := client.ProduceSync(c.context(), records...)
	if err := results.FirstErr(); err != nil {
		c.t.Fatalf("produce: %v", err)
	}
	for _, result := range results {
		names = append(names, coordinates(result.Record.Topic, result.Record.Partition, result.Record.Offset))
	}
	return names
}

// committed returns the offset of a group in Kafka, or -1.
func (c *cluster) committed(group, topic string, number int32) int64 {
	c.t.Helper()
	offsets, err := c.admin.FetchOffsets(c.context(), group)
	if err != nil {
		c.t.Fatalf("fetch offsets: %v", err)
	}
	offset, ok := offsets.Lookup(topic, number)
	if !ok {
		return -1
	}
	return offset.At
}

// setup is a Kafka source with its storage and handler. The storage and the
// handler live through the restarts of the source.
type setup struct {
	t       testing.TB
	cluster *cluster
	config  *config.Config
	store   store.Store
	handler *handler
	log     *logBuffer
	clock   *clock
	// options are added to the clients of the source.
	options []kgo.Opt
}

// routesOfTests take every record of every topic.
const routesOfTests = `
routes:
  - name: every
    topics: ["*"]
    event:
      type: seen
      entity: {type: user, id: =body.id}
`

// newSetup reads a config of one Kafka source. source are the lines of the
// source after its name, type, brokers and group; rest are the other sections.
func newSetup(t testing.TB, c *cluster, source, rest string) *setup {
	t.Helper()
	moment := &clock{now: time.Date(2026, 3, 3, 9, 15, 0, 250_000_000, time.UTC)}
	memory := store.NewMemory(store.Budget{}, moment.Now)
	return newSetupOn(t, c, memory, moment, source, rest)
}

func newSetupOn(t testing.TB, c *cluster, s store.Store, moment *clock, source, rest string) *setup {
	t.Helper()
	loaded := loadConfig(t, fmt.Sprintf(`
sources:
  - name: main
    type: kafka
    brokers: [%s]
    group: %s
%s
%s`, strings.Join(c.brokers, ", "), c.group(), source, rest))
	return &setup{t: t, cluster: c, config: loaded, store: s, handler: newHandler(t, s, loaded, moment.Now), log: &logBuffer{}, clock: moment}
}

// open makes a new source of the config, as a new process does.
func (s *setup) open() *Kafka {
	s.t.Helper()
	source := &s.config.Sources[0]
	k, err := NewKafka(source, config.Subscription(source, s.config.Routes), Options{
		Store: s.store, MaxBatch: s.config.Engine.MaxBatch, Log: newLog(s.log), Now: s.clock.Now,
	})
	if err != nil {
		s.t.Fatalf("new source: %v", err)
	}
	k.options = append(k.options, s.options...)
	if k.copies != nil {
		k.copies.options = append(k.copies.options, s.options...)
	}
	return k
}

func (s *setup) run() *running {
	s.t.Helper()
	return run(s.t, s.open(), s.handler)
}

// waitPlaces waits until every partition of a topic has a position in the
// storage: the source has got its places.
func (s *setup) waitPlaces(topic string) {
	s.t.Helper()
	waitFor(s.t, "positions of all partitions", func() bool {
		for number := range int32(partitionsOfTopic) {
			if savedPosition(s.t, s.store, "main", topic, number) < 0 {
				return false
			}
		}
		return true
	})
}
