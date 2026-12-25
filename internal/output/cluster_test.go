package output

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/MoloF/unifraud/internal/config"
)

// cluster is the Kafka of a test: the one inside the process or a real one.
// The cases of the output work with both.
type cluster struct {
	t       testing.TB
	brokers []string
	// prefix starts the names of the topics, so that tests on one real broker
	// do not meet.
	prefix string
	// options are what a client needs to reach the brokers beside their
	// addresses.
	options []kgo.Opt
	client  *kgo.Client
	admin   *kadm.Client
}

func newCluster(t testing.TB, brokers []string, options ...kgo.Opt) *cluster {
	t.Helper()
	random := make([]byte, 6)
	if _, err := rand.Read(random); err != nil {
		t.Fatalf("make a prefix: %v", err)
	}
	options = append([]kgo.Opt{kgo.SeedBrokers(brokers...), kgo.MetadataMinAge(50 * time.Millisecond)}, options...)
	client, err := kgo.NewClient(options...)
	if err != nil {
		t.Fatalf("open the client of the test: %v", err)
	}
	t.Cleanup(client.Close)
	return &cluster{
		t: t, brokers: brokers, prefix: "unifraud-test-" + hex.EncodeToString(random) + "-",
		options: options, client: client, admin: kadm.NewClient(client),
	}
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

func (c *cluster) context() context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	c.t.Cleanup(cancel)
	return ctx
}

// create makes a topic of the test and returns its name. limit is the largest
// batch the topic takes. The topic is deleted after the test.
func (c *cluster) create(name string, partitions int32, limit int) string {
	c.t.Helper()
	topic, bytes := c.prefix+name, strconv.Itoa(limit)
	if _, err := c.admin.CreateTopic(c.context(), partitions, 1, map[string]*string{limitOfTopic: &bytes}, topic); err != nil {
		c.t.Fatalf("create a topic: %v", err)
	}
	c.t.Cleanup(func() { _, _ = c.admin.DeleteTopics(context.Background(), topic) })
	return topic
}

// deleteTopic deletes a topic and waits until the brokers no longer have it.
func (c *cluster) deleteTopic(topic string) {
	c.t.Helper()
	if _, err := c.admin.DeleteTopics(c.context(), topic); err != nil {
		c.t.Fatalf("delete a topic: %v", err)
	}
	waitFor(c.t, "end of the topic", func() bool {
		listed, err := c.admin.ListTopics(c.context())
		return err == nil && !listed.Has(topic)
	})
}

const limitOfTopic = "max.message.bytes"

// setLimit changes the largest batch a topic takes.
func (c *cluster) setLimit(topic string, limit int) {
	c.t.Helper()
	bytes := strconv.Itoa(limit)
	answers, err := c.admin.AlterTopicConfigs(c.context(), []kadm.AlterConfig{{Name: limitOfTopic, Value: &bytes}}, topic)
	if err != nil {
		c.t.Fatalf("change a topic: %v", err)
	}
	for _, answer := range answers {
		if answer.Err != nil {
			c.t.Fatalf("change a topic: %v", answer.Err)
		}
	}
}

// records returns everything a topic has. Those of one partition are in their
// order.
func (c *cluster) records(topic string) []*kgo.Record {
	c.t.Helper()
	ends, err := c.admin.ListEndOffsets(c.context(), topic)
	if err == nil {
		err = ends.Error()
	}
	if err != nil {
		c.t.Fatalf("look for the end of a topic: %v", err)
	}
	count := 0
	ends.Each(func(end kadm.ListedOffset) { count += int(end.Offset) })
	client, err := kgo.NewClient(append([]kgo.Opt{
		kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	}, c.options...)...)
	if err != nil {
		c.t.Fatalf("open a consumer: %v", err)
	}
	defer client.Close()
	var records []*kgo.Record
	ctx := c.context()
	for len(records) < count {
		fetched := client.PollFetches(ctx)
		if err := fetched.Err(); err != nil {
			c.t.Fatalf("read a topic: %v", err)
		}
		records = append(records, fetched.Records()...)
	}
	return records
}

// kafkaOf returns a described output into a topic.
func (c *cluster) kafkaOf(topic string) *config.Output {
	return &config.Output{
		Name: "a", Type: config.OutputKafka, Brokers: c.brokers, Topic: topic,
		Batch: 100, Timeout: 30 * time.Second, Retry: config.Retry{Min: time.Second, Max: 5 * time.Minute, Jitter: 0.2},
	}
}

// entityOf returns an entity whose messages go into a partition of a topic. The
// partitioner is the one of the clients of Java, which every consumer that
// joins topics by the key relies on.
func entityOf(partition, partitions int) string {
	hash := kgo.StickyKeyPartitioner(nil).ForTopic("")
	for i := 0; ; i++ {
		entity := fmt.Sprintf("u-%d", i)
		if hash.Partition(&kgo.Record{Key: []byte(entity)}, partitions) == partition {
			return entity
		}
	}
}
