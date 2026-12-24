package output

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/store"
)

// TestKafka_request looks at what the client asks a broker for: all the replicas
// in sync acknowledge a batch, the producer is idempotent, the broker waits no
// longer than the attempt does, and no request lets it make a topic.
func TestKafka_request(t *testing.T) {
	checkGoroutines(t)
	fake := startFake(t, kfake.AllowAutoTopicCreation())
	c := newCluster(t, fake.ListenAddrs())
	topic := c.create("results", 1, usualLimit)
	var mu sync.Mutex
	var produced []*kmsg.ProduceRequest
	creates := 0
	fake.Control(func(request kmsg.Request) (kmsg.Response, error, bool) {
		fake.KeepControl()
		mu.Lock()
		defer mu.Unlock()
		switch request := request.(type) {
		case *kmsg.ProduceRequest:
			produced = append(produced, request)
		case *kmsg.MetadataRequest:
			if request.AllowAutoTopicCreation {
				creates++
			}
		}
		return nil, nil, false
	})
	described := c.kafkaOf(topic)
	described.Timeout = 7 * time.Second
	k := openKafka(t, described, &logBuffer{})
	for range 3 {
		if n, err := k.send(context.Background(), pack(5)); n != 5 || err != nil {
			t.Fatalf("%d messages are delivered, error %v, want 5", n, err)
		}
	}
	mu.Lock()
	if len(produced) != 3 {
		t.Errorf("3 packs took %d requests", len(produced))
	}
	for i, request := range produced {
		if request.Acks != -1 {
			t.Errorf("request %d asks for %d acknowledgements, want -1, all the replicas in sync", i, request.Acks)
		}
		if want := int32(described.Timeout.Milliseconds()); request.TimeoutMillis != want {
			t.Errorf("request %d lets the broker wait for %d ms, want %d", i, request.TimeoutMillis, want)
		}
		var batch kmsg.RecordBatch
		if err := batch.ReadFrom(request.Topics[0].Partitions[0].Records); err != nil {
			t.Fatal(err)
		}
		if batch.ProducerID < 0 || batch.FirstSequence != int32(5*i) || batch.NumRecords != 5 {
			t.Errorf("batch %d has the producer %d, the first sequence %d and %d records, want a producer, %d and 5",
				i, batch.ProducerID, batch.FirstSequence, batch.NumRecords, 5*i)
		}
	}
	mu.Unlock()

	// The broker makes topics for whoever asks, and the output does not ask.
	missing := c.kafkaOf(c.prefix + "missing")
	missing.Timeout = time.Second
	if n, err := openKafka(t, missing, &logBuffer{}).send(context.Background(), pack(1)); n != 0 || err == nil {
		t.Errorf("%d messages are delivered into a topic that is not there, error %v", n, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if creates != 0 {
		t.Errorf("%d requests let the broker make a topic", creates)
	}
}

// kafkaTopicMadeAnew has a topic that is deleted and made anew under a relay at
// work: what has failed meanwhile goes into the new topic, and nobody has to
// start the process again for that.
func kafkaTopicMadeAnew(t *testing.T, c *cluster) {
	topic := c.create("results", 1, usualLimit)
	p := openPlace(t, newProbe(t, store.Budget{}))
	described := c.kafkaOf(topic)
	described.Timeout = 2 * time.Second
	relay, err := p.box.NewRelay(described)
	if err != nil {
		t.Fatal(err)
	}
	k := relay.sender.(*kafka)
	k.options = append(k.options, quick)
	failed := make(chan struct{}, 1000)
	relay.wait = func(ctx context.Context, _ time.Duration) bool {
		failed <- struct{}{}
		return pause(ctx, 100*time.Millisecond)
	}
	p.deliver("a", 1)
	work := start(t, relay)
	waitFor(t, "delivery", func() bool { return p.depth("a") == 0 })
	c.deleteTopic(topic)
	p.deliver("a", 2)
	receive(t, "failure without the topic", failed)
	c.create("results", 1, usualLimit)
	// Some attempts may still see the old state of the brokers.
	for attempt := 0; p.depth("a") > 0; attempt++ {
		if attempt == 40 {
			t.Fatalf("after %d attempts at the new topic %d messages wait, the log has\n%s", attempt, p.depth("a"), p.log)
		}
		select {
		case <-failed:
		case <-time.After(100 * time.Millisecond):
		}
	}
	work.stop()
	if got := c.records(topic); len(got) != 2 || string(got[0].Value) != bodyOf(2) || string(got[1].Value) != bodyOf(3) {
		t.Errorf("the new topic has %d records, want the messages 2 and 3", len(got))
	}
}

// TestKafka_mechanisms logs in by every mechanism the config names, at a broker
// that knows the user by this one only.
func TestKafka_mechanisms(t *testing.T) {
	known := map[string]struct {
		broker string
		login  sasl.Mechanism
	}{
		"plain":         {"PLAIN", plain.Auth{User: "engine", Pass: password}.AsMechanism()},
		"scram-sha-256": {"SCRAM-SHA-256", scram.Auth{User: "engine", Pass: password}.AsSha256Mechanism()},
		"scram-sha-512": {"SCRAM-SHA-512", scram.Auth{User: "engine", Pass: password}.AsSha512Mechanism()},
	}
	for right, at := range known {
		for named := range known {
			t.Run(named+" at a broker with "+right, func(t *testing.T) {
				checkGoroutines(t)
				fake := startFake(t, kfake.EnableSASL(), kfake.Superuser(at.broker, "engine", password))
				c := newCluster(t, fake.ListenAddrs(), kgo.SASL(at.login))
				described := c.kafkaOf(c.create("results", 1, usualLimit))
				described.SASL = &config.SASL{Mechanism: named, Username: "engine", Password: password}
				if named != right {
					described.Timeout = 200 * time.Millisecond
				}
				n, err := openKafka(t, described, &logBuffer{}).send(context.Background(), pack(2))
				if named == right && (n != 2 || err != nil) {
					t.Fatalf("%d messages are delivered, error %v, want 2", n, err)
				}
				if named != right && (n != 0 || err == nil) {
					t.Fatalf("%d messages are delivered by another mechanism, error %v", n, err)
				}
			})
		}
	}
}

// line is a connection that a broker behind a dead network path does not
// answer: what is written gets lost and nothing comes back.
type line struct {
	net.Conn
	dead *atomic.Bool
}

func (l *line) Write(b []byte) (int, error) {
	if l.dead.Load() {
		return len(b), nil
	}
	return l.Conn.Write(b)
}

// TestKafka_deadConnections has every open connection die without a word, as
// behind a router that has forgotten them. The attempt under way ends by its
// timeout, and the client does not hold on to the connections for the ten
// seconds it allows by default: the next attempts open new ones.
func TestKafka_deadConnections(t *testing.T) {
	for _, c := range []struct {
		name string
		// before is how many packs are delivered while the connections live.
		before int
	}{
		{"from the first attempt on", 0},
		{"under a client at work", 2},
	} {
		t.Run(c.name, func(t *testing.T) {
			checkGoroutines(t)
			fake := startFake(t)
			at := newCluster(t, fake.ListenAddrs())
			topic := at.create("results", 1, usualLimit)
			described := at.kafkaOf(topic)
			described.Timeout = time.Second
			k := openKafka(t, described, &logBuffer{})
			var mu sync.Mutex
			dead := &atomic.Bool{}
			k.options = append(k.options, quick, kgo.Dialer(func(ctx context.Context, network, address string) (net.Conn, error) {
				conn, err := new(net.Dialer).DialContext(ctx, network, address)
				if err != nil {
					return nil, err
				}
				mu.Lock()
				defer mu.Unlock()
				return &line{Conn: conn, dead: dead}, nil
			}))
			for range c.before {
				if n, err := k.send(context.Background(), pack(2)); n != 2 || err != nil {
					t.Fatalf("%d messages are delivered, error %v, want 2", n, err)
				}
			}
			mu.Lock()
			dead.Store(true)
			mu.Unlock()
			if n, err := k.send(context.Background(), pack(2)); n != 0 || err == nil {
				t.Fatalf("%d messages are delivered over dead connections, error %v", n, err)
			}
			// The connections that are open stay dead, the new ones live.
			mu.Lock()
			dead = &atomic.Bool{}
			mu.Unlock()
			began := time.Now()
			for n := 0; n != 2; {
				if took := time.Since(began); took > 6*time.Second {
					t.Fatalf("nothing is delivered in %v with the timeout %v", took, described.Timeout)
				}
				n, _ = k.send(context.Background(), pack(2))
			}
		})
	}
}
