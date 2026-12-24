package output

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math"
	"math/big"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/source"
	"github.com/MoloF/unifraud/internal/store"
)

// usualLimit is the largest batch a topic takes by default.
const usualLimit = 1_048_588

// kafkaCases hold for the broker inside the process and for a real one.
var kafkaCases = []struct {
	name string
	run  func(t *testing.T, c *cluster)
}{
	{"records", kafkaRecords},
	{"partial", kafkaPartial},
	{"bad head", kafkaBadHead},
	{"over the limit of the client", kafkaTooBig},
	{"many bytes", kafkaManyBytes},
	{"topic made anew", kafkaTopicMadeAnew},
	{"fewer partitions", kafkaFewerPartitions},
}

func TestKafka_partial(t *testing.T) {
	for _, tt := range kafkaCases {
		t.Run(tt.name, func(t *testing.T) {
			checkGoroutines(t)
			tt.run(t, newCluster(t, startFake(t).ListenAddrs()))
		})
	}
}

// openKafka opens the sender of an output and closes it after the test.
func openKafka(t testing.TB, described *config.Output, log *logBuffer) *kafka {
	t.Helper()
	k, err := newKafka(described, sparse(log, time.Now))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(k.close)
	return k
}

// quick shortens what a test would wait for: the client looks at a topic again
// sooner.
var quick = kgo.MetadataMinAge(50 * time.Millisecond)

// noise returns a body of a size that does not get smaller by compression.
func noise(random *rand.Rand, number, size int) []byte {
	const letters = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_"
	text := make([]byte, size)
	for i := range text {
		text[i] = letters[random.IntN(len(letters))]
	}
	return fmt.Appendf(nil, `{"n":%d,"text":"%s"}`, number, text)
}

// checkRecords checks that a topic has the messages, with the bytes and the
// keys they have, and that the first copies of the messages of an entity come
// in their order. It returns how many copies of every message there are.
func (c *cluster) checkRecords(topic string, messages []Message) map[int]int {
	c.t.Helper()
	copies, next := make(map[int]int), make(map[string]int)
	for _, record := range c.records(topic) {
		i := slices.IndexFunc(messages, func(m Message) bool { return bytes.Equal(m.Body, record.Value) })
		if i < 0 {
			c.t.Fatalf("a record of %d bytes is no message", len(record.Value))
		}
		if string(record.Key) != messages[i].Entity {
			c.t.Fatalf("message %d has the key %q, want %q", i, record.Key, messages[i].Entity)
		}
		if copies[i]++; copies[i] > 1 {
			continue
		}
		for before := next[messages[i].Entity]; before < i; before++ {
			if messages[before].Entity == messages[i].Entity {
				c.t.Fatalf("message %d of entity %s comes before message %d", i, messages[i].Entity, before)
			}
		}
		next[messages[i].Entity] = i + 1
	}
	return copies
}

func copiesOf(count, copies int) map[int]int {
	want := make(map[int]int)
	for i := range count {
		want[i] = copies
	}
	return want
}

// kafkaRecords writes through the queue, with a restart of the process in the
// middle: every message is one record, and an entity keeps its order.
func kafkaRecords(t *testing.T, c *cluster) {
	const count = 500
	topic := c.create("results", 3, usualLimit)
	p := openPlace(t, newProbe(t, store.Budget{}))
	outputs := []config.Output{*c.kafkaOf(topic)}
	random := rand.New(rand.NewPCG(1, 1))
	var messages []Message
	for len(messages) < count {
		if len(messages) == count/2 {
			p.reopen()
		}
		batch := store.NewBatch()
		writes := p.box.Writes(batch)
		for range 50 {
			n := len(messages)
			m := Message{ID: idOf(n), Entity: fmt.Sprintf("u-%d", random.IntN(7)), Body: []byte(bodyOf(n))}
			if err := writes.Put(p.box.Targets(outputs, KindDecision, "p"), m.ID, m.Entity, m.Body); err != nil {
				t.Fatal(err)
			}
			messages = append(messages, m)
		}
		if err := p.store.Apply(context.Background(), batch); err != nil {
			t.Fatal(err)
		}
		writes.Applied()
		p.box.Release()
		if len(messages)%100 == 0 {
			relay, err := p.box.NewRelay(&outputs[0])
			if err != nil {
				t.Fatal(err)
			}
			work := start(t, relay)
			waitFor(t, "delivery", func() bool { return p.depth("a") == 0 })
			work.stop()
		}
	}
	if got := c.checkRecords(topic, messages); fmt.Sprint(got) != fmt.Sprint(copiesOf(count, 1)) {
		t.Errorf("the copies of the messages are %v, want one of each", got)
	}
	if got := p.log.lines("messages are not delivered"); len(got) != 0 {
		t.Errorf("the log has %v", got)
	}
}

// kafkaPartial has a message in the middle of a pack that the broker refuses:
// the ones before it are acknowledged, and the ones behind it go with it next
// time, also those that have got into another partition.
func kafkaPartial(t *testing.T, c *cluster) {
	const limit = 2000
	topic := c.create("results", 2, limit)
	random := rand.New(rand.NewPCG(2, 2))
	fine, bad := entityOf(0, 2), entityOf(1, 2)
	var messages []Message
	for i := range 6 {
		entity, size := fine, 50
		if i == 3 {
			entity, size = bad, 2*limit
		}
		messages = append(messages, Message{Number: uint64(i + 1), ID: idOf(i), Entity: entity, Body: noise(random, i, size)})
	}
	k := openKafka(t, c.kafkaOf(topic), &logBuffer{})
	n, err := k.send(context.Background(), messages)
	if n != 3 || !errors.Is(err, kerr.MessageTooLarge) {
		t.Fatalf("%d messages are delivered, error %v, want 3 and a message that is too large", n, err)
	}
	if got, want := c.checkRecords(topic, messages), (map[int]int{0: 1, 1: 1, 2: 1, 4: 1, 5: 1}); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("the copies of the messages are %v, want %v", got, want)
	}
	// The next attempt has the rest of the pack.
	c.setLimit(topic, usualLimit)
	waitFor(t, "delivery", func() bool {
		n, err = k.send(context.Background(), messages[3:])
		return err == nil
	})
	if n != 3 {
		t.Fatalf("%d messages are delivered, want 3", n)
	}
	c.checkRecords(topic, messages)
}

// kafkaBadHead has a head that the topic does not take for a long time: every
// attempt sends it alone, so what stands behind it does not come again and
// again. When the topic takes it, the queue goes on.
func kafkaBadHead(t *testing.T, c *cluster) {
	const limit = 2000
	topic := c.create("results", 2, limit)
	random := rand.New(rand.NewPCG(3, 3))
	fine, bad := entityOf(0, 2), entityOf(1, 2)
	p := openPlace(t, newProbe(t, store.Budget{}))
	described := c.kafkaOf(topic)
	batch := store.NewBatch()
	writes := p.box.Writes(batch)
	var messages []Message
	for i := range 20 {
		entity, size := fine, 50
		if i%10 == 0 {
			entity, size = bad, 2*limit
		}
		m := Message{ID: idOf(i), Entity: entity, Body: noise(random, i, size)}
		if err := writes.Put(Targets{p.box.queue("a")}, m.ID, m.Entity, m.Body); err != nil {
			t.Fatal(err)
		}
		messages = append(messages, m)
	}
	if err := p.store.Apply(context.Background(), batch); err != nil {
		t.Fatal(err)
	}
	writes.Applied()
	p.box.Release()
	relay, err := p.box.NewRelay(described)
	if err != nil {
		t.Fatal(err)
	}
	failures := 0
	relay.wait = func(ctx context.Context, _ time.Duration) bool {
		failures++
		if failures == 8 {
			if depth := p.depth("a"); depth != len(messages) {
				t.Errorf("%d messages wait, want all of them", depth)
			}
			c.setLimit(topic, usualLimit)
		}
		// A real broker takes a moment to hear of the new limit.
		return pause(ctx, time.Duration(failures/8)*100*time.Millisecond)
	}
	work := start(t, relay)
	waitFor(t, "delivery", func() bool { return p.depth("a") == 0 })
	work.stop()
	copies := c.checkRecords(topic, messages)
	for i := range messages {
		want := 1
		if messages[i].Entity == fine {
			// Once with the first attempt and once after the head is taken.
			want = 2
		}
		if copies[i] != want {
			t.Errorf("message %d has %d copies, want %d", i, copies[i], want)
		}
	}
}

// kafkaTooBig has a message that the client itself does not send. The ones
// behind it wait for it.
func kafkaTooBig(t *testing.T, c *cluster) {
	topic := c.create("results", 2, 4*usualLimit)
	random := rand.New(rand.NewPCG(4, 4))
	var messages []Message
	for i, size := range []int{50, 50, maxPackSize + 100, 50} {
		messages = append(messages, Message{Number: uint64(i + 1), ID: idOf(i), Entity: "u-1", Body: noise(random, i, size)})
	}
	k := openKafka(t, c.kafkaOf(topic), &logBuffer{})
	for i, attempt := range []struct {
		from, delivered int
		fails           bool
	}{{0, 2, false}, {2, 0, true}, {2, 0, true}} {
		n, err := k.send(context.Background(), messages[attempt.from:])
		if n != attempt.delivered || errors.Is(err, kerr.MessageTooLarge) != attempt.fails || (err != nil) != attempt.fails {
			t.Fatalf("attempt %d: %d messages are delivered, error %v", i, n, err)
		}
	}
	if got := c.checkRecords(topic, messages); fmt.Sprint(got) != fmt.Sprint(copiesOf(2, 1)) {
		t.Errorf("the copies of the messages are %v, want one of the first two", got)
	}
}

// kafkaFewerPartitions has a topic that is made anew with fewer partitions at
// brokers that know no IDs of topics: the client waits for the partition that is
// gone as long as it lives, and the messages of its entities with it. The client
// looks at the topic as often as the output tells it to: an attempt that is over
// before the client gives the partition up would leave the client as it is.
func kafkaFewerPartitions(t *testing.T, c *cluster) {
	topic := c.create("results", 2, usualLimit)
	described := c.kafkaOf(topic)
	described.Timeout = time.Second
	k := openKafka(t, described, &logBuffer{})
	k.options = append(k.options, kgo.MaxVersions(kversion.V2_7_0()))
	message := func(n int) []Message {
		return []Message{{Number: uint64(n), ID: idOf(n), Entity: entityOf(1, 2), Body: []byte(bodyOf(n))}}
	}
	k.timeout = waitLimit
	if n, err := k.send(context.Background(), message(1)); n != 1 || err != nil {
		t.Fatalf("%d messages are delivered, error %v, want 1", n, err)
	}
	k.timeout = described.Timeout
	c.deleteTopic(topic)
	c.create("results", 1, usualLimit)
	// With 5 s between two looks at the topic the client would need more than 20 s.
	for attempt := 1; ; attempt++ {
		n, err := k.send(context.Background(), message(2))
		if n == 1 && err == nil {
			break
		}
		if attempt == 10 {
			t.Fatalf("after %d attempts at the new topic %d messages are delivered, error %v", attempt, n, err)
		}
	}
	// An attempt that has run out of its time may have left a copy as well.
	if got := c.records(topic); len(got) == 0 || string(got[0].Value) != bodyOf(2) {
		t.Errorf("the new topic has %d records, want message 2", len(got))
	}
}

// kafkaManyBytes has a queue of several batches of the client: it leaves in
// their order without failures.
func kafkaManyBytes(t *testing.T, c *cluster) {
	topic := c.create("results", 2, usualLimit)
	random := rand.New(rand.NewPCG(5, 5))
	var messages []Message
	for i := range 40 {
		entity := entityOf(0, 2)
		if i%10 == 9 {
			entity = entityOf(1, 2)
		}
		messages = append(messages, Message{Number: uint64(i + 1), ID: idOf(i), Entity: entity, Body: noise(random, i, 100_000)})
	}
	k := openKafka(t, c.kafkaOf(topic), &logBuffer{})
	calls := 0
	for done := 0; done < len(messages); calls++ {
		n, err := k.send(context.Background(), messages[done:])
		if err != nil || n == 0 {
			t.Fatalf("after %d messages %d are delivered, error %v", done, n, err)
		}
		done += n
	}
	if calls != 5 {
		t.Errorf("the messages took %d calls, want 5", calls)
	}
	if got := c.checkRecords(topic, messages); fmt.Sprint(got) != fmt.Sprint(copiesOf(len(messages), 1)) {
		t.Errorf("the copies of the messages are %v, want one of each", got)
	}
}

// TestKafka_renew has the errors by which the client is opened anew, and those
// that say nothing against it: a new client each time would only cost brokers
// in trouble more connections.
func TestKafka_renew(t *testing.T) {
	const kept, closed = false, true
	for _, test := range []struct {
		err  error
		want bool
	}{
		{context.DeadlineExceeded, kept},
		{kgo.ErrAborting, kept},
		{kerr.MessageTooLarge, kept},
		{kerr.NotEnoughReplicas, kept},
		{kerr.LeaderNotAvailable, kept},
		{kerr.NotLeaderForPartition, kept},
		{kerr.UnknownTopicOrPartition, kept},
		{kerr.CorruptMessage, kept},
		{kerr.UnknownTopicID, closed},
		{kerr.ClusterAuthorizationFailed, closed},
		{kerr.TopicAuthorizationFailed, closed},
		{kerr.InvalidRecord, closed},
		{errDown, closed},
	} {
		client, err := kgo.NewClient()
		if err != nil {
			t.Fatal(err)
		}
		k := &kafka{client: client}
		k.renew(fmt.Errorf("with a cause: %w", test.err))
		if got := k.client == nil; got != test.want {
			t.Errorf("after %v the client is closed: %v, want %v", test.err, got, test.want)
		}
		k.close()
	}
}

func TestFitting(t *testing.T) {
	of := func(sizes ...int) []Message {
		var messages []Message
		for _, size := range sizes {
			messages = append(messages, Message{Entity: "u", Body: make([]byte, size)})
		}
		return messages
	}
	const largest = maxPackSize - packOverhead - recordOverhead - 1
	for _, test := range []struct {
		messages []Message
		want     int
	}{
		{of(1, 2, 3), 3},
		{of(largest), 1},
		{of(largest, 1), 1},
		{of(largest-recordOverhead-2, 1), 2},
		{of(largest-recordOverhead-1, 1), 1},
		{of(2*maxPackSize, 1), 1},
		{of(1, 2*maxPackSize, 1), 1},
	} {
		if got := fitting(test.messages); got != test.want {
			t.Errorf("%d messages fit, want %d", got, test.want)
		}
	}
}

// password must never get into the log or into an error.
const password = "hunter2-notable"

// TestKafka_connect asks a broker that takes TLS and a login.
func TestKafka_connect(t *testing.T) {
	checkGoroutines(t)
	caFile, certificate := certificates(t)
	fake := startFake(t,
		kfake.TLS(&tls.Config{Certificates: []tls.Certificate{certificate}, MinVersion: tls.VersionTLS12}),
		kfake.EnableSASL(), kfake.Superuser("SCRAM-SHA-512", "engine", password))
	roots := x509.NewCertPool()
	content, err := os.ReadFile(caFile)
	if err != nil {
		t.Fatal(err)
	}
	roots.AppendCertsFromPEM(content)
	c := newCluster(t, fake.ListenAddrs(),
		kgo.DialTLSConfig(&tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}),
		kgo.SASL(scram.Auth{User: "engine", Pass: password}.AsSha512Mechanism()))
	topic := c.create("results", 1, usualLimit)

	login := func(mechanism, password string) *config.SASL {
		return &config.SASL{Mechanism: mechanism, Username: "engine", Password: password}
	}
	trust := &config.TLS{Enabled: true, CAFile: caFile}
	for name, test := range map[string]struct {
		login *config.SASL
		trust *config.TLS
		// cause is what the log tells, empty for a connection that comes about.
		cause string
	}{
		"both":                {login("scram-sha-512", password), trust, ""},
		"another password":    {login("scram-sha-512", "wrong-"+password), trust, "SASL_AUTHENTICATION_FAILED"},
		"no login":            {nil, trust, "is SASL missing?"},
		"no TLS":              {login("scram-sha-512", password), nil, "is TLS missing?"},
		"roots of the system": {login("scram-sha-512", password), &config.TLS{Enabled: true}, "certificate"},
	} {
		t.Run(name, func(t *testing.T) {
			described := c.kafkaOf(topic)
			described.SASL, described.TLS = test.login, test.trust
			if test.cause != "" {
				described.Timeout = 500 * time.Millisecond
			}
			log := &logBuffer{}
			k := openKafka(t, described, log)
			before := len(c.records(topic))
			n, err := k.send(context.Background(), pack(2))
			written := len(c.records(topic)) - before
			if test.cause == "" {
				if n != 2 || err != nil || written != 2 {
					t.Fatalf("%d messages are delivered and %d are in the topic, error %v, log\n%s", n, written, err, log)
				}
			} else if n != 0 || err == nil || written != 0 || !strings.Contains(log.String(), test.cause) {
				t.Fatalf("%d messages are delivered and %d are in the topic, error %v, want %q in the log\n%s", n, written, err, test.cause, log)
			}
			if err != nil && strings.Contains(err.Error(), password) || strings.Contains(log.String(), password) {
				t.Errorf("the password is in the error %v or in the log\n%s", err, log)
			}
		})
	}

	// What cannot work is told before the start, by the key of the config.
	for name, test := range map[string]struct {
		login *config.SASL
		trust *config.TLS
		want  string
	}{
		"no file":   {nil, &config.TLS{Enabled: true, CAFile: caFile + ".none"}, "output a: tls.ca_file: "},
		"mechanism": {login("gssapi", password), nil, "output a: sasl.mechanism: "},
	} {
		described := c.kafkaOf(topic)
		described.SASL, described.TLS = test.login, test.trust
		p := openPlace(t, newProbe(t, store.Budget{}))
		_, err := p.box.NewRelay(described)
		if err == nil || !strings.HasPrefix(err.Error(), test.want) || strings.Contains(err.Error(), password) {
			t.Errorf("%s: the error is %v, want %q", name, err, test.want)
		}
	}
}

// certificates makes a root in a file and the certificate of a broker on this
// machine that is signed by it.
func certificates(t *testing.T) (caFile string, broker tls.Certificate) {
	t.Helper()
	make := func(template, parent *x509.Certificate, by ed25519.PrivateKey) (*x509.Certificate, ed25519.PrivateKey) {
		public, private, err := ed25519.GenerateKey(nil)
		if err != nil {
			t.Fatal(err)
		}
		if parent == nil {
			parent, by = template, private
		}
		raw, err := x509.CreateCertificate(nil, template, parent, public, by)
		if err != nil {
			t.Fatal(err)
		}
		made, err := x509.ParseCertificate(raw)
		if err != nil {
			t.Fatal(err)
		}
		return made, private
	}
	from, to := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2126, 1, 1, 0, 0, 0, 0, time.UTC)
	root, key := make(&x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "unifraud test root"}, NotBefore: from, NotAfter: to,
		KeyUsage: x509.KeyUsageCertSign, BasicConstraintsValid: true, IsCA: true,
	}, nil, nil)
	leaf, own := make(&x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "broker"}, NotBefore: from, NotAfter: to,
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, DNSNames: []string{"localhost"},
	}, root, key)
	caFile = filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: root.Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	return caFile, tls.Certificate{Certificate: [][]byte{leaf.Raw}, PrivateKey: own}
}

// TestKafka_errors has a broker that does not take messages for a while. The
// error tells why, within the timeout, and the same sender goes on afterwards.
func TestKafka_errors(t *testing.T) {
	refuse := func(code *kerr.Error) func(kmsg.Request) kmsg.Response {
		return func(request kmsg.Request) kmsg.Response { return refused(request, code) }
	}
	for name, test := range map[string]struct {
		request kmsg.Key
		// answer is what the broker says; nil is no answer at all.
		answer  func(kmsg.Request) kmsg.Response
		timeout time.Duration
		want    string
	}{
		"no right":       {kmsg.Produce, refuse(kerr.TopicAuthorizationFailed), 5 * time.Second, "TOPIC_AUTHORIZATION_FAILED"},
		"invalid record": {kmsg.Produce, refuse(kerr.InvalidRecord), 5 * time.Second, "INVALID_RECORD"},
		"few replicas":   {kmsg.Produce, refuse(kerr.NotEnoughReplicas), 200 * time.Millisecond, "no acknowledgement within the timeout"},
		"silence":        {kmsg.Produce, func(kmsg.Request) kmsg.Response { return nil }, 200 * time.Millisecond, "no acknowledgement within the timeout"},
		// The client asks for this once and would keep the refusal for ever.
		"no right for the cluster": {kmsg.InitProducerID, func(request kmsg.Request) kmsg.Response {
			response := request.ResponseKind().(*kmsg.InitProducerIDResponse)
			response.ErrorCode = kerr.ClusterAuthorizationFailed.Code
			return response
		}, 5 * time.Second, "CLUSTER_AUTHORIZATION_FAILED"},
	} {
		t.Run(name, func(t *testing.T) {
			checkGoroutines(t)
			fake := startFake(t)
			c := newCluster(t, fake.ListenAddrs())
			topic := c.create("results", 2, usualLimit)
			var mended atomic.Bool
			fake.ControlKey(int16(test.request), func(request kmsg.Request) (kmsg.Response, error, bool) {
				fake.KeepControl()
				if mended.Load() {
					return nil, nil, false
				}
				return test.answer(request), nil, true
			})
			described := c.kafkaOf(topic)
			described.Timeout = test.timeout
			k := openKafka(t, described, &logBuffer{})
			k.options = append(k.options, quick)
			for range 3 {
				began := time.Now()
				n, err := k.send(context.Background(), pack(3))
				if n != 0 || err == nil || !strings.Contains(err.Error(), test.want) {
					t.Fatalf("%d messages are delivered, error %v, want %q", n, err, test.want)
				}
				if took := time.Since(began); took > test.timeout+5*time.Second {
					t.Errorf("the attempt took %v with the timeout %v", took, test.timeout)
				}
			}
			mended.Store(true)
			k.timeout = waitLimit
			if n, err := k.send(context.Background(), pack(3)); n != 3 || err != nil {
				t.Fatalf("%d messages are delivered, error %v, want 3", n, err)
			}
			c.checkRecords(topic, pack(3))
		})
	}
}

// TestKafka_clientWaits has a client that waits between its own tries for longer
// than the attempt may take. The attempt ends by its timeout all the same, and a
// request without an answer does not hold up the next one.
func TestKafka_clientWaits(t *testing.T) {
	const pause = 20 * time.Second
	for _, test := range []struct {
		name string
		// answer is what the broker says at first; nil is no answer at all.
		answer func(kmsg.Request) kmsg.Response
		wait   kgo.Opt
		// next tells that the wait was for this attempt only. The one for the next
		// look at a topic is there for as long as the client lives.
		next bool
	}{
		{"for the leader", func(request kmsg.Request) kmsg.Response {
			return refused(request, kerr.NotLeaderForPartition)
		}, kgo.MetadataMinAge(pause), false},
		{"for the answer", func(kmsg.Request) kmsg.Response { return nil }, kgo.RequestTimeoutOverhead(pause), true},
	} {
		t.Run(test.name, func(t *testing.T) {
			checkGoroutines(t)
			fake := startFake(t)
			c := newCluster(t, fake.ListenAddrs())
			topic := c.create("results", 1, usualLimit)
			var mended atomic.Bool
			fake.ControlKey(int16(kmsg.Produce), func(request kmsg.Request) (kmsg.Response, error, bool) {
				fake.KeepControl()
				if mended.Load() {
					return nil, nil, false
				}
				return test.answer(request), nil, true
			})
			described := c.kafkaOf(topic)
			described.Timeout = 300 * time.Millisecond
			k := openKafka(t, described, &logBuffer{})
			k.options = append(k.options, test.wait)
			began := time.Now()
			if n, err := k.send(context.Background(), pack(2)); n != 0 || err == nil {
				t.Fatalf("%d messages are delivered, error %v", n, err)
			}
			if took := time.Since(began); took > pause/2 {
				t.Errorf("the attempt took %v with the timeout %v", took, described.Timeout)
			}
			if !test.next {
				return
			}
			mended.Store(true)
			k.timeout = pause / 2
			if n, err := k.send(context.Background(), pack(2)); n != 2 || err != nil {
				t.Errorf("%d messages are delivered by the next attempt, error %v, want 2", n, err)
			}
		})
	}
}

// TestKafka_lateRequest has a request that is given up by its timeout and gets
// to the broker after the next attempts. The broker must not take it, or old
// messages would stand behind new ones.
func TestKafka_lateRequest(t *testing.T) {
	checkGoroutines(t)
	fake := startFake(t)
	c := newCluster(t, fake.ListenAddrs())
	topic := c.create("results", 1, usualLimit)
	held := make(chan *kmsg.ProduceRequest, 1)
	fake.ControlKey(int16(kmsg.Produce), func(request kmsg.Request) (kmsg.Response, error, bool) {
		held <- request.(*kmsg.ProduceRequest)
		return nil, nil, true
	})
	described := c.kafkaOf(topic)
	described.Timeout = 300 * time.Millisecond
	k := openKafka(t, described, &logBuffer{})
	if n, err := k.send(context.Background(), pack(2)); n != 0 || err == nil {
		t.Fatalf("%d messages are delivered, error %v", n, err)
	}
	k.timeout = waitLimit
	if n, err := k.send(context.Background(), pack(3)); n != 3 || err != nil {
		t.Fatalf("%d messages are delivered, error %v, want 3", n, err)
	}
	late, err := (<-held).RequestWith(c.context(), c.client.Broker(0))
	if err != nil {
		t.Fatal(err)
	}
	if code := late.Topics[0].Partitions[0].ErrorCode; code != kerr.InvalidProducerEpoch.Code {
		t.Errorf("the broker answers the late request with %v, want %v", kerr.ErrorForCode(code), kerr.InvalidProducerEpoch)
	}
	if got := c.checkRecords(topic, pack(3)); fmt.Sprint(got) != fmt.Sprint(copiesOf(3, 1)) {
		t.Errorf("the copies of the messages are %v, want one of each", got)
	}
}

// TestKafka_rights has a user who gets the right to write after the first
// attempts: the next one after that goes through.
func TestKafka_rights(t *testing.T) {
	checkGoroutines(t)
	fake := startFake(t, kfake.EnableACLs(), kfake.EnableSASL(), kfake.Superuser("PLAIN", "admin", password), kfake.User("PLAIN", "engine", password))
	c := newCluster(t, fake.ListenAddrs(), kgo.SASL(plain.Auth{User: "admin", Pass: password}.AsMechanism()))
	topic := c.create("results", 1, usualLimit)
	described := c.kafkaOf(topic)
	described.SASL = &config.SASL{Mechanism: "plain", Username: "engine", Password: password}
	described.Timeout = 5 * time.Second
	k := openKafka(t, described, &logBuffer{})
	for range 2 {
		if n, err := k.send(context.Background(), pack(2)); n != 0 || !errors.Is(err, kerr.TopicAuthorizationFailed) {
			t.Fatalf("%d messages are delivered, error %v, want no right", n, err)
		}
	}
	rights := kadm.NewACLs().Allow("User:engine").AllowHosts().Topics(topic).Operations(kadm.OpWrite, kadm.OpDescribe).ResourcePatternType(kadm.ACLPatternLiteral)
	if _, err := c.admin.CreateACLs(c.context(), rights); err != nil {
		t.Fatal(err)
	}
	if n, err := k.send(context.Background(), pack(2)); n != 2 || err != nil {
		t.Fatalf("with the right %d messages are delivered, error %v, want 2", n, err)
	}
	c.checkRecords(topic, pack(2))
}

// refused is the answer of a broker that takes none of the batches.
func refused(request kmsg.Request, code *kerr.Error) kmsg.Response {
	produce := request.(*kmsg.ProduceRequest)
	response := produce.ResponseKind().(*kmsg.ProduceResponse)
	for _, topic := range produce.Topics {
		answered := kmsg.NewProduceResponseTopic()
		answered.Topic, answered.TopicID = topic.Topic, topic.TopicID
		for _, partition := range topic.Partitions {
			of := kmsg.NewProduceResponseTopicPartition()
			of.Partition, of.ErrorCode = partition.Partition, code.Code
			answered.Partitions = append(answered.Partitions, of)
		}
		response.Topics = append(response.Topics, answered)
	}
	return response
}

// TestKafka_unknownTopic has a topic that is made after the first attempts. The
// default timeout is enough to learn the cause.
func TestKafka_unknownTopic(t *testing.T) {
	checkGoroutines(t)
	c := newCluster(t, startFake(t).ListenAddrs())
	described := c.kafkaOf(c.prefix + "results")
	described.Timeout = 5 * time.Second
	usual := openKafka(t, described, &logBuffer{})
	k := openKafka(t, described, &logBuffer{})
	k.options = append(k.options, quick)
	for _, k := range []*kafka{usual, k} {
		if n, err := k.send(context.Background(), pack(1)); n != 0 || !errors.Is(err, kerr.UnknownTopicOrPartition) {
			t.Fatalf("%d messages are delivered, error %v, want an unknown topic", n, err)
		}
	}
	topic := c.create("results", 1, usualLimit)
	k.timeout = waitLimit
	if n, err := k.send(context.Background(), pack(2)); n != 2 || err != nil {
		t.Fatalf("%d messages are delivered, error %v, want 2", n, err)
	}
	c.checkRecords(topic, pack(2))
}

// TestKafka_oneBatch counts the batches of a partition on their way: a second
// one behind a batch that is turned down could come in without it, and the
// order of an entity would be lost.
func TestKafka_oneBatch(t *testing.T) {
	checkGoroutines(t)
	fake := startFake(t)
	c := newCluster(t, fake.ListenAddrs())
	topic := c.create("results", 2, usualLimit)
	var mu sync.Mutex
	batches := make(map[int32]int)
	fake.ControlKey(int16(kmsg.Produce), func(request kmsg.Request) (kmsg.Response, error, bool) {
		fake.KeepControl()
		mu.Lock()
		defer mu.Unlock()
		for _, topic := range request.(*kmsg.ProduceRequest).Topics {
			for _, partition := range topic.Partitions {
				batches[partition.Partition]++
			}
		}
		return nil, nil, false
	})
	random := rand.New(rand.NewPCG(6, 6))
	described := c.kafkaOf(topic)
	described.Batch = 10_000
	k := openKafka(t, described, &logBuffer{})
	// Only the call itself holds a record back until the whole pack is there.
	k.options = append(k.options, kgo.ProducerLinger(0))
	for range 10 {
		var messages []Message
		for i := range 1 + random.IntN(3000) {
			entity := fmt.Sprintf("u-%d", random.IntN(50))
			messages = append(messages, Message{Number: uint64(i + 1), ID: idOf(i), Entity: entity, Body: noise(random, i, random.IntN(2000))})
		}
		n, err := k.send(context.Background(), messages)
		if err != nil || n != fitting(messages) {
			t.Fatalf("%d messages are delivered, error %v, want %d", n, err, fitting(messages))
		}
		mu.Lock()
		for partition, count := range batches {
			if count > 1 {
				t.Errorf("partition %d has got %d batches in one call", partition, count)
			}
		}
		clear(batches)
		mu.Unlock()
	}
}

// TestKafka_stop stops the process while a pack is on its way: the attempt comes
// to its end, no later than its timeout.
func TestKafka_stop(t *testing.T) {
	checkGoroutines(t)
	fake := startFake(t)
	c := newCluster(t, fake.ListenAddrs())
	topic := c.create("results", 1, usualLimit)
	entered, answer := make(chan struct{}), make(chan struct{})
	fake.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
		close(entered)
		<-answer
		return nil, nil, false
	})
	p := openPlace(t, newProbe(t, store.Budget{}))
	p.deliver("a", 3)
	relay, err := p.box.NewRelay(c.kafkaOf(topic))
	if err != nil {
		t.Fatal(err)
	}
	work := start(t, relay)
	receive(t, "request", entered)
	work.cancel()
	close(answer)
	if err := work.wait(); err != nil {
		t.Fatal(err)
	}
	p.checkKeys()
	if got := len(c.records(topic)); got != 3 {
		t.Errorf("the topic has %d records, want 3", got)
	}
}

// TestNewKafka_extremes has the values that the check of the config lets
// through: the client must take them too, or the process would not start with a
// config that is told to be right.
func TestNewKafka_extremes(t *testing.T) {
	for _, timeout := range []time.Duration{1, time.Millisecond, time.Hour, math.MaxInt64} {
		for _, batch := range []int{1, 1 << 30, math.MaxInt} {
			described := &config.Output{Name: "a", Type: config.OutputKafka, Brokers: []string{"127.0.0.1:1"}, Topic: "t", Batch: batch, Timeout: timeout}
			k, err := newKafka(described, sparse(&logBuffer{}, time.Now))
			if err != nil {
				t.Errorf("timeout %v and batch %d: %v", timeout, batch, err)
				continue
			}
			client, err := kgo.NewClient(k.options...)
			if err != nil {
				t.Errorf("timeout %v and batch %d: %v", timeout, batch, err)
				continue
			}
			client.Close()
		}
	}
}

// sparse is the log of a queue.
func sparse(to *logBuffer, now func() time.Time) *source.SparseLog {
	return source.NewSparseLog(newLog(to), now)
}
