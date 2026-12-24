package source

import (
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"maps"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/store"
)

// password must never get into the log or into an error.
const password = "hunter2-notable"

func TestKafka_sasl(t *testing.T) {
	for _, mechanism := range []string{"plain", "scram-sha-256", "scram-sha-512"} {
		t.Run(mechanism, func(t *testing.T) {
			checkGoroutines(t)
			c, topic := newClosedCluster(t, mechanism)
			want := c.produce(topic, 0, 3)
			s := newSetup(t, c, "    topics: ["+topic+"]\n    sasl: {mechanism: "+mechanism+", username: engine, password: "+password+"}", routesOfTests)
			r := s.run()
			s.handler.waitOnce(want)
			r.stop()
			if strings.Contains(s.log.String(), password) {
				t.Errorf("the log holds the password:\n%s", s.log)
			}
		})
	}
}

// TestKafka_saslRefused logs in with a wrong password: the source stays at work
// and the log tells why nothing is read.
func TestKafka_saslRefused(t *testing.T) {
	tests := []struct {
		name string
		// answers tells whether the broker answers with an error before it
		// hangs up, as Kafka does.
		answers bool
		cause   string
	}{
		{"the broker answers", true, "SASL_AUTHENTICATION_FAILED"},
		{"the broker hangs up", false, "EOF"},
	}
	for _, tt := range tests {
		for _, mechanism := range []string{"plain", "scram-sha-256", "scram-sha-512"} {
			t.Run(tt.name+", "+mechanism, func(t *testing.T) {
				checkGoroutines(t)
				c, topic := newClosedCluster(t, mechanism)
				c.produce(topic, 0, 3)
				if tt.answers {
					c.fake.ControlKey(int16(kmsg.SASLAuthenticate), func(request kmsg.Request) (kmsg.Response, error, bool) {
						c.fake.KeepControl()
						response := request.ResponseKind().(*kmsg.SASLAuthenticateResponse)
						response.ErrorCode = kerr.SaslAuthenticationFailed.Code
						return response, nil, true
					})
				}
				wrong := "wrong-" + password
				s := newSetup(t, c, "    topics: ["+topic+"]\n    dlq_topic: copies\n    sasl: {mechanism: "+mechanism+", username: engine, password: "+wrong+"}", routesOfTests)
				s.options = quick
				r := s.run()
				waitFor(t, "cause in the log", func() bool {
					lines := s.log.lines("no connection to a broker")
					return len(lines) > 0 && strings.Contains(lines[0], tt.cause)
				})
				select {
				case <-r.done:
					t.Errorf("the source ended with %v", r.err)
				default:
				}
				r.stop()
				if got := s.handler.count(); got != 0 {
					t.Errorf("%d records are read without a login", got)
				}
				if strings.Contains(s.log.String(), wrong) {
					t.Errorf("the log holds the password:\n%s", s.log)
				}
			})
		}
	}
}

// newClosedCluster starts a broker that lets in the user "engine" with one
// mechanism, and makes a topic on it.
func newClosedCluster(t *testing.T, mechanism string) (*cluster, string) {
	t.Helper()
	fake := startFake(t, kfake.EnableSASL(), kfake.Superuser(strings.ToUpper(mechanism), "engine", password))
	login, err := saslMechanism(&config.SASL{Mechanism: mechanism, Username: "engine", Password: password})
	if err != nil {
		t.Fatal(err)
	}
	c := newCluster(t, fake.ListenAddrs(), kgo.SASL(login))
	c.fake = fake
	return c, c.create("orders")
}

func TestSASLMechanism_unknown(t *testing.T) {
	_, err := saslMechanism(&config.SASL{Mechanism: "gssapi", Password: password})
	if err == nil || strings.Contains(err.Error(), password) {
		t.Errorf("error %v", err)
	}
}

// TestKafka_tls reads from a broker whose certificate is signed by the root of
// testdata/ca.pem.
func TestKafka_tls(t *testing.T) {
	const caFile = "testdata/ca.pem"
	checkGoroutines(t)
	root, key := rootOfTests(t)
	inFile, err := os.ReadFile(caFile)
	if err != nil {
		t.Fatal(err)
	}
	if want := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: root.Raw}); string(inFile) != string(want) {
		t.Fatalf("%s is not the root of the tests, which is\n%s", caFile, want)
	}
	fake := startFake(t, kfake.TLS(&tls.Config{Certificates: []tls.Certificate{certificateOf(t, root, key)}, MinVersion: tls.VersionTLS12}))
	trust, err := trustOf(&config.TLS{Enabled: true, CAFile: caFile})
	if err != nil {
		t.Fatal(err)
	}
	c := newCluster(t, fake.ListenAddrs(), kgo.DialTLSConfig(trust))
	topic := c.create("orders")
	want := c.produce(topic, 0, 3)

	t.Run("root of the file", func(t *testing.T) {
		s := newSetup(t, c, "    topics: ["+topic+"]\n    tls: {enabled: true, ca_file: "+caFile+"}", routesOfTests)
		r := s.run()
		s.handler.waitOnce(want)
		r.stop()
	})
	// A block with the file alone turns TLS on.
	t.Run("the file alone", func(t *testing.T) {
		s := newSetup(t, c, "    topics: ["+topic+"]\n    tls: {ca_file: "+caFile+"}", routesOfTests)
		r := s.run()
		s.handler.waitOnce(want)
		r.stop()
	})
	// The roots of the system do not have it.
	t.Run("roots of the system", func(t *testing.T) {
		s := newSetup(t, c, "    topics: ["+topic+"]\n    tls: {enabled: true}", routesOfTests)
		s.options = quick
		r := s.run()
		waitFor(t, "cause in the log", func() bool { return strings.Contains(s.log.String(), "certificate") })
		r.stop()
		if got := s.handler.count(); got != 0 {
			t.Errorf("%d records are read from a broker that is not trusted", got)
		}
	})
}

// TestKafka_saslOverTLS has a broker that asks for both.
func TestKafka_saslOverTLS(t *testing.T) {
	const caFile, mechanism = "testdata/ca.pem", "scram-sha-512"
	checkGoroutines(t)
	root, key := rootOfTests(t)
	fake := startFake(t,
		kfake.TLS(&tls.Config{Certificates: []tls.Certificate{certificateOf(t, root, key)}, MinVersion: tls.VersionTLS12}),
		kfake.EnableSASL(), kfake.Superuser(strings.ToUpper(mechanism), "engine", password))
	trust, err := trustOf(&config.TLS{Enabled: true, CAFile: caFile})
	if err != nil {
		t.Fatal(err)
	}
	login, err := saslMechanism(&config.SASL{Mechanism: mechanism, Username: "engine", Password: password})
	if err != nil {
		t.Fatal(err)
	}
	c := newCluster(t, fake.ListenAddrs(), kgo.DialTLSConfig(trust), kgo.SASL(login))
	topic := c.create("orders")
	want := c.produce(topic, 0, 3)
	s := newSetup(t, c, "    topics: ["+topic+"]\n    tls: {ca_file: "+caFile+"}\n    sasl: {mechanism: "+mechanism+", username: engine, password: "+password+"}", routesOfTests)
	r := s.run()
	s.handler.waitOnce(want)
	r.stop()
}

// rootOfTests makes the root certificate of the tests. Its key comes from a
// constant, so the certificate is the same in every run and no key lies in the
// repository.
func rootOfTests(t *testing.T) (*x509.Certificate, ed25519.PrivateKey) {
	t.Helper()
	key := ed25519.NewKeyFromSeed([]byte("the root of the tests, 32 bytes."))
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "unifraud test root"},
		NotBefore:             time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		NotAfter:              time.Date(2126, 1, 1, 0, 0, 0, 0, time.UTC),
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	return signed(t, template, template, key.Public(), key), key
}

// certificateOf makes the certificate of a broker on this machine.
func certificateOf(t *testing.T, root *x509.Certificate, key ed25519.PrivateKey) tls.Certificate {
	t.Helper()
	public, private, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "broker"},
		NotBefore:    root.NotBefore,
		NotAfter:     root.NotAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
		DNSNames:     []string{"localhost"},
	}
	return tls.Certificate{Certificate: [][]byte{signed(t, template, root, public, key).Raw}, PrivateKey: private}
}

func signed(t *testing.T, template, parent *x509.Certificate, public any, key ed25519.PrivateKey) *x509.Certificate {
	t.Helper()
	raw, err := x509.CreateCertificate(nil, template, parent, public, key)
	if err != nil {
		t.Fatalf("make a certificate: %v", err)
	}
	certificate, err := x509.ParseCertificate(raw)
	if err != nil {
		t.Fatalf("parse a certificate: %v", err)
	}
	return certificate
}

func TestNewKafka_error(t *testing.T) {
	dir := t.TempDir()
	noCertificate := filepath.Join(dir, "empty.pem")
	if err := os.WriteFile(noCertificate, []byte("nothing"), 0o600); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name   string
		change func(*config.Source)
		want   []string
	}{
		{"no file", func(s *config.Source) { s.TLS = &config.TLS{Enabled: true, CAFile: filepath.Join(dir, "none.pem")} }, []string{"source main: tls.ca_file: ", "none.pem"}},
		{"no certificate in the file", func(s *config.Source) { s.TLS = &config.TLS{Enabled: true, CAFile: noCertificate} }, []string{"source main: tls.ca_file: ", "no certificate"}},
		{"mechanism", func(s *config.Source) {
			s.SASL = &config.SASL{Mechanism: "gssapi", Username: "u", Password: password}
		}, []string{"source main: sasl.mechanism: "}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			source := &config.Source{Name: "main", Brokers: []string{"127.0.0.1:1"}, Group: "g"}
			tt.change(source)
			_, err := NewKafka(source, []string{"t"}, Options{Store: newMemory(t), MaxBatch: 1, Log: newLog(&logBuffer{}), Now: time.Now})
			if err == nil {
				t.Fatal("no error")
			}
			for _, part := range tt.want {
				if !strings.Contains(err.Error(), part) {
					t.Errorf("error %q does not hold %q", err, part)
				}
			}
			if strings.Contains(err.Error(), password) {
				t.Errorf("the error holds the password: %v", err)
			}
		})
	}
}

// TestNewKafka_tlsOff checks that a block with enabled: false neither turns TLS
// on nor reads its file.
func TestNewKafka_tlsOff(t *testing.T) {
	options, err := connection(&config.Source{Brokers: []string{"127.0.0.1:1"}, TLS: &config.TLS{CAFile: "none.pem"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	client, err := kgo.NewClient(options...)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if trust, _ := client.OptValue(kgo.DialTLSConfig).(*tls.Config); trust != nil {
		t.Error("the client has a config of TLS")
	}
}

// TestKafka_subscription looks at what a source reads: the topics of its
// config, or those of the routes that take its records.
func TestKafka_subscription(t *testing.T) {
	const event = "    event: {type: seen, entity: {type: user, id: =body.id}}\n"
	tests := []struct {
		name   string
		source string
		routes string
		// topics are made before the start, later ones after it.
		topics, later []string
		want          []string
	}{
		{
			name:   "topics of the source",
			source: "    topics: [%aa, %bb]\n",
			routes: "  - name: every\n    topics: [\"*\"]\n" + event,
			topics: []string{"aa", "bb", "cc"}, want: []string{"aa", "bb"},
		},
		{
			name: "topics of the routes",
			routes: "  - name: any\n    topics: [%aa]\n" + event +
				"  - name: own\n    source: main\n    topics: [%aa, %bb]\n" + event +
				"  - name: foreign\n    source: http\n    topics: [%cc]\n" + event,
			topics: []string{"aa", "bb", "cc"}, want: []string{"aa", "bb"},
		},
		{
			name:   "pattern",
			source: "    topics: [\"%shop.*\", %one]\n",
			routes: "  - name: every\n    topics: [\"*\"]\n" + event,
			// A dot of a topic is a dot, and a pattern takes the whole name.
			topics: []string{"shop.a", "shopXa", "one", "one-more", "a-shop.a"},
			later:  []string{"shop.b", "shopXb"},
			want:   []string{"shop.a", "one", "shop.b"},
		},
		{
			name:   "pattern of the routes",
			routes: "  - name: some\n    topics: [\"%shop.*.paid\"]\n" + event,
			topics: []string{"shop.a.paid", "shop.a.sent"},
			later:  []string{"shop.b.c.paid"},
			want:   []string{"shop.a.paid", "shop.b.c.paid"},
		},
		{
			name:   "topic that is not there yet",
			source: "    topics: [%aa, %bb]\n",
			routes: "  - name: every\n    topics: [\"*\"]\n" + event,
			topics: []string{"aa"}, later: []string{"bb"}, want: []string{"aa", "bb"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			checkGoroutines(t)
			c := newFakeCluster(t)
			named := func(text string) string { return strings.ReplaceAll(text, "%", c.prefix) }
			s := newSetup(t, c, named(tt.source), "routes:\n"+named(tt.routes))
			s.options = quick
			want := make(map[string]bool)
			for _, topic := range tt.want {
				want[c.prefix+topic] = true
			}
			var names []string
			produce := func(topics []string) {
				for _, topic := range topics {
					written := c.produce(c.create(topic), 0, 1)
					if want[c.prefix+topic] {
						names = append(names, written...)
					}
				}
			}
			produce(tt.topics)
			r := s.run()
			s.handler.waitOnce(names)
			produce(tt.later)
			s.handler.waitOnce(names)
			r.stop()
			s.handler.once(names)
		})
	}
}

func TestSubscription(t *testing.T) {
	tests := []struct {
		topics []string
		want   []string
		regex  bool
	}{
		{topics: []string{"shop.orders", "b"}, want: []string{"b", "shop.orders"}},
		{topics: []string{"shop.*", "a+b"}, want: []string{`^a\+b$`, `^shop\..*$`}, regex: true},
		{topics: []string{"*"}, want: []string{`^.*$`}, regex: true},
		{topics: []string{"*.a*b"}, want: []string{`^.*\.a.*b$`}, regex: true},
	}
	for _, tt := range tests {
		t.Run(strings.Join(tt.topics, ","), func(t *testing.T) {
			client, err := kgo.NewClient(subscription(tt.topics)...)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			topics, _ := client.OptValue(kgo.ConsumeTopics).(map[string]*regexp.Regexp)
			got := slices.Sorted(maps.Keys(topics))
			if regex := client.OptValue(kgo.ConsumeRegex); !reflect.DeepEqual(got, tt.want) || regex != tt.regex {
				t.Errorf("got %q, regular expressions %v, want %q, %v", got, regex, tt.want, tt.regex)
			}
		})
	}
}

// TestKafka_brokerDown starts the source without a broker, brings the broker up
// and then restarts it: the source gets over both by itself.
func TestKafka_brokerDown(t *testing.T) {
	checkGoroutines(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	port, err := strconv.Atoi(address[strings.LastIndex(address, ":")+1:])
	if err != nil {
		t.Fatal(err)
	}
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}

	data := t.TempDir()
	start := func() (*kfake.Cluster, *cluster) {
		fake := startFake(t, kfake.Ports(port), kfake.DataDir(data))
		return fake, newCluster(t, fake.ListenAddrs())
	}
	const topic = "orders"
	s := newSetup(t, newCluster(t, []string{address}), "    topics: ["+topic+"]", routesOfTests)
	s.options = quick
	r := s.run()
	waitFor(t, "cause in the log", func() bool { return strings.Contains(s.log.String(), "refused") })

	fake, c := start()
	c.createTopic(topic)
	want := c.produce(topic, 0, 3)
	s.handler.waitOnce(want)

	fake.Close()
	waitFor(t, "loss of the broker in the log", func() bool { return len(s.log.lines("reading failed"))+len(s.log.lines("kafka client")) > 0 })
	_, c = start()
	want = append(want, c.produce(topic, 3, 3)...)
	s.handler.waitOnce(want)
	select {
	case <-r.done:
		t.Fatalf("the source ended with %v", r.err)
	default:
	}
	r.stop()
	s.handler.once(want)
	if got := r.source.Counts().OffsetResets; got != 0 {
		t.Errorf("%d resets, want none", got)
	}
	for _, line := range strings.Split(s.log.String(), "\n") {
		if message, _, _ := strings.Cut(line, `","`); message != "" && len(s.log.lines(message)) > 20 {
			t.Errorf("the log is filled with %s", line)
			break
		}
	}
}

// TestKafka_silentBroker has a broker that stops answering before the source is
// stopped.
func TestKafka_silentBroker(t *testing.T) {
	checkGoroutines(t)
	c := newFakeCluster(t)
	topic := c.create("orders")
	names := c.produce(topic, 0, 10)
	s := newSetup(t, c, "    topics: ["+topic+"]", routesOfTests)
	source := s.open()
	source.closeTimeout = time.Second
	r := run(t, source, s.handler)
	s.handler.waitOnce(names)
	var silent atomic.Bool
	silent.Store(true)
	defer silent.Store(false)
	c.fake.ControlKey(-1, func(kmsg.Request) (kmsg.Response, error, bool) {
		c.fake.KeepControl()
		return nil, nil, silent.Load()
	})
	stopped := time.Now()
	r.stop()
	// The client gives its connections one more second to end.
	if took := time.Since(stopped); took > source.closeTimeout+4*time.Second {
		t.Errorf("the stop took %v, the limit is %v", took, source.closeTimeout)
	}
	if got := s.log.lines("did not close in time"); len(got) != 1 {
		t.Errorf("lines of the log: %v", got)
	}
}

// TestKafka_brokenPosition has a position the source cannot read: to go on
// without it would lose records or give them twice.
func TestKafka_brokenPosition(t *testing.T) {
	checkGoroutines(t)
	c := newFakeCluster(t)
	topic := c.create("orders")
	c.produce(topic, 0, 3)
	s := newSetup(t, c, "    topics: ["+topic+"]", routesOfTests)
	writes := store.NewBatch()
	writes.Put(positionKey("main", topic, 1), []byte("broken"))
	if err := s.store.Apply(context.Background(), writes); err != nil {
		t.Fatal(err)
	}
	err := s.run().wait()
	if err == nil || !strings.Contains(err.Error(), "source main: ") || !strings.Contains(err.Error(), topic) {
		t.Errorf("the source returned %v, want an error that names it and the topic", err)
	}
	if got := s.handler.count(); got != 0 {
		t.Errorf("%d records are read", got)
	}
}
