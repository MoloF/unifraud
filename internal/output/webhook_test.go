package output

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/store"
)

const secretOfTests = "demo-secret"

// call is a request a receiver has got.
type call struct {
	method string
	path   string
	header http.Header
	body   string
}

// site is a receiver of webhooks on the loopback.
type site struct {
	*httptest.Server
	mu    sync.Mutex
	calls []call
	// opened and closed count the connections.
	opened, closed int
}

// newSite starts a receiver. answer writes the answer to the request with a
// number from 1; without it the answer is 200.
func newSite(t testing.TB, answer func(n int, w http.ResponseWriter, r *http.Request)) *site {
	t.Helper()
	s := &site{}
	s.Server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read a request: %v", err)
		}
		s.mu.Lock()
		s.calls = append(s.calls, call{r.Method, r.URL.String(), r.Header.Clone(), string(body)})
		n := len(s.calls)
		s.mu.Unlock()
		if answer != nil {
			answer(n, w, r)
		}
	}))
	s.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		s.mu.Lock()
		defer s.mu.Unlock()
		switch state {
		case http.StateNew:
			s.opened++
		case http.StateClosed, http.StateHijacked:
			s.closed++
		}
	}
	s.Start()
	t.Cleanup(s.Close)
	return s
}

func (s *site) got() []call {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]call(nil), s.calls...)
}

func (s *site) connections() (opened, closed int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.opened, s.closed
}

// webhookOf returns a described output of the type webhook.
func webhookOf(address string) *config.Output {
	return &config.Output{
		Name: "a", Type: config.OutputWebhook, URL: address, Secret: secretOfTests,
		Batch: 10, Timeout: waitLimit, Retry: config.Retry{Min: time.Second, Max: 5 * time.Minute, Jitter: 0.2},
	}
}

// pack returns messages with the numbers 1 to count.
func pack(count int) []Message {
	messages := make([]Message, count)
	for i := range messages {
		messages[i] = Message{Number: uint64(i + 1), ID: idOf(i + 1), Entity: "u-42", Body: []byte(bodyOf(i + 1))}
	}
	return messages
}

// signedBy checks a signature as a receiver would, over the bytes it has got.
func signedBy(t testing.TB, secret string, c call) (at string) {
	t.Helper()
	header := c.header.Get("X-Unifraud-Signature")
	var ok bool
	rest, sum, found := strings.Cut(header, ",v1=")
	if at, ok = strings.CutPrefix(rest, "t="); !ok || !found {
		t.Fatalf("the signature is %q", header)
	}
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = io.WriteString(mac, at+"."+c.body)
	if want := hex.EncodeToString(mac.Sum(nil)); sum != want {
		t.Fatalf("the signature is %s, want %s", sum, want)
	}
	return at
}

func TestWebhook_signature(t *testing.T) {
	// The vector of the spec.
	const want = "t=1773482531,v1=184b0582da0c49295ac49695632cbe700c4e2bf1b229aa3b6e5e0541ee9dc733"
	if got := signature(secretOfTests, 1773482531, []byte(`{"id":"0195"}`)); got != want {
		t.Errorf("the signature is %s, want %s", got, want)
	}

	receiver := newSite(t, func(n int, w http.ResponseWriter, _ *http.Request) {
		if n == 1 {
			w.WriteHeader(http.StatusInternalServerError)
		}
	})
	p := openPlace(t, newProbe(t, store.Budget{}))
	p.deliver("a", 1)
	relay, err := p.box.NewRelay(webhookOf(receiver.URL + "/hook?token=1"))
	if err != nil {
		t.Fatal(err)
	}
	relay.wait = func(context.Context, time.Duration) bool {
		p.clock.add(2 * time.Second)
		return true
	}
	first := p.clock.Now().Unix()
	work := start(t, relay)
	waitFor(t, "delivery", func() bool { return p.depth("a") == 0 })
	work.stop()
	calls := receiver.got()
	if len(calls) != 2 {
		t.Fatalf("the receiver has got %d requests, want 2", len(calls))
	}
	for i, c := range calls {
		if c.method != http.MethodPost || c.path != "/hook?token=1" || c.header.Get("Content-Type") != "application/json" {
			t.Errorf("request %d is %s %s with %v", i, c.method, c.path, c.header)
		}
		if c.body != bodyOf(1) || c.header.Get("Idempotency-Key") != idOf(1) {
			t.Errorf("request %d has the key %q and the body %s", i, c.header.Get("Idempotency-Key"), c.body)
		}
		if at, want := signedBy(t, secretOfTests, c), fmt.Sprint(first+int64(2*i)); at != want {
			t.Errorf("request %d is signed at %s, want %s", i, at, want)
		}
	}

	unsigned := webhookOf(receiver.URL)
	unsigned.Secret = ""
	hook := newWebhook(unsigned, time.Now)
	defer hook.close()
	if n, err := hook.send(context.Background(), pack(1)); n != 1 || err != nil {
		t.Fatalf("%d messages are delivered, error %v", n, err)
	}
	if header, found := receiver.got()[2].header["X-Unifraud-Signature"]; found {
		t.Errorf("without a secret the signature is %v", header)
	}
}

// broken drops the connection of a request without an answer.
func broken(t testing.TB, w http.ResponseWriter) {
	connection, _, err := w.(http.Hijacker).Hijack()
	if err != nil {
		t.Error(err)
		return
	}
	_ = connection.Close()
}

// TestWebhook_failures has the answers that do not acknowledge a message. The
// text for the log names the cause and never the address.
func TestWebhook_failures(t *testing.T) {
	elsewhere := newSite(t, nil)
	status := func(status int) func(http.ResponseWriter, *http.Request) {
		return func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(status) }
	}
	silent := func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }
	for name, test := range map[string]struct {
		answer  func(w http.ResponseWriter, r *http.Request)
		timeout time.Duration
		want    string
	}{
		"500": {status(500), waitLimit, "the receiver answered 500"},
		"404": {status(404), waitLimit, "the receiver answered 404"},
		"302": {func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, elsewhere.URL, http.StatusFound)
		}, waitLimit, "the receiver answered 302"},
		"307": {func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, elsewhere.URL, http.StatusTemporaryRedirect)
		}, waitLimit, "the receiver answered 307"},
		"302 to nowhere": {func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Location", "http://[secret")
			w.WriteHeader(http.StatusFound)
		}, waitLimit, "the exchange with the receiver is broken"},
		"broken connection": {func(w http.ResponseWriter, _ *http.Request) { broken(t, w) }, waitLimit, "the connection is closed before the answer"},
		"not HTTP": {func(w http.ResponseWriter, _ *http.Request) {
			connection, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			_, _ = io.WriteString(connection, "secret words\r\n\r\n")
			_ = connection.Close()
		}, waitLimit, "the exchange with the receiver is broken"},
		"silence": {silent, 50 * time.Millisecond, "no answer within the timeout"},
	} {
		t.Run(name, func(t *testing.T) {
			// The second message fails, so the first one is delivered and the
			// third one is not sent.
			receiver := newSite(t, func(n int, w http.ResponseWriter, r *http.Request) {
				if n >= 2 {
					test.answer(w, r)
				}
			})
			described := webhookOf(receiver.URL + "/secret-path?token=secret-token")
			described.Timeout = test.timeout
			hook := newWebhook(described, time.Now)
			defer hook.close()
			n, err := hook.send(context.Background(), pack(3))
			if n != 1 || err == nil || err.Error() != test.want {
				t.Fatalf("%d messages are delivered, error %v, want 1 and %q", n, err, test.want)
			}
			// The client of Go repeats a request by itself when a connection that
			// has served one before is closed.
			for i, c := range receiver.got() {
				if want := idOf(min(i+1, 2)); c.header.Get("Idempotency-Key") != want {
					t.Errorf("request %d has message %s, want %s", i, c.header.Get("Idempotency-Key"), want)
				}
			}
		})
	}
	if got := elsewhere.got(); len(got) != 0 {
		t.Errorf("a redirect is followed: %v", got)
	}
}

// TestWebhook_reasons has the errors that need a network or a certificate, and
// checks that none of their text comes through.
func TestWebhook_reasons(t *testing.T) {
	inURL := func(err error) error {
		return &url.Error{Op: "Post", URL: "https://secret.example/token", Err: err}
	}
	for _, test := range []struct {
		err  error
		want string
	}{
		{&net.OpError{Op: "dial", Err: &net.DNSError{Err: "no such host", Name: "secret.example", IsNotFound: true}}, "the host is not found"},
		{&net.OpError{Op: "dial", Addr: &net.TCPAddr{Port: 1}, Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}, "connection refused"},
		{&net.OpError{Op: "read", Err: os.NewSyscallError("read", syscall.ECONNRESET)}, "connection reset by peer"},
		{&tls.CertificateVerificationError{Err: x509.UnknownAuthorityError{}}, "the certificate of the receiver is not accepted: x509.UnknownAuthorityError"},
		{&tls.CertificateVerificationError{Err: x509.HostnameError{Host: "secret.example", Certificate: &x509.Certificate{}}},
			"the certificate of the receiver is not accepted: x509.HostnameError"},
		{tls.RecordHeaderError{Msg: "secret"}, "the receiver does not speak TLS"},
		{http.ErrSchemeMismatch, "the receiver does not speak TLS"},
		{context.DeadlineExceeded, "no answer within the timeout"},
		{io.ErrUnexpectedEOF, "the connection is closed before the answer"},
		{errors.New("secret"), "the exchange with the receiver is broken"},
	} {
		if got := whyNoAnswer(inURL(test.err)); got != test.want {
			t.Errorf("%T gives %q, want %q", test.err, got, test.want)
		}
	}
}

// TestWebhook_unreachable asks real connections of the loopback: nobody listens,
// or the one who does is not trusted.
func TestWebhook_unreachable(t *testing.T) {
	gone := httptest.NewServer(http.NotFoundHandler())
	gone.Close()
	untrusted := httptest.NewUnstartedServer(http.NotFoundHandler())
	untrusted.Config.ErrorLog = discardLog()
	untrusted.StartTLS()
	defer untrusted.Close()
	plain := httptest.NewServer(http.NotFoundHandler())
	defer plain.Close()
	for name, test := range map[string]struct{ address, want string }{
		"nobody":    {gone.URL, "connection refused"},
		"untrusted": {untrusted.URL, "the certificate of the receiver is not accepted: "},
		"plain":     {strings.Replace(plain.URL, "http:", "https:", 1), "the receiver does not speak TLS"},
	} {
		t.Run(name, func(t *testing.T) {
			hook := newWebhook(webhookOf(test.address), time.Now)
			defer hook.close()
			n, err := hook.send(context.Background(), pack(2))
			if n != 0 || err == nil || !strings.HasPrefix(err.Error(), test.want) || strings.Contains(err.Error(), "127.0.0.1") {
				t.Errorf("%d messages are delivered, error %v, want %q", n, err, test.want)
			}
		})
	}
}

// passage is a way to a receiver, such as a balancer or a router, that can forget
// the connections it has: what comes over them gets lost, and nobody is told.
type passage struct {
	net.Listener
	mu   sync.Mutex
	dead *atomic.Bool
}

// newPassage opens a way to the receiver at an address.
func newPassage(t *testing.T, to string) *passage {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &passage{Listener: listener, dead: &atomic.Bool{}}
	var serving sync.WaitGroup
	serving.Go(func() {
		for {
			from, err := listener.Accept()
			if err != nil {
				return
			}
			onward, err := new(net.Dialer).DialContext(context.Background(), "tcp", to)
			if err != nil {
				_ = from.Close()
				continue
			}
			p.mu.Lock()
			dead := p.dead
			p.mu.Unlock()
			for _, side := range [][2]net.Conn{{onward, from}, {from, onward}} {
				serving.Go(func() {
					_, _ = io.Copy(&line{Conn: side[0], dead: dead}, side[1])
					_ = side[0].Close()
					_ = side[1].Close()
				})
			}
		}
	})
	t.Cleanup(func() {
		_ = listener.Close()
		serving.Wait()
	})
	return p
}

// forget loses the connections that are open. New ones work.
func (p *passage) forget() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.dead.Store(true)
	p.dead = &atomic.Bool{}
}

// TestWebhook_deadConnection has a connection that dies without a word between
// two messages. One attempt is lost with it, and the next one goes over another
// connection, also when the receiver offers HTTP/2, where requests would share
// the dead one for as long as it is not closed.
func TestWebhook_deadConnection(t *testing.T) {
	for name, http2 := range map[string]bool{"HTTP/1.1": false, "HTTP/2 on offer": true} {
		t.Run(name, func(t *testing.T) {
			checkGoroutines(t)
			var got atomic.Int64
			receiver := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { got.Add(1) }))
			receiver.EnableHTTP2 = http2
			receiver.StartTLS()
			t.Cleanup(receiver.Close)
			way := newPassage(t, receiver.Listener.Addr().String())
			hook := newWebhook(webhookOf("https://"+way.Addr().String()), time.Now)
			t.Cleanup(hook.close)
			transport := hook.client.Transport.(*http.Transport)
			if transport.TLSClientConfig == nil {
				transport.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
			}
			transport.TLSClientConfig.RootCAs = x509.NewCertPool()
			transport.TLSClientConfig.RootCAs.AddCert(receiver.Certificate())

			if n, err := hook.send(context.Background(), pack(2)); n != 2 || err != nil {
				t.Fatalf("%d messages are delivered, error %v, want 2", n, err)
			}
			way.forget()
			hook.timeout = 200 * time.Millisecond
			if n, err := hook.send(context.Background(), pack(1)); n != 0 || err == nil {
				t.Fatalf("%d messages are delivered over a dead connection, error %v", n, err)
			}
			hook.timeout = 5 * time.Second
			if n, err := hook.send(context.Background(), pack(1)); n != 1 || err != nil {
				t.Errorf("%d messages are delivered by the next attempt, error %v, want 1", n, err)
			}
			if got := got.Load(); got != 3 {
				t.Errorf("the receiver has got %d requests, want 3", got)
			}
		})
	}
}

// TestWebhook_answerBody has a 2xx whose body is long, breaks or never comes to
// its end. The message is delivered by then.
func TestWebhook_answerBody(t *testing.T) {
	for name, test := range map[string]struct {
		answer  func(w http.ResponseWriter, r *http.Request)
		timeout time.Duration
		// opened is how many connections three messages take.
		opened int
	}{
		"empty": {func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }, waitLimit, 1},
		"short": {func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusAccepted)
			_, _ = io.WriteString(w, "taken")
		}, waitLimit, 1},
		"longer than what is read": {func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write(make([]byte, 4<<20))
		}, waitLimit, 3},
		"broken": {func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Length", "100")
			_, _ = io.WriteString(w, "a part")
			_ = http.NewResponseController(w).Flush()
			broken(t, w)
		}, waitLimit, 3},
		"without end": {func(w http.ResponseWriter, r *http.Request) {
			_ = http.NewResponseController(w).Flush()
			<-r.Context().Done()
		}, 50 * time.Millisecond, 3},
	} {
		t.Run(name, func(t *testing.T) {
			receiver := newSite(t, func(_ int, w http.ResponseWriter, r *http.Request) { test.answer(w, r) })
			described := webhookOf(receiver.URL)
			described.Timeout = test.timeout
			hook := newWebhook(described, time.Now)
			if n, err := hook.send(context.Background(), pack(3)); n != 3 || err != nil {
				t.Fatalf("%d messages are delivered, error %v, want 3", n, err)
			}
			if opened, _ := receiver.connections(); opened != test.opened {
				t.Errorf("%d connections are opened, want %d", opened, test.opened)
			}
			// The connections go with the output.
			hook.close()
			waitFor(t, "end of the connections", func() bool {
				opened, closed := receiver.connections()
				return opened == closed
			})
		})
	}
}

// TestWebhook_stop stops the process while the first message of three is on its
// way: it comes to its end, and the next one is not begun.
func TestWebhook_stop(t *testing.T) {
	entered, answer := make(chan struct{}), make(chan struct{})
	receiver := newSite(t, func(n int, _ http.ResponseWriter, _ *http.Request) {
		if n == 1 {
			close(entered)
			<-answer
		}
	})
	p := openPlace(t, newProbe(t, store.Budget{}))
	p.deliver("a", 3)
	relay, err := p.box.NewRelay(webhookOf(receiver.URL))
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
	if got := len(receiver.got()); got != 1 {
		t.Errorf("the receiver has got %d requests, want 1", got)
	}
	p.checkKeys(keysOf("a", 2, 3)...)
}
