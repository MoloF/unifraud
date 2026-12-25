package model

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/store"
)

// goodAnswer is an answer of the protocol with one score.
const goodAnswer = `{"model_name":"m","outputs":[{"name":"score","shape":[1,1],"datatype":"FP64","data":[0.75]}]}`

// remoteBundle is a bundle of an external model whose service answers 0.75. The
// calibration makes 0.5 of it.
func remoteBundle(t testing.TB, p *Pipeline, version, url string) []byte {
	t.Helper()
	data := bundleOf(t, p, version, config.AlgoGBDT)
	data = edit(t, data, "manifest.algo", config.AlgoRemote)
	data = edit(t, data, "manifest.calibration", object{"kind": "ecdf", "quantiles": []float64{0, 0.75, 0.875}})
	data = edit(t, data, "manifest.selfcheck.vectors", []any{object{"x": []float64{1, 2}, "raw": 0.75, "calibrated": 0.5}})
	return edit(t, data, "model", object{"url": url, "name": "m"})
}

// newService starts a service. A handler that is nil gives goodAnswer.
func newService(t testing.TB, handler http.HandlerFunc) *httptest.Server {
	t.Helper()
	if handler == nil {
		handler = func(w http.ResponseWriter, _ *http.Request) { answer(w, goodAnswer) }
	}
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return server
}

func answer(w http.ResponseWriter, text string) {
	// The client may be gone: that is its business.
	_, _ = io.WriteString(w, text)
}

func TestRemoteScore_request(t *testing.T) {
	type call struct{ method, path, contentType, body string }
	calls := make(chan call, 10)
	server := newService(t, func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		calls <- call{r.Method, r.URL.EscapedPath() + "?" + r.URL.RawQuery, r.Header.Get("Content-Type"), string(body)}
		answer(w, goodAnswer)
	})
	for _, tt := range []struct{ name, base, model, path string }{
		{"a plain address", "", "orders-gbdt", "/v2/models/orders-gbdt/infer?"},
		{"an address with a path", "/gate/a%2Fb/", "m", "/gate/a%2Fb/v2/models/m/infer?"},
		{"an address with a query", "/gate?tenant=7", "m", "/gate/v2/models/m/infer?tenant=7"},
		{"a name with signs", "", "a/b c?", "/v2/models/a%2Fb%20c%3F/infer?"},
		{"a name of dots", "", "..", "/v2/models/../infer?"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			at := &service{URL: server.URL + tt.base, Name: tt.model}
			model, err := newRemote(at, 3, calibration{Kind: calibrationIdentity}, waitLimit, 1)
			if err != nil {
				t.Fatal(err)
			}
			defer model.client.CloseIdleConnections()
			result, err := model.Score(t.Context(), []float64{3, 12, 48.5})
			if err != nil {
				t.Fatal(err)
			}
			if result != (Result{Raw: 0.75, Calibrated: 0.75}) {
				t.Errorf("the result is %+v", result)
			}
			want := call{http.MethodPost, tt.path, "application/json", `{"inputs":[{"name":"features","shape":[1,3],"datatype":"FP64","data":[3,12,48.5]}]}`}
			if got := <-calls; got != want {
				t.Errorf("the request is\n%+v, want\n%+v", got, want)
			}
		})
	}
}

func TestMemberScore_remoteFailures(t *testing.T) {
	outputs := func(first string) string { return `{"outputs":[` + first + `]}` }
	for _, tt := range []struct {
		name, answer string
		status       int
		want         Scored
	}{
		{"a score", goodAnswer, 200, Scored{Result: Result{Raw: 0.75, Calibrated: 0.5}}},
		{"a score of the other type", outputs(`{"datatype":"FP32","data":[0.75]}`), 200, Scored{Result: Result{Raw: 0.75, Calibrated: 0.5}}},
		{"another output of any type", outputs(`{"datatype":"FP64","data":[0.75]},{"datatype":"BYTES","data":["x"]}`), 200, Scored{Result: Result{Raw: 0.75, Calibrated: 0.5}}},
		{"an answer of the longest size", goodAnswer + strings.Repeat(" ", maxAnswer-len(goodAnswer)), 200, Scored{Result: Result{Raw: 0.75, Calibrated: 0.5}}},
		{"an answer that is too long", goodAnswer + strings.Repeat(" ", maxAnswer-len(goodAnswer)+1), 200, Scored{Failure: failureError}},
		{"status 500", goodAnswer, 500, Scored{Failure: failureError}},
		{"status 404", "no such model", 404, Scored{Failure: failureError}},
		{"status 201", goodAnswer, 201, Scored{Failure: failureError}},
		{"nothing", "", 200, Scored{Failure: failureError}},
		{"rubbish", "<html>", 200, Scored{Failure: failureError}},
		{"another object", "{}", 200, Scored{Failure: failureError}},
		{"no outputs", outputs(""), 200, Scored{Failure: failureError}},
		{"no type", outputs(`{"data":[0.75]}`), 200, Scored{Failure: failureError}},
		{"another type", outputs(`{"datatype":"INT64","data":[1]}`), 200, Scored{Failure: failureError}},
		{"no numbers", outputs(`{"datatype":"FP64","data":[]}`), 200, Scored{Failure: failureError}},
		{"two numbers", outputs(`{"datatype":"FP64","data":[0.25,0.75]}`), 200, Scored{Failure: failureError}},
		{"null", outputs(`{"datatype":"FP64","data":[null]}`), 200, Scored{Failure: failureError}},
		{"a string", outputs(`{"datatype":"FP64","data":["0.75"]}`), 200, Scored{Failure: failureError}},
		{"NaN", outputs(`{"datatype":"FP64","data":[NaN]}`), 200, Scored{Failure: failureError}},
		{"a number out of range", outputs(`{"datatype":"FP64","data":[1e999]}`), 200, Scored{Failure: failureError}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var calls atomic.Int64
			good := atomic.Bool{}
			good.Store(true)
			service := newService(t, func(w http.ResponseWriter, _ *http.Request) {
				if good.Load() {
					answer(w, goodAnswer)
					return
				}
				calls.Add(1)
				w.WriteHeader(tt.status)
				answer(w, tt.answer)
			})
			b := newBench(t, usual(t))
			if err := b.upload(remoteBundle(t, b.pipeline(), "v1", service.URL)); err != nil {
				t.Fatal(err)
			}
			good.Store(false)
			if scored := b.models.Set().Members[0].Score(t.Context(), []float64{1, 2}); scored != tt.want {
				t.Errorf("the service gives %+v, want %+v", scored, tt.want)
			}
			if calls.Load() != 1 {
				t.Errorf("the service was called %d times, want 1", calls.Load())
			}
		})
	}
}

func TestMemberScore_remoteTimeout(t *testing.T) {
	const timeout = 50 * time.Millisecond
	for _, tt := range []struct {
		name  string
		stall func(w http.ResponseWriter)
	}{
		{"no answer", func(http.ResponseWriter) {}},
		{"half an answer", func(w http.ResponseWriter) {
			answer(w, goodAnswer[:20])
			if err := http.NewResponseController(w).Flush(); err != nil {
				t.Error(err)
			}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			checkGoroutines(t)
			var calls atomic.Int64
			var slow atomic.Bool
			service := newService(t, func(w http.ResponseWriter, r *http.Request) {
				if !slow.Load() {
					answer(w, goodAnswer)
					return
				}
				calls.Add(1)
				if _, err := io.Copy(io.Discard, r.Body); err != nil {
					t.Error(err)
				}
				tt.stall(w)
				// The client gives up and closes the connection.
				<-r.Context().Done()
			})
			p := usual(t)
			p.Model.Remote.Timeout = waitLimit
			b := newBench(t, p)
			if err := b.upload(remoteBundle(t, &p, "v1", service.URL)); err != nil {
				t.Fatal(err)
			}
			p.Model.Remote.Timeout = timeout
			b.follow(p)
			slow.Store(true)
			began := time.Now()
			if scored := b.models.Set().Members[0].Score(t.Context(), []float64{1, 2}); scored != (Scored{Failure: FailureTimeout}) {
				t.Errorf("a slow service gives %+v, want %s", scored, FailureTimeout)
			}
			if took := time.Since(began); took < timeout || took > waitLimit/2 {
				t.Errorf("the call took %v, want about %v", took, timeout)
			}
			if calls.Load() != 1 {
				t.Errorf("the service was called %d times, want 1", calls.Load())
			}
			// The next vector calls again, and the service may be well by then.
			slow.Store(false)
			p.Model.Remote.Timeout = waitLimit
			b.follow(p)
			if scored := b.models.Set().Members[0].Score(t.Context(), []float64{1, 2}); scored.Failure != "" {
				t.Errorf("a service that is well again gives %+v", scored)
			}
			b.models.Close()
		})
	}
}

// An answer without an end is given up at the limit and not at the timeout: by then it
// would have taken all the memory.
func TestMemberScore_remoteEndlessAnswer(t *testing.T) {
	checkGoroutines(t)
	var endless atomic.Bool
	service := newService(t, func(w http.ResponseWriter, r *http.Request) {
		answer(w, goodAnswer)
		if endless.Load() {
			answer(w, strings.Repeat(" ", 1<<20))
			<-r.Context().Done()
		}
	})
	p := usual(t)
	p.Model.Remote.Timeout = 5 * time.Second
	b := newBench(t, p)
	if err := b.upload(remoteBundle(t, &p, "v1", service.URL)); err != nil {
		t.Fatal(err)
	}
	endless.Store(true)
	if scored := b.models.Set().Members[0].Score(t.Context(), []float64{1, 2}); scored != (Scored{Failure: failureError}) {
		t.Errorf("an endless answer gives %+v, want %s", scored, failureError)
	}
	b.models.Close()
}

// A service that offers HTTP/2 is still called over HTTP/1.1.
func TestRemote_protocol(t *testing.T) {
	protocols := make(chan string, 1)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		protocols <- r.Proto
		answer(w, goodAnswer)
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	t.Cleanup(server.Close)
	model, err := newRemote(&service{URL: server.URL, Name: "m"}, 2, calibration{Kind: calibrationIdentity}, waitLimit, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer model.client.CloseIdleConnections()
	trusted := x509.NewCertPool()
	trusted.AddCert(server.Certificate())
	model.client.Transport.(*http.Transport).TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: trusted}
	if _, err := model.Score(t.Context(), []float64{1, 2}); err != nil {
		t.Fatal(err)
	}
	if protocol := <-protocols; protocol != "HTTP/1.1" {
		t.Errorf("the service is called over %s, want HTTP/1.1", protocol)
	}
}

func TestMemberScore_remoteRedirect(t *testing.T) {
	var strangers atomic.Int64
	other := newService(t, func(w http.ResponseWriter, _ *http.Request) {
		strangers.Add(1)
		answer(w, goodAnswer)
	})
	var moved atomic.Int64
	service := newService(t, func(w http.ResponseWriter, r *http.Request) {
		if status := moved.Load(); status != 0 {
			http.Redirect(w, r, other.URL, int(status))
			return
		}
		answer(w, goodAnswer)
	})
	b := newBench(t, usual(t))
	if err := b.upload(remoteBundle(t, b.pipeline(), "v1", service.URL)); err != nil {
		t.Fatal(err)
	}
	for _, status := range []int64{302, 303, 307, 308} {
		moved.Store(status)
		if scored := b.models.Set().Members[0].Score(t.Context(), []float64{1, 2}); scored != (Scored{Failure: failureError}) {
			t.Errorf("a redirect %d gives %+v, want %s", status, scored, failureError)
		}
	}
	if strangers.Load() != 0 {
		t.Errorf("the other service has got %d vectors", strangers.Load())
	}
}

// connections counts the connections of a service.
type connections struct {
	opened, open atomic.Int64
}

func (c *connections) watch(_ net.Conn, state http.ConnState) {
	switch state {
	case http.StateNew:
		c.opened.Add(1)
		c.open.Add(1)
	case http.StateClosed, http.StateHijacked:
		c.open.Add(-1)
	}
}

func newWatchedService(t testing.TB) (*httptest.Server, *connections) {
	t.Helper()
	counted := &connections{}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		answer(w, goodAnswer)
	}))
	server.Config.ConnState = counted.watch
	server.Start()
	t.Cleanup(server.Close)
	return server, counted
}

// waitFor waits until a condition holds and fails the test when it does not in
// waitLimit.
func waitFor(t testing.TB, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(waitLimit)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatalf("no %s in %v", what, waitLimit)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestRemote_connections(t *testing.T) {
	checkGoroutines(t)
	service, counted := newWatchedService(t)
	p := usual(t)
	p.Model.Remote.Timeout = waitLimit
	p.Model.MaxChallengers = 0
	b := newBench(t, p)
	if err := b.upload(remoteBundle(t, &p, "v1", service.URL)); err != nil {
		t.Fatal(err)
	}
	score := func() {
		member := &b.models.Set().Members[0]
		var workers sync.WaitGroup
		for range 8 {
			workers.Go(func() {
				for range 200 {
					if scored := member.Score(t.Context(), []float64{1, 2}); scored.Failure != "" {
						t.Errorf("the service gives %+v", scored)
						return
					}
				}
			})
		}
		workers.Wait()
	}
	// The client may dial while another worker gives its connection back, so there are a
	// few more than workers. Without the reuse there are hundreds.
	const most = 40
	score()
	if opened := counted.opened.Load(); opened > most {
		t.Errorf("8 workers opened %d connections for 1600 calls, want %d at most", opened, most)
	}

	// Another timeout is not another model: the connections stay.
	p.Model.Remote.Timeout = waitLimit / 2
	b.follow(p)
	score()
	if opened := counted.opened.Load(); opened > most {
		t.Errorf("%d connections are opened after a change of the timeout, want %d at most", opened, most)
	}

	// The model of the place leaves with its connections.
	if err := b.upload(bundleOf(t, &p, "v2", config.AlgoGBDT)); err != nil {
		t.Fatal(err)
	}
	if err := b.promote("v2"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "end of the connections", func() bool { return counted.open.Load() == 0 })
	// Back from the archive the service is asked again, by the check and by the events.
	if err := b.promote("v1"); err != nil {
		t.Fatal(err)
	}
	if counted.open.Load() == 0 {
		t.Error("the promotion of an archived version made no call")
	}
	score()
	p.Model.Algo = config.AlgoNone
	b.follow(p)
	b.checkMembers()
	waitFor(t, "end of the connections", func() bool { return counted.open.Load() == 0 })
}

// A version that gets no place leaves no connection either.
func TestRemote_connectionsOfTheRefused(t *testing.T) {
	checkGoroutines(t)
	service, counted := newWatchedService(t)
	p := usual(t)
	p.Model.Remote.Timeout = waitLimit
	p.Model.MaxChallengers = 0
	b := newBench(t, p)
	if err := b.upload(bundleOf(t, &p, "v1", config.AlgoGBDT)); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name string
		do   func() error
		want string
	}{
		{"a wrong score", func() error {
			return b.upload(edit(t, remoteBundle(t, &p, "v2", service.URL), "manifest.selfcheck.vectors.0.raw", 0.7))
		}, "selfcheck: vector 0: raw 0.75, want 0.7"},
		{"refused in the loop", func() error {
			candidate, err := b.models.Check(t.Context(), remoteBundle(t, &p, "v3", service.URL))
			if err != nil {
				return err
			}
			next := p
			next.SchemaHash = hashB
			b.follow(next)
			defer b.follow(p)
			b.finish(Pass{Status: StatusSkipped, Reason: "to have something written"})
			change, err := b.models.Finish(store.NewBatch(), Pass{Status: StatusDone}, candidate)
			if err != nil {
				return err
			}
			return errors.New(change.registry.LastTrain.Reason)
		}, "other features"},
		{"into the archive at once", func() error { return b.upload(remoteBundle(t, &p, "v4", service.URL)) }, "<nil>"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			opened := counted.opened.Load()
			if err := tt.do(); !strings.Contains(fmt.Sprint(err), tt.want) {
				t.Errorf("the error is %v, want %q", err, tt.want)
			}
			if counted.opened.Load() == opened {
				t.Error("the service was not called")
			}
			waitFor(t, "end of the connections", func() bool { return counted.open.Load() == 0 })
		})
	}
	b.checkRoles("v1:champion", "v4:archived")
}

// told is the transport of a client that tells when the connections are let go of.
type told struct {
	http.RoundTripper
	closed atomic.Int64
}

func (c *told) CloseIdleConnections() {
	c.closed.Add(1)
	c.RoundTripper.(*http.Transport).CloseIdleConnections()
}

// The version whose turn it is with a change is an external one. When the change is not
// made, its connections are let go of; when it is, they stay until the version goes.
func TestRemote_connectionsOfTheNext(t *testing.T) {
	for _, tt := range []struct {
		name    string
		prepare func(m *Models) (*Candidate, error)
		put     func(m *Models, writes *store.Batch, candidate *Candidate) (*Change, error)
		want    []string
	}{
		{"archive", func(m *Models) (*Candidate, error) { return m.Leaver(t.Context(), "v4") }, func(m *Models, writes *store.Batch, candidate *Candidate) (*Change, error) {
			return m.Archive(writes, candidate)
		}, []string{"v1:champion", "v3:challenger"}},
		{"promotion", func(m *Models) (*Candidate, error) { return m.Candidate(t.Context(), "v4") }, func(m *Models, writes *store.Batch, candidate *Candidate) (*Change, error) {
			return m.Promote(writes, candidate)
		}, []string{"v4:champion", "v3:challenger"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			checkGoroutines(t)
			service, counted := newWatchedService(t)
			b := lowered(t, func(p *Pipeline, version string) []byte { return remoteBundle(t, p, version, service.URL) })
			prepare := func() (*Candidate, *told) {
				t.Helper()
				candidate, err := tt.prepare(b.models)
				if err != nil {
					t.Fatal(err)
				}
				next := candidate.others["v3"].scorer
				if next == nil || len(candidate.others) != 1 {
					t.Fatalf("the change brings %+v, want v3", candidate.others)
				}
				transport := &told{RoundTripper: next.client().Transport}
				next.client().Transport = transport
				return candidate, transport
			}
			// The one who asked is gone, or the storage has refused the batch.
			set := b.models.Set()
			candidate, transport := prepare()
			if _, err := tt.put(b.models, store.NewBatch(), candidate); err != nil {
				t.Fatal(err)
			}
			candidate.Close()
			if closed := transport.closed.Load(); closed != 1 || b.models.Set() != set {
				t.Errorf("the connections of a change that is not made are let go of %d times, the set is another one: %t", closed, b.models.Set() != set)
			}
			// The ones that go on working keep theirs.
			for i := range set.Members {
				if scored := set.Members[i].Score(t.Context(), []float64{1, 2}); scored.Failure != "" {
					t.Errorf("%s gives %+v", set.Members[i].Version, scored)
				}
			}

			candidate, transport = prepare()
			if err := b.commit(func(writes *store.Batch) (*Change, error) { return tt.put(b.models, writes, candidate) }); err != nil {
				t.Fatal(err)
			}
			b.checkMembers(tt.want...)
			if scored := b.models.Set().Members[1].Score(t.Context(), []float64{1, 2}); scored.Failure != "" || transport.closed.Load() != 0 {
				t.Errorf("the next version gives %+v, its connections are let go of %d times", scored, transport.closed.Load())
			}
			b.models.Close()
			if transport.closed.Load() == 0 {
				t.Error("the connections stay after the version is gone")
			}
			waitFor(t, "end of the connections", func() bool { return counted.open.Load() == 0 })
		})
	}
}

// The version whose turn it is cannot be read. The candidate that was ready by then is
// let go of: nobody else has it.
func TestRemote_connectionsWithoutTheNext(t *testing.T) {
	service := newService(t, func(w http.ResponseWriter, _ *http.Request) { answer(w, goodAnswer) })
	b := lowered(t, func(p *Pipeline, version string) []byte { return remoteBundle(t, p, version, service.URL) })
	candidate, err := b.models.Check(t.Context(), remoteBundle(t, b.pipeline(), "v5", service.URL))
	if err != nil {
		t.Fatal(err)
	}
	transport := &told{RoundTripper: candidate.scorer.client().Transport}
	candidate.scorer.client().Transport = transport
	next := b.models.registry.clone()
	if _, refused := next.retire("v4", &b.pipeline().Model, b.models.now()); refused != nil {
		t.Fatal(refused)
	}
	b.models.options.Store = &failing{Store: b.store, broken: true, under: "mb/"}
	if got, err := b.models.withOthers(t.Context(), candidate, next); got != nil || !errors.Is(err, store.ErrGet) {
		t.Errorf("the change gets %v, %v, want the failure of the storage", got, err)
	}
	if closed := transport.closed.Load(); closed != 1 {
		t.Errorf("the connections of the candidate are let go of %d times", closed)
	}
}

// There may be a login and a password in the address. The errors of net/http cite it
// whole.
func TestRemote_addressIsNotTold(t *testing.T) {
	closed := httptest.NewServer(nil)
	closed.Close()
	stalled := newService(t, func(_ http.ResponseWriter, r *http.Request) {
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			t.Error(err)
		}
		<-r.Context().Done()
	})
	failing := newService(t, func(w http.ResponseWriter, r *http.Request) { http.Error(w, r.Host, 500) })
	cut := newService(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "1000")
		answer(w, "{")
	})
	redirecting := newService(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Location", "http://%zz")
		w.WriteHeader(302)
	})
	withLogin := func(address string) string { return strings.Replace(address, "http://", "http://alice:sesame@", 1) }
	for _, tt := range []struct{ name, url, want string }{
		{"nobody listens", withLogin(closed.URL), "the service is not reached"},
		{"no answer in time", withLogin(stalled.URL), "no answer within the timeout"},
		{"status 500", withLogin(failing.URL), "the service answered 500"},
		{"an answer that breaks off", withLogin(cut.URL), "the answer broke off"},
		{"a redirect to nowhere", withLogin(redirecting.URL), "the service "},
		{"no such host", "http://alice:sesame@host.invalid", "the service is not reached"},
		{"TLS where there is none", strings.Replace(withLogin(failing.URL), "http:", "https:", 1), "the service is not reached"},
		{"not an address", "http://alice:sesame@host:port/%zz", "model.url: is not a URL"},
		{"another scheme", "ftp://alice:sesame@host.invalid", "model.url: the scheme"},
		{"no host", "http://alice:sesame@", "model.url: has no host"},
		{"no address", "", "model.url: is required"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			b := newBench(t, usual(t))
			data := remoteBundle(t, b.pipeline(), "v1", tt.url)
			err := b.upload(data)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("the error is %v, want it to hold %q", err, tt.want)
			}
			// The same bundle in the storage: a start tells about it in the log.
			registry := &Registry{Versions: []Version{{Version: "v1", Algo: config.AlgoRemote, Role: RoleArchived, SchemaHash: hashA, RegisteredAt: start, ArchivedAt: start}}}
			b.apply(func(writes *store.Batch) error {
				writes.Put(bundleKey("user-orders", "v1"), data)
				return putRegistry(writes, "user-orders", registry)
			})
			b.open(*b.pipeline())
			promoted := b.promote("v1")
			if promoted == nil {
				t.Error("the version was promoted")
			}
			registry.Versions[0].Role, registry.Versions[0].ArchivedAt = RoleChallenger, time.Time{}
			b.apply(func(writes *store.Batch) error { return putRegistry(writes, "user-orders", registry) })
			b.open(*b.pipeline())
			loadError := b.models.Set().Members[0].LoadError
			host := strings.TrimPrefix(strings.TrimPrefix(tt.url, "http://alice:sesame@"), "https://alice:sesame@")
			for where, text := range map[string]string{"upload": err.Error(), "promotion": fmt.Sprint(promoted), "log": b.log.text(), "reason": loadError} {
				for _, secret := range []string{"alice", "sesame", host} {
					if secret != "" && strings.Contains(text, secret) {
						t.Errorf("%s tells %q: %s", where, secret, text)
					}
				}
			}
		})
	}
}

// At a start and at a new config the service is not called: it may be down for a while.
func TestOpen_remoteIsNotCalled(t *testing.T) {
	checkGoroutines(t)
	service, counted := newWatchedService(t)
	p := usual(t)
	b := newBench(t, p)
	if err := b.upload(remoteBundle(t, &p, "v1", service.URL)); err != nil {
		t.Fatal(err)
	}
	b.models.Close()
	opened := counted.opened.Load()
	b.open(p)
	b.checkMembers("v1:champion")
	b.follow(p)
	if counted.opened.Load() != opened {
		t.Error("the service was called")
	}
	b.models.Close()
}

func TestScoreOf_errorsDoNotCite(t *testing.T) {
	for _, text := range []string{`{"outputs":"unlucky"}`, `{"outputs":[{"datatype":"unlucky","data":[1]}]}`, `unlucky`, `{"outputs":[{"data":["unlucky"]}]}`} {
		if _, err := scoreOf([]byte(text)); err == nil || strings.Contains(err.Error(), "unlucky") || !json.Valid([]byte(`"`+err.Error()+`"`)) {
			t.Errorf("%s: the error is %v", text, err)
		}
	}
}
