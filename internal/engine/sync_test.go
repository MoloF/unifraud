package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/output"
	"github.com/MoloF/unifraud/internal/store"
)

// syncReply is the answer of the intake to a request with sync=1.
type syncReply struct {
	Records   int                `json:"records"`
	Events    int                `json:"events"`
	Labels    int                `json:"labels"`
	Skipped   int                `json:"skipped"`
	DLQ       int                `json:"dlq"`
	Decisions []*output.Decision `json:"decisions"`
	Omitted   int                `json:"decisions_omitted"`
}

func serve(t *testing.T, e *Engine) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.Handle("POST /api/v1/ingest/{topic}", e.Ingest())
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return server
}

// post sends the records of a request and returns the status and the body of
// the answer.
func post(server *httptest.Server, target, body string) (int, string, error) {
	answer, err := server.Client().Post(server.URL+"/api/v1/ingest/"+target, "application/x-ndjson", strings.NewReader(body))
	if err != nil {
		return 0, "", err
	}
	defer answer.Body.Close()
	text, err := io.ReadAll(answer.Body)
	return answer.StatusCode, string(text), err
}

// TestEngine_syncDecisions sends records over HTTP to two pipelines and looks
// at the answer: it comes after the storage has everything, with the decisions
// of both pipelines and of every level.
func TestEngine_syncDecisions(t *testing.T) {
	checkGoroutines(t)
	storage := newProbe(newMemory(t, store.Budget{}))
	held := newGate(storage)
	defer held.lift()
	r := run(t, newEngine(t, loadConfig(t, ordersConfig(4, 100)), storage, nil))
	server := serve(t, r.engine)

	order := func(number int, state string, amount int) string {
		return fmt.Sprintf(`{"kind": "order", "id": "o%d", "at": "2026-03-14T09:%02d:00Z", "state": %q, "user": "u1", "amount": %d, "shop": "north"}`+"\n", number, number, state, amount)
	}
	type answer struct {
		status int
		body   string
		err    error
	}
	answers := make(chan answer, 1)
	// The second record is out of score_on of the first pipeline.
	body := order(1, "created", 50) + order(2, "paid", 120) + order(3, "created", 60) + order(4, "created", 3) + `{"kind": "mark", "user": "u1"}` + "\n" + `{"kind": "order"}` + "\n" + `{}`
	go func() {
		status, text, err := post(server, "t?sync=1", body)
		answers <- answer{status, text, err}
	}()
	receive(t, "batch in the storage", held.held)
	select {
	case a := <-answers:
		t.Fatalf("the answer %d %s came before the records are written", a.status, a.body)
	case <-time.After(50 * time.Millisecond):
	}
	if stored := scan(t, storage, nil); len(stored) != 0 {
		t.Fatalf("the storage has %d keys before the write", len(stored))
	}
	held.release <- struct{}{}
	a := receive(t, "answer", answers)
	if a.err != nil || a.status != http.StatusOK {
		t.Fatalf("answer %d %s, error %v", a.status, a.body, a.err)
	}
	var reply syncReply
	if err := json.Unmarshal([]byte(a.body), &reply); err != nil {
		t.Fatalf("decode %s: %v", a.body, err)
	}
	if reply.Records != 7 || reply.Events != 4 || reply.Labels != 1 || reply.Skipped != 1 || reply.DLQ != 1 || reply.Omitted != 0 {
		t.Errorf("counters of the answer %+v", reply)
	}
	var got []string
	for _, d := range reply.Decisions {
		got = append(got, fmt.Sprintf("%s %s %s %s", d.EventID, d.Pipeline, d.RawLevel, d.Level))
	}
	want := []string{
		"o1 user-orders none none", "o1 shop-orders none none",
		"o2 shop-orders none none",
		"o3 user-orders none none", "o3 shop-orders flag flag",
		// The amount is under the condition of the second pipeline.
		"o4 user-orders flag flag",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("decisions\n%s, want\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}

	stored := 0
	for _, d := range reply.Decisions {
		saved, found, err := ReadDecision(context.Background(), storage, d.Pipeline, d.ID)
		if err != nil {
			t.Fatal(err)
		}
		if found != (d.RawLevel != event.LevelNone) {
			t.Errorf("the decision on %s of the raw level %s is stored: %t", d.EventID, d.RawLevel, found)
		}
		if !found {
			continue
		}
		stored++
		if saved.ID != d.ID || saved.EventID != d.EventID {
			t.Errorf("the storage has %+v, the answer %+v", saved, d)
		}
		index := scan(t, storage, store.KeyPrefix(store.PrefixDecisionIndex, d.Pipeline, d.Key))
		if _, ok := index["de/"+d.Pipeline+"/"+d.Key+"/"+d.ID]; !ok {
			t.Errorf("the index of %s does not have the decision %s: %v", d.Key, d.ID, index)
		}
	}
	if stored != 2 {
		t.Errorf("%d decisions are stored, want 2", stored)
	}
	// The event that gives no decision has changed the feature.
	last := reply.Decisions[len(reply.Decisions)-1]
	if got := last.Features["amount_24h"]; got != 50+120+60+3 {
		t.Errorf("amount_24h is %v, want 233: the event out of score_on is not in it", got)
	}
	if got := last.Features["orders_1h"]; got != 3 {
		t.Errorf("orders_1h is %v, want 3", got)
	}

	// Without sync the answer has no decisions.
	storage.mu.Lock()
	storage.before = nil
	storage.mu.Unlock()
	if status, text, err := post(server, "t", order(5, "created", 50)); err != nil || status != http.StatusOK || text != `{"records":1,"events":1,"labels":0,"skipped":0,"dlq":0}`+"\n" {
		t.Errorf("answer without sync %d %s, error %v", status, text, err)
	}
	r.stop()
	if status, text, err := post(server, "t", order(6, "created", 50)); err != nil || status != http.StatusServiceUnavailable {
		t.Errorf("answer after the stop %d %s, error %v; want 503", status, text, err)
	}
}

// TestEngine_syncOmitted asks for the decisions on more events than an answer
// takes: the records are written, and the answer tells how many decisions are
// not in it.
func TestEngine_syncOmitted(t *testing.T) {
	checkGoroutines(t)
	storage := newMemory(t, store.Budget{})
	r := run(t, newEngine(t, loadConfig(t, `engine: {max_batch: 100, workers: 4}
routes:
  - name: lines
    topics: [t]
    foreach: body.lines
    event: {type: orders.line, entity: {type: user, id: =body.user}}
pipelines:
  - name: user-orders
    entity_type: user
    model: {train: {every: 0}}
`), storage, nil))
	server := serve(t, r.engine)
	// The ID of the entity takes 60 kB, and a
	// decision has it twice, as the entity and as the key.
	record := fmt.Sprintf(`{"user": %q, "lines": [%s1]}`, strings.Repeat("u", 60_000), strings.Repeat("1,", 99))
	status, text, err := post(server, "t?sync=1", strings.Repeat(record+"\n", 4))
	if err != nil || status != http.StatusOK {
		t.Fatalf("answer %d, error %v", status, err)
	}
	var reply syncReply
	if err := json.Unmarshal([]byte(text), &reply); err != nil {
		t.Fatal(err)
	}
	if reply.Records != 4 || reply.Events != 400 || reply.Omitted == 0 || len(reply.Decisions)+reply.Omitted != 400 {
		t.Errorf("%d records, %d events, %d decisions, %d omitted; want 4, 400 and 400 together", reply.Records, reply.Events, len(reply.Decisions), reply.Omitted)
	}
	if len(text) > 32<<20+1000 {
		t.Errorf("the answer has %d bytes", len(text))
	}
	r.stop()
}

// TestEngine_syncOmittedCost has a request whose decisions are many times what an
// answer takes: the ones over it are counted and not made.
func TestEngine_syncOmittedCost(t *testing.T) {
	const records, lines, idSize = 12, 1000, 60_000
	r := run(t, newEngine(t, loadConfig(t, `engine: {max_batch: 1000, workers: 2}
routes:
  - {name: lines, topics: [t], foreach: body.lines, event: {type: orders.line, entity: {type: user, id: =body.user}}}
pipelines:
  - {name: user-orders, model: {train: {every: 0, reservoir: 0}}, entity_type: user}
`), newMemory(t, store.Budget{}), nil))
	server := serve(t, r.engine)
	record := fmt.Sprintf(`{"user": %q, "lines": [%s1]}`+"\n", strings.Repeat("u", idSize), strings.Repeat("1,", lines-1))
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	status, text, err := post(server, "t?sync=1", strings.Repeat(record, records))
	runtime.ReadMemStats(&after)
	if err != nil || status != http.StatusOK {
		t.Fatalf("answer %d, error %v", status, err)
	}
	var reply syncReply
	if err := json.Unmarshal([]byte(text), &reply); err != nil {
		t.Fatal(err)
	}
	if reply.Omitted < records*lines*9/10 || len(reply.Decisions)+reply.Omitted != records*lines {
		t.Fatalf("%d decisions and %d omitted, want %d together and most of them omitted", len(reply.Decisions), reply.Omitted, records*lines)
	}
	r.stop()
	// A decision has the ID twice. The answer itself is copied several times on
	// its way to the client of the test, and still that is far below half of all
	// the decisions.
	made, limit := after.TotalAlloc-before.TotalAlloc, uint64(records*lines*2*idSize/2)
	if made > limit {
		t.Errorf("the request took %d MB of memory in all, want at most %d: the omitted decisions are made too", made>>20, limit>>20)
	}
}

// TestEngine_syncStorageFails has a batch of the HTTP intake that is not
// written: the sender learns it, and the loop ends all the same. The intake
// itself reports no error, unlike a source of a topic.
func TestEngine_syncStorageFails(t *testing.T) {
	checkGoroutines(t)
	broken := errors.New("disk is full")
	storage := newProbe(newMemory(t, store.Budget{}))
	storage.before = func(int, *store.Batch) error { return broken }
	r := run(t, newEngine(t, loadConfig(t, oneConfig("", `{}`)), storage, nil))
	status, body, err := post(serve(t, r.engine), "t?sync=1", orderBody(1, "1"))
	if err != nil || status != http.StatusServiceUnavailable {
		t.Errorf("answer %d %s, error %v; want 503", status, body, err)
	}
	if err := r.wait(); !errors.Is(err, broken) {
		t.Errorf("Run returned %v, want the error of the storage", err)
	}
}
