package source

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/event"
)

// TestIngest_decisions sends requests with and without sync=1 into common
// batches: each gets the decisions on its own records, in their order, and one
// that did not ask gets none.
func TestIngest_decisions(t *testing.T) {
	checkGoroutines(t)
	n := newIntake(t, newMemory(t), 20*time.Millisecond, "engine: {max_batch: 3}\n")
	n.handler.decide = func(record event.Record) [][]byte {
		// The signs of HTML come back as they are.
		first := fmt.Sprintf(`{"on":%s,"text":"1 < 2 && 3 > 2"}`, record.Value)
		return [][]byte{[]byte(first), []byte(`{"on":null}`)}
	}
	n.run()
	var wait sync.WaitGroup
	for client := range 6 {
		wait.Go(func() {
			// Seven records take three batches or more.
			var body, want strings.Builder
			for i := range 7 {
				id := fmt.Sprintf(`{"id":"%d-%d"}`, client, i)
				body.WriteString(id + "\n")
				if i > 0 {
					want.WriteString(",")
				}
				want.WriteString(`{"on":` + id + `,"text":"1 < 2 && 3 > 2"},{"on":null}`)
			}
			counters := `{"records":7,"events":7,"labels":0,"skipped":0,"dlq":0`
			target, expected := "t", counters+"}"
			if client%2 == 0 {
				target, expected = "t?sync=1", counters+`,"decisions":[`+want.String()+`],"decisions_omitted":0}`
			}
			if status, answer := n.post(target, strings.NewReader(body.String()), "Content-Type", ndjson); status != http.StatusOK || answer != expected {
				t.Errorf("client %d got %d\n%s\nwant\n%s", client, status, answer, expected)
			}
		})
	}
	wait.Wait()
}

// TestIngest_decisionsOverLimit asks for more decisions than an answer takes,
// from several batches: the answer holds the first ones and tells how many are
// not there. The records are written all the same. It is one answer whether the
// handler makes the decisions there is no room for or only counts them.
func TestIngest_decisionsOverLimit(t *testing.T) {
	for name, sparing := range map[string]bool{"all are made": false, "only those that have room": true} {
		t.Run(name, func(t *testing.T) { testDecisionsOverLimit(t, sparing) })
	}
}

func testDecisionsOverLimit(t *testing.T, sparing bool) {
	checkGoroutines(t)
	n := newIntake(t, newMemory(t), 0, "engine: {max_batch: 2}\n")
	megabyte := []byte(`"` + strings.Repeat("a", 1<<20-2) + `"`)
	// Five records give 50 decisions of a megabyte, and each a small one after
	// them, which does not come past a dropped one.
	n.handler.decide = func(event.Record) [][]byte {
		var decisions [][]byte
		for range 10 {
			decisions = append(decisions, megabyte)
		}
		return append(decisions, []byte(`7`))
	}
	n.handler.sparing = sparing
	n.run()
	status, answer := n.post("t?sync=1", strings.NewReader(strings.Repeat("{\"id\": 1}\n", 5)), "Content-Type", ndjson)
	if status != http.StatusOK {
		t.Fatalf("answer %d", status)
	}
	var reply struct {
		Records   int               `json:"records"`
		Decisions []json.RawMessage `json:"decisions"`
		Omitted   int               `json:"decisions_omitted"`
	}
	if err := json.Unmarshal([]byte(answer), &reply); err != nil {
		t.Fatalf("decode the answer: %v", err)
	}
	size := 0
	for _, decision := range reply.Decisions {
		size += len(decision)
	}
	// Three records whole are 30 MiB and three bytes, and the fourth gives one
	// megabyte more.
	if reply.Records != 5 || len(reply.Decisions) != 34 || reply.Omitted != 55-34 || size > maxDecisions {
		t.Errorf("%d records, %d decisions of %d bytes, %d omitted; want 5, 34 and 21", reply.Records, len(reply.Decisions), size, reply.Omitted)
	}
	if got := savedPosition(t, n.handler.store, "http", "t", -1); got != 5 {
		t.Errorf("position %d, want 5", got)
	}
}
