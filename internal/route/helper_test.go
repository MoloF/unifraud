package route

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/event"
)

// recordTime is the time of the records of the tests, in a zone that is not
// UTC: the events must be in UTC all the same.
var recordTime = time.Date(2026, 3, 3, 12, 15, 1, 250_000_000, time.FixedZone("", 3*60*60))

// maxResults is engine.max_batch by default.
const maxResults = 2000

// newSet reads the text of the routes section through the loader of the
// config, with its check, and compiles it.
func newSet(t testing.TB, maxResults int, routes string) *Set {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	text := "sources:\n  - {name: main, type: kafka, brokers: [localhost:9092], group: test, topics: [t]}\nroutes:\n" + routes
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	loaded, _, err := config.Load(path, func(string) (string, bool) { return "", false })
	if err != nil {
		t.Fatalf("load config: %v\n%s", err, routes)
	}
	set, err := New(loaded.Routes, maxResults)
	if err != nil {
		t.Fatalf("compile routes: %v", err)
	}
	return set
}

// recordOf is a record of the topic t of the source main.
func recordOf(body string) event.Record {
	return event.Record{Source: "main", Topic: "t", Partition: 3, Offset: 1207, Value: []byte(body), Time: recordTime}
}

// eventsOf returns the events of a result that must hold nothing else.
func eventsOf(t testing.TB, result Result) []event.Event {
	t.Helper()
	if result.Outcome != Processed {
		t.Fatalf("outcome %d, error %v", result.Outcome, result.Err)
	}
	var events []event.Event
	for _, item := range result.Items {
		if item.Event == nil || item.Label != nil {
			t.Fatalf("an item is not an event: %+v", item)
		}
		events = append(events, *item.Event)
	}
	return events
}
