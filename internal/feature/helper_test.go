package feature

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/event"
)

// start is a moment on the border of an hour and of a day.
var start = time.Date(2026, 3, 2, 0, 0, 0, 0, time.UTC)

// loadPipeline reads the text of the pipelines section through the loader of
// the config, with its defaults and its check, and returns the first
// pipeline.
func loadPipeline(t testing.TB, pipelines string) *config.Pipeline {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("pipelines:\n"+pipelines), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	loaded, _, err := config.Load(path, func(string) (string, bool) { return "", false })
	if err != nil {
		t.Fatalf("load config: %v\n%s", err, pipelines)
	}
	return &loaded.Pipelines[0]
}

// withFeatures is a pipeline with the given lines of features.
func withFeatures(features string) string {
	return "  - name: user-orders\n    entity_type: user\n    features:\n" + features
}

// counter applies events to the states of one key and holds what the caller
// of a Run holds: the states and the latest time.
type counter struct {
	t      testing.TB
	set    *Set
	run    *Run
	states []State
	last   time.Time
}

func newCounter(t testing.TB, features string) *counter {
	t.Helper()
	set, err := Compile(loadPipeline(t, withFeatures(features)))
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	return &counter{t: t, set: set, run: set.NewRun(), states: make([]State, len(set.States()))}
}

func (c *counter) apply(ev event.Event) []float64 {
	if c.last.IsZero() || ev.Time.After(c.last) {
		c.last = ev.Time
	}
	return c.run.Apply(c.states, &ev, c.last)
}

// at is an event of the type orders.created some time after start.
func at(after time.Duration, attrs map[string]any) event.Event {
	return event.Event{
		ID:     "1",
		Time:   start.Add(after),
		Type:   "orders.created",
		Entity: event.Entity{Type: "user", ID: "u1"},
		Attrs:  attrs,
		Route:  "orders",
	}
}

func amount(value any) map[string]any {
	return map[string]any{"amount": value}
}
