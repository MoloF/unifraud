package state

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/store"
)

// start is a moment on the border of an hour and of a day.
var start = time.Date(2026, 3, 2, 0, 0, 0, 0, time.UTC)

// everyFeature has one feature of each aggregation, with short and long
// windows.
const everyFeature = `      - {name: count_10m, agg: count, window: 10m}
      - {name: count_all, agg: count, window: all}
      - {name: sum_24h, agg: sum, value: e.amount, window: 24h}
      - {name: avg_1h, agg: avg, value: e.amount, window: 1h}
      - {name: min_1h, agg: min, value: e.amount, window: 1h}
      - {name: max_1h, agg: max, value: e.amount, window: 1h}
      - {name: stddev_1h, agg: stddev, value: e.amount, window: 1h}
      - {name: shops_1h, agg: distinct, value: e.shop, window: 1h}
      - {name: mix_1h, agg: entropy, value: e.shop, window: 1h}
      - {name: interval_1h, agg: interval_mean, on: [orders.paid], window: 1h}
      - {name: rhythm_10m, agg: interval_cv, window: 10m}
      - {name: last_amount, agg: last, value: e.amount}
      - {name: amount, agg: value, value: e.amount}
      - {name: idle, agg: since_last, on: [orders.paid]}
      - {name: age, agg: age}
      - {name: ratio, expr: "div(f.sum_24h, f.count_all)"}
`

// newPipeline reads a pipeline of users through the loader of the config.
// keys are more lines of the pipeline.
func newPipeline(t testing.TB, keys, features string) *Pipeline {
	t.Helper()
	text := "  - name: user-orders\n    entity_type: user\n" + keys
	if features != "" {
		text += "    features:\n" + features
	}
	return loadPipeline(t, text)
}

// loadPipeline reads the only pipeline of a config; text is its item in the
// list.
func loadPipeline(t testing.TB, text string) *Pipeline {
	t.Helper()
	text = "pipelines:\n" + text
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	loaded, _, err := config.Load(path, func(string) (string, bool) { return "", false })
	if err != nil {
		t.Fatalf("load config: %v\n%s", err, text)
	}
	pipeline, err := NewPipeline(&loaded.Pipelines[0])
	if err != nil {
		t.Fatalf("new pipeline: %v", err)
	}
	return pipeline
}

func newMemory(t testing.TB) *store.Memory {
	t.Helper()
	memory := store.NewMemory(store.Budget{}, func() time.Time { return start })
	t.Cleanup(func() {
		if err := memory.Close(); err != nil {
			t.Errorf("close the storage: %v", err)
		}
	})
	return memory
}

func newDisk(t testing.TB) *store.Badger {
	t.Helper()
	disk, err := store.OpenBadger(store.BadgerOptions{Path: t.TempDir(), MemtableMB: 8, BlockCacheMB: 8, Log: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatalf("open the storage: %v", err)
	}
	t.Cleanup(func() {
		if err := disk.Close(); err != nil {
			t.Errorf("close the storage: %v", err)
		}
	})
	return disk
}

// order is an event of the type orders.created with the ID "e<number>".
func order(number int, after time.Duration, attrs map[string]any) event.Event {
	return event.Event{
		ID:     fmt.Sprintf("e%d", number),
		Time:   start.Add(after),
		Type:   "orders.created",
		Entity: event.Entity{Type: "user", ID: "u1"},
		Attrs:  attrs,
		Route:  "orders",
	}
}

// writer applies events to a cache of one shard and commits every one.
type writer struct {
	t     testing.TB
	store store.Store
	cache *Cache
}

func newWriter(t testing.TB, to store.Store, pipeline *Pipeline) *writer {
	return &writer{t: t, store: to, cache: NewCache(pipeline, to, 1, 10)}
}

func (w *writer) apply(ev event.Event) Applied {
	w.t.Helper()
	applied, err := w.cache.Shard(0).Apply(context.Background(), ev.Entity.ID, &ev)
	if err != nil {
		w.t.Fatalf("apply %s: %v", ev.ID, err)
	}
	if applied.Repeated {
		return applied
	}
	batch := store.NewBatch()
	batch.Put(applied.StoreKey, applied.Value)
	if err := w.store.Apply(context.Background(), batch); err != nil {
		w.t.Fatalf("commit %s: %v", ev.ID, err)
	}
	w.cache.Committed()
	return applied
}
