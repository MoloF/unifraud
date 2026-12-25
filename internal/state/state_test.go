package state

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/store"
)

func TestKeyOf(t *testing.T) {
	byEntity := newPipeline(t, "", "")
	byLink := newPipeline(t, "    key: links.device\n", "")
	cases := []struct {
		name     string
		pipeline *Pipeline
		links    map[string]string
		key      string
		ok       bool
	}{
		{"entity", byEntity, nil, "u1", true},
		{"link", byLink, map[string]string{"device": "d/1", "address": "a"}, "d/1", true},
		{"no such link", byLink, map[string]string{"address": "a"}, "", false},
		{"empty link", byLink, map[string]string{"device": ""}, "", false},
		{"no links", byLink, nil, "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ev := order(1, 0, nil)
			ev.Links = tc.links
			if key, ok := tc.pipeline.KeyOf(&ev); key != tc.key || ok != tc.ok {
				t.Errorf("KeyOf = %q, %t; want %q, %t", key, ok, tc.key, tc.ok)
			}
		})
	}
	if got := string(byLink.StoreKey("d/1")); got != "s/user-orders/links.device/d%2F1" {
		t.Errorf("StoreKey = %q, want s/user-orders/links.device/d%%2F1", got)
	}
}

func TestStoreKey(t *testing.T) {
	cases := []struct {
		name string
		// pipeline is the item of the config.
		pipeline string
		key      string
		want     string
	}{
		{"entity", "  - {name: payments, entity_type: account, key: entity}\n", "acc-1842", "s/payments/entity/acc-1842"},
		{"field left out", "  - {name: payments, entity_type: account}\n", "acc-1842", "s/payments/entity/acc-1842"},
		{"link", "  - {name: shared-devices, key: links.device}\n", "web/7f3a", "s/shared-devices/links.device/web%2F7f3a"},
		{"slash in the name of the link", "  - {name: shared-devices, key: links.a/b}\n", "c", "s/shared-devices/links.a%2Fb/c"},
		{"the same slash in the key", "  - {name: shared-devices, key: links.a}\n", "b/c", "s/shared-devices/links.a/b%2Fc"},
		{"percent in the name of the link", "  - {name: shared-devices, key: links.a%2Fb}\n", "c", "s/shared-devices/links.a%252Fb/c"},
		{"percent in the key", "  - {name: shared-devices, key: links.a}\n", "b%2Fc", "s/shared-devices/links.a/b%252Fc"},
		{"link with the name of the field", "  - {name: shared-devices, key: links.entity}\n", "c", "s/shared-devices/links.entity/c"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := string(loadPipeline(t, tc.pipeline).StoreKey(tc.key)); got != tc.want {
				t.Errorf("StoreKey = %q, want %q", got, tc.want)
			}
		})
	}
}

// Different pipelines, field keys and keys never share a place, and the walk
// over one field key of a pipeline meets the keys of that field key alone.
func TestStoreKey_isUnique(t *testing.T) {
	names := []string{"p", "p2", "links", "entity", "p-2f"}
	fields := []string{"entity", "links.entity", "links.a", "links.a/b", "links.a%2Fb", "links.a%252Fb", "links.a%", "links./", "links.%", "links.a/links.a"}
	keys := []string{"a", "b", "a/b", "/b", "b/", "/", "//", "%", "%2F", "%2f", "%25", "%252F", "a%2Fb", "entity", "links.a", "links.a/b", "b/entity/a"}
	type place struct{ name, field, key string }
	places := make(map[string]place)
	for _, name := range names {
		for _, field := range fields {
			pipeline := loadPipeline(t, fmt.Sprintf("  - {name: %s, entity_type: user, key: %q}\n", name, field))
			for _, key := range keys {
				storeKey, now := string(pipeline.StoreKey(key)), place{name, field, key}
				if former, taken := places[storeKey]; taken {
					t.Errorf("%+v and %+v share the key %q", former, now, storeKey)
				}
				places[storeKey] = now
			}
		}
	}
	for _, name := range names {
		for _, field := range fields {
			walk, met := string(store.KeyPrefix(store.PrefixState, name, field)), 0
			for storeKey, at := range places {
				if !strings.HasPrefix(storeKey, walk) {
					continue
				}
				met++
				if at.name != name || at.field != field {
					t.Errorf("the walk over %q meets %+v", walk, at)
				}
			}
			if met != len(keys) {
				t.Errorf("the walk over %q meets %d keys, want %d", walk, met, len(keys))
			}
		}
	}
}

func TestApply_parts(t *testing.T) {
	w := newWriter(t, newMemory(t), newPipeline(t, "", everyFeature))
	w.apply(order(1, time.Hour, map[string]any{"amount": 1.0}))
	got := w.apply(order(2, 2*time.Hour, map[string]any{"amount": 3.0})).State
	if got.Count != 2 || !got.FirstSeen.Equal(start.Add(time.Hour)) || !got.LastSeen.Equal(start.Add(2*time.Hour)) {
		t.Errorf("count = %d, first = %s, last = %s", got.Count, got.FirstSeen, got.LastSeen)
	}
	if len(got.History) != 2 || len(got.Dedup) != 2 || got.History[1].Attrs[0] != (Attr{Name: "amount", Value: 3.0}) {
		t.Errorf("history = %+v, dedup = %v", got.History, got.Dedup)
	}
}

// An event older than one window and inside another one: the short window
// counts it as late, the rest of the state takes it.
func TestApply_lateEvent(t *testing.T) {
	const features = "      - {name: count_10m, agg: count, window: 10m}\n      - {name: count_24h, agg: count, window: 24h}\n"
	w := newWriter(t, newMemory(t), newPipeline(t, "", features))
	w.apply(order(1, 10*time.Hour, nil))
	late := order(2, 9*time.Hour, nil)
	got := w.apply(late)
	if got.Vector[0] != 1 || got.Vector[1] != 2 {
		t.Errorf("vector = %v, want 1, 2", got.Vector)
	}
	if got.Counts[0].Late != 1 || got.Counts[1].Late != 0 {
		t.Errorf("late = %d, %d; want 1, 0", got.Counts[0].Late, got.Counts[1].Late)
	}
	if last := got.State.LastSeen; !last.Equal(start.Add(10 * time.Hour)) {
		t.Errorf("last_seen = %s, want it to stay at %s", last, start.Add(10*time.Hour))
	}
	if first := got.State.FirstSeen; !first.Equal(late.Time) {
		t.Errorf("first_seen = %s, want %s", first, late.Time)
	}
	if history := got.State.History; len(history) != 2 || !history[1].Time.Equal(late.Time) {
		t.Errorf("history = %+v, want the late event at its end", history)
	}
	if !w.apply(late).Repeated {
		t.Error("the late event is not in the ring of repeats")
	}
	// Inside the short window, out of order.
	if got := w.apply(order(3, 10*time.Hour-3*time.Minute, nil)); got.Vector[0] != 2 || got.Counts[0].Late != 0 {
		t.Errorf("event in the window: vector = %v, late = %d; want 2, 3 and 0", got.Vector, got.Counts[0].Late)
	}
}

func TestApply_history(t *testing.T) {
	attrs := map[string]any{
		"list": []any{1.0}, "object": map[string]any{}, "nothing": nil,
		"z_text": strings.Repeat("é", 40),
	}
	for i := range 20 {
		attrs[fmt.Sprintf("a%02d", i)] = int64(i)
	}
	w := newWriter(t, newMemory(t), newPipeline(t, "    history: 2\n", ""))
	got := w.apply(order(1, 0, attrs)).State.History[0].Attrs
	if len(got) != 16 || got[0].Name != "a00" || got[15].Name != "a15" {
		t.Errorf("attributes = %+v, want the first 16 scalars by name", got)
	}

	cases := []struct{ name, text, want string }{
		{"short", "x", "x"},
		{"64 bytes", strings.Repeat("x", 64), strings.Repeat("x", 64)},
		{"65 bytes", strings.Repeat("x", 65), strings.Repeat("x", 64)},
		{"character on the border", "x" + strings.Repeat("é", 40), "x" + strings.Repeat("é", 31)},
		{"wide character on the border", strings.Repeat("x", 61) + "🙂", strings.Repeat("x", 61)},
		{"not UTF-8", strings.Repeat("\x80", 70), strings.Repeat("\x80", 64)},
	}
	for i, tc := range cases {
		history := w.apply(order(10+i, 0, map[string]any{"text": tc.text})).State.History
		if got := history[len(history)-1].Attrs[0].Value; got != tc.want {
			t.Errorf("%s: %q, want %q", tc.name, got, tc.want)
		}
		if len(history) > 2 {
			t.Errorf("%s: the history has %d events, the limit is 2", tc.name, len(history))
		}
	}

	off := newWriter(t, newMemory(t), newPipeline(t, "    history: 0\n", ""))
	if got := off.apply(order(1, 0, attrs)).State.History; len(got) != 0 {
		t.Errorf("history: 0 keeps %+v", got)
	}
}

func TestApply_repeat(t *testing.T) {
	features := "      - {name: orders, agg: count, window: all}\n"
	memory := newMemory(t)
	w := newWriter(t, memory, newPipeline(t, "    dedup: 3\n", features))
	storeKey := w.cache.Shard(0).pipeline.StoreKey("u1")
	read := func() []byte {
		value, _, err := memory.Get(context.Background(), storeKey)
		if err != nil {
			t.Fatal(err)
		}
		return value
	}
	for i := 1; i <= 3; i++ {
		w.apply(order(i, time.Duration(i)*time.Minute, nil))
	}
	before := read()
	for i := 1; i <= 3; i++ {
		// Only the route and the ID make a repeat.
		repeat := order(i, 5*time.Hour, map[string]any{"amount": 1.0})
		got := w.apply(repeat)
		if !got.Repeated || got.Value != nil || got.Vector != nil {
			t.Errorf("event %d again: %+v, want a repeat without a value and a vector", i, got)
		}
		if now := w.cache.Shard(0).pipeline.encode(got.State, 0); !bytes.Equal(now, before) || !bytes.Equal(read(), before) {
			t.Errorf("event %d again changed the state", i)
		}
	}
	other := order(3, 4*time.Minute, nil)
	other.Route = "imports"
	if got := w.apply(other); got.Repeated || got.Vector[0] != 4 {
		t.Errorf("the same ID of another route: repeated = %t, vector = %v; want it applied", got.Repeated, got.Vector)
	}
	// Three events came after event 1 of the ring: it is forgotten.
	if got := w.apply(order(1, 5*time.Minute, nil)); got.Repeated || got.Vector[0] != 5 {
		t.Errorf("a repeat past the ring: repeated = %t, vector = %v; want it applied", got.Repeated, got.Vector)
	}

	off := newWriter(t, newMemory(t), newPipeline(t, "    dedup: 0\n", features))
	for i := range 3 {
		if got := off.apply(order(1, 0, nil)); got.Repeated || got.Vector[0] != float64(i+1) {
			t.Errorf("dedup: 0, time %d: repeated = %t, vector = %v", i+1, got.Repeated, got.Vector)
		}
	}
}

// features of the tests of a new config.
const (
	countAll = "      - {name: count, agg: count, window: all}\n"
	sumAll   = "      - {name: sum, agg: sum, value: e.amount, window: all}\n"
	ageLine  = "      - {name: age, agg: age}\n"
)

func TestSetPipeline_changedDefinitions(t *testing.T) {
	cases := []struct {
		name     string
		features string
		// want is the vector after the fourth event: the first three are
		// one minute apart with the amount 10.
		want []float64
	}{
		{"nothing changed", countAll + sumAll + ageLine, []float64{4, 40, 180}},
		{"another default", countAll + strings.Replace(sumAll, "}", ", default: 1}", 1) + ageLine, []float64{4, 10, 180}},
		{"another window", countAll + strings.Replace(sumAll, "all", "24h", 1) + ageLine, []float64{4, 10, 180}},
		{"another name", countAll + strings.Replace(sumAll, "sum", "total", 1) + ageLine, []float64{4, 10, 180}},
		{"feature removed", countAll + ageLine, []float64{4, 180}},
		{"feature added", "      - {name: max, agg: max, value: e.amount, window: all}\n" + countAll + sumAll + ageLine, []float64{10, 4, 40, 180}},
		{"another order", ageLine + sumAll + countAll, []float64{180, 40, 4}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := newPipeline(t, "", countAll+sumAll+ageLine)
			w := newWriter(t, newMemory(t), before)
			for i := range 3 {
				w.apply(order(i, time.Duration(i)*time.Minute, map[string]any{"amount": 10.0}))
			}
			after := newPipeline(t, "", tc.features)
			w.cache.SetPipeline(after)
			if held := w.cache.Len(); held != 0 {
				t.Errorf("the cache holds %d states after the change, want none", held)
			}
			got := w.apply(order(3, 3*time.Minute, map[string]any{"amount": 10.0}))
			if !slices.Equal(got.Vector, tc.want) {
				t.Errorf("vector = %v, want %v", got.Vector, tc.want)
			}
			// The value holds the states of the new definitions and no
			// others.
			for _, info := range before.features.States() {
				_, stays := after.places[info.Definition]
				if held := bytes.Contains(got.Value, info.Definition[:]); held != stays {
					t.Errorf("the state of definition %x is in the value: %t, want %t", info.Definition, held, stays)
				}
			}
			if got.State.Count != 4 || len(got.State.History) != 4 {
				t.Errorf("count = %d, history = %d events; want 4, 4", got.State.Count, len(got.State.History))
			}
		})
	}
}

func TestSetPipeline_shorterRings(t *testing.T) {
	w := newWriter(t, newMemory(t), newPipeline(t, "    history: 10\n    dedup: 10\n", ""))
	for i := range 10 {
		w.apply(order(i, time.Duration(i)*time.Minute, nil))
	}
	w.cache.SetPipeline(newPipeline(t, "    history: 3\n    dedup: 4\n", ""))
	// Event 6 is among the last 4 events, event 5 is not.
	if !w.apply(order(6, 0, nil)).Repeated {
		t.Error("event 6 is not a repeat, want the ring to keep the last 4")
	}
	got := w.apply(order(5, 10*time.Minute, nil))
	if got.Repeated {
		t.Error("event 5 is a repeat, want the ring to have dropped it")
	}
	var minutes []int
	for _, entry := range got.State.History {
		minutes = append(minutes, int(entry.Time.Sub(start)/time.Minute))
	}
	if !slices.Equal(minutes, []int{8, 9, 10}) {
		t.Errorf("history holds the minutes %v, want 8, 9, 10", minutes)
	}
	if want := []uint64{eventHash("orders", "e7"), eventHash("orders", "e8"), eventHash("orders", "e9"), eventHash("orders", "e5")}; !slices.Equal(got.State.Dedup, want) {
		t.Errorf("dedup = %x, want %x", got.State.Dedup, want)
	}

	w.cache.SetPipeline(newPipeline(t, "    history: 0\n    dedup: 0\n", ""))
	if got := w.apply(order(11, 11*time.Minute, nil)).State; len(got.History) != 0 || len(got.Dedup) != 0 {
		t.Errorf("history = %v, dedup = %v; want both empty", got.History, got.Dedup)
	}
}

// A value that does not decode stops the event and stays as it is.
func TestApply_brokenValue(t *testing.T) {
	memory := newMemory(t)
	pipeline := newPipeline(t, "", everyFeature)
	broken := []byte{version, 200}
	batch := store.NewBatch()
	batch.Put(pipeline.StoreKey("u1"), broken)
	if err := memory.Apply(context.Background(), batch); err != nil {
		t.Fatal(err)
	}
	cache := NewCache(pipeline, memory, 1, 10)
	ev := order(1, 0, nil)
	for range 2 {
		got, err := cache.Shard(0).Apply(context.Background(), "u1", &ev)
		if err == nil || !strings.Contains(err.Error(), "user-orders") || !strings.Contains(err.Error(), `"u1"`) {
			t.Errorf("err = %v, want one that names the pipeline and the key", err)
		}
		if got.Value != nil || cache.Len() != 0 {
			t.Errorf("value = %x, states in the cache = %d; want none", got.Value, cache.Len())
		}
	}
	if _, _, err := pipeline.Read(context.Background(), memory, "u1"); err == nil {
		t.Error("Read gave no error")
	}
	if value, _, err := memory.Get(context.Background(), pipeline.StoreKey("u1")); err != nil || !bytes.Equal(value, broken) {
		t.Errorf("the value in the storage = %x, %v; want it as it was", value, err)
	}
}

func TestApply_storageError(t *testing.T) {
	memory := store.NewMemory(store.Budget{}, func() time.Time { return start })
	cache := NewCache(newPipeline(t, "", ""), memory, 1, 10)
	if err := memory.Close(); err != nil {
		t.Fatal(err)
	}
	ev := order(1, 0, nil)
	if _, err := cache.Shard(0).Apply(context.Background(), "u1", &ev); err == nil || !strings.Contains(err.Error(), "user-orders") {
		t.Errorf("err = %v, want one that names the pipeline", err)
	}
}

func TestRead(t *testing.T) {
	memory := newMemory(t)
	pipeline := newPipeline(t, "", "      - {name: count_1h, agg: count, on: [orders.paid], window: 1h}\n      - {name: idle, agg: since_last, on: [orders.paid]}\n")
	if _, found, err := pipeline.Read(context.Background(), memory, "u1"); found || err != nil {
		t.Errorf("a key without a state: found = %t, err = %v", found, err)
	}
	w := newWriter(t, memory, pipeline)
	paid := order(1, 0, nil)
	paid.Type = "orders.paid"
	w.apply(paid)
	w.apply(order(2, 30*time.Minute, nil))
	// Not committed: a read outside of the loop does not see it.
	unseen := order(3, 5*time.Hour, nil)
	if _, err := w.cache.Shard(0).Apply(context.Background(), "u1", &unseen); err != nil {
		t.Fatal(err)
	}
	got, found, err := pipeline.Read(context.Background(), memory, "u1")
	if !found || err != nil {
		t.Fatalf("found = %t, err = %v", found, err)
	}
	if got.State.Count != 2 || !slices.Equal(got.Vector, []float64{1, 1800}) {
		t.Errorf("count = %d, vector = %v; want 2 and 1, 1800 at the last moment of the key", got.State.Count, got.Vector)
	}
}

// keyedEvents are events of many keys, out of order, with repeats and gaps
// longer than the windows.
func keyedEvents(random *rand.Rand, count, keys int) []event.Event {
	events := make([]event.Event, 0, count)
	clock := time.Duration(0)
	for i := range count {
		clock += time.Duration(random.Int64N(int64(2 * time.Minute)))
		if random.IntN(50) == 0 {
			clock += 3 * time.Hour
		}
		ev := order(i, clock-time.Duration(random.Int64N(int64(20*time.Minute))), map[string]any{
			"amount": random.Float64() * 100,
			"shop":   fmt.Sprintf("shop-%d", random.IntN(6)),
		})
		if random.IntN(3) == 0 {
			ev.Type = "orders.paid"
		}
		if i > 0 && random.IntN(20) == 0 {
			ev = events[random.IntN(i)]
		}
		if ev.Entity.ID == "u1" {
			ev.Entity.ID = fmt.Sprintf("k%d", random.IntN(keys))
		}
		events = append(events, ev)
	}
	return events
}

// outcome is what a run of events leaves: every vector and every value of
// the storage.
type outcome struct {
	vectors [][]float64
	values  map[string][]byte
}

// turnLength is how many events in a row one pipeline of a replay takes.
const turnLength = 9

// replay applies the events through a cache and commits a batch every size
// events. Several pipelines take turns, each put in the place of the former
// one.
func replay(t *testing.T, to store.Store, pipelines []*Pipeline, events []event.Event, shards, capacity, size int) outcome {
	t.Helper()
	ctx := context.Background()
	pipeline := pipelines[0]
	cache := NewCache(pipeline, to, shards, capacity)
	batch := store.NewBatch()
	commit := func() {
		if err := to.Apply(ctx, batch); err != nil {
			t.Fatalf("commit: %v", err)
		}
		cache.Committed()
		batch = store.NewBatch()
	}
	var result outcome
	for i := range events {
		if next := pipelines[i/turnLength%len(pipelines)]; next != pipeline {
			pipeline = next
			cache.SetPipeline(pipeline)
		}
		ev := &events[i]
		key, _ := pipeline.KeyOf(ev)
		applied, err := cache.Shard(len(key)%shards).Apply(ctx, key, ev)
		if err != nil {
			t.Fatalf("event %d: %v", i, err)
		}
		result.vectors = append(result.vectors, slices.Clone(applied.Vector))
		if !applied.Repeated {
			batch.Put(applied.StoreKey, applied.Value)
		}
		if held := cache.Len(); held > max(capacity, shards) {
			t.Fatalf("event %d: the cache holds %d states, the limit is %d", i, held, capacity)
		}
		if (i+1)%size == 0 {
			commit()
		}
	}
	commit()
	for number, shard := range cache.shards {
		if left := len(shard.uncommitted); left != 0 {
			t.Errorf("shard %d keeps %d values after the last commit, want none", number, left)
		}
	}
	result.values = make(map[string][]byte)
	err := to.Scan(ctx, []byte("s/"), nil, func(key, value []byte) (bool, error) {
		result.values[string(key)] = slices.Clone(value)
		return true, nil
	})
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	return result
}

// The size of the cache changes neither a vector nor a byte of the storage,
// inside one batch too; and the same history twice gives the same result.
func TestCache_sizeChangesNothing(t *testing.T) {
	t.Logf("seed %d", propertySeed)
	random := rand.New(rand.NewPCG(propertySeed, 4))
	const keys = 12
	events := keyedEvents(random, 1500, keys)
	pipelines := []*Pipeline{newPipeline(t, "    history: 5\n    dedup: 8\n", everyFeature)}
	want := replay(t, newMemory(t), pipelines, events, 1, 200_000, 1)
	if len(want.values) != keys {
		t.Fatalf("the storage holds %d states, want %d", len(want.values), keys)
	}
	cases := []struct {
		name                   string
		shards, capacity, size int
	}{
		{"the same again", 1, 200_000, 1},
		{"one state", 1, 1, 1},
		{"one state, batches of 100", 1, 1, 100},
		{"one state, one batch", 1, 1, 1500},
		{"three states, batches of 7", 1, 3, 7},
		{"one state in each of two shards", 2, 1, 100},
		{"a whole cache, one batch", 2, 200_000, 1500},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := replay(t, newMemory(t), pipelines, events, tc.shards, tc.capacity, tc.size)
			for i := range want.vectors {
				if !slices.Equal(got.vectors[i], want.vectors[i]) {
					t.Fatalf("event %d: vector %v, want %v", i, got.vectors[i], want.vectors[i])
				}
			}
			if !reflect.DeepEqual(got.values, want.values) {
				t.Error("the values in the storage differ")
			}
		})
	}
	t.Run("on the disk", func(t *testing.T) {
		got := replay(t, newDisk(t), pipelines, events, 1, 1, 100)
		if !reflect.DeepEqual(got, want) {
			t.Error("the result on the disk differs from the one in memory")
		}
	})
}

// The shards work in parallel while a reader outside of the loop reads the
// storage; the race detector watches them.
func TestCache_shardsInParallel(t *testing.T) {
	const shards, events = 4, 200
	memory := newMemory(t)
	pipeline := newPipeline(t, "", everyFeature)
	cache := NewCache(pipeline, memory, shards, shards)
	var work sync.WaitGroup
	for number := range shards {
		work.Go(func() {
			shard, key := cache.Shard(number), fmt.Sprintf("k%d", number)
			for i := range events {
				ev := order(i, time.Duration(i)*time.Minute, map[string]any{"amount": 1.0, "shop": "north"})
				applied, err := shard.Apply(context.Background(), key, &ev)
				if err != nil {
					t.Errorf("shard %d, event %d: %v", number, i, err)
					return
				}
				batch := store.NewBatch()
				batch.Put(applied.StoreKey, applied.Value)
				if err := memory.Apply(context.Background(), batch); err != nil {
					t.Errorf("commit: %v", err)
				}
				if _, _, err := pipeline.Read(context.Background(), memory, "k0"); err != nil {
					t.Errorf("read: %v", err)
				}
			}
		})
	}
	work.Wait()
	for number := range shards {
		got, found, err := pipeline.Read(context.Background(), memory, fmt.Sprintf("k%d", number))
		if err != nil || !found || got.State.Count != events {
			t.Errorf("shard %d: found = %t, err = %v, state = %+v; want %d events", number, found, err, got.State, events)
		}
	}
}

func TestCache_capacityOfShards(t *testing.T) {
	pipeline := newPipeline(t, "", "")
	for _, tc := range []struct {
		shards, capacity int
		want             []int
	}{
		{1, 5, []int{5}},
		{3, 10, []int{4, 3, 3}},
		{3, 1, []int{1, 1, 1}},
	} {
		cache := NewCache(pipeline, newMemory(t), tc.shards, tc.capacity)
		var got []int
		for i := range cache.Shards() {
			got = append(got, cache.Shard(i).capacity)
		}
		if !slices.Equal(got, tc.want) {
			t.Errorf("%d states in %d shards: %v, want %v", tc.capacity, tc.shards, got, tc.want)
		}
	}
}

// The state used longest ago leaves first.
func TestCache_leastRecentlyUsedLeaves(t *testing.T) {
	cache := NewCache(newPipeline(t, "", ""), newMemory(t), 1, 2)
	shard := cache.Shard(0)
	for i, key := range []string{"a", "b", "a", "c"} {
		ev := order(i, 0, nil)
		if _, err := shard.Apply(context.Background(), key, &ev); err != nil {
			t.Fatal(err)
		}
	}
	for key, want := range map[string]bool{"a": true, "b": false, "c": true} {
		if _, held := shard.states[key]; held != want {
			t.Errorf("the cache holds %s: %t, want %t", key, held, want)
		}
	}
	if got := len(shard.uncommitted); got != 3 {
		t.Errorf("%d values wait for the commit, want 3", got)
	}
	cache.Committed()
	if got := len(shard.uncommitted); got != 0 {
		t.Errorf("%d values wait after the commit, want none", got)
	}
}

// The events of a key share the bytes of its key of the storage: a record may
// give thousands of events of one long ID, and the caller holds them all.
func TestShardApply_sharedStoreKey(t *testing.T) {
	pipeline := newPipeline(t, "", "")
	shard := NewCache(pipeline, newMemory(t), 1, 10).Shard(0)
	var keys [][]byte
	for i := range 2 {
		ev := order(i, 0, nil)
		applied, err := shard.Apply(context.Background(), "u1", &ev)
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, applied.StoreKey)
	}
	if want := string(pipeline.StoreKey("u1")); string(keys[0]) != want || string(keys[1]) != want {
		t.Errorf("the keys are %s and %s, want %s", keys[0], keys[1], want)
	}
	if &keys[0][0] != &keys[1][0] {
		t.Error("two events of a key have two copies of its key of the storage")
	}
}

// A new config in the middle of a batch: what is not committed yet is read
// back under the new definitions.
func TestSetPipeline_uncommittedValues(t *testing.T) {
	cache := NewCache(newPipeline(t, "", countAll+sumAll), newMemory(t), 1, 10)
	ev := order(1, 0, map[string]any{"amount": 5.0})
	if _, err := cache.Shard(0).Apply(context.Background(), "u1", &ev); err != nil {
		t.Fatal(err)
	}
	cache.SetPipeline(newPipeline(t, "", countAll))
	ev = order(2, 0, nil)
	got, err := cache.Shard(0).Apply(context.Background(), "u1", &ev)
	if err != nil || got.Vector[0] != 2 {
		t.Errorf("vector = %v, err = %v; want 2", got.Vector, err)
	}
}

// Another field key or another name starts from an empty state although the
// key is the same text, whether the former value is in the storage or still
// waits for its commit. The former value stays as it was.
func TestSetPipeline_anotherOwner(t *testing.T) {
	const byEntity = "  - name: user-orders\n    entity_type: user\n    key: entity\n    features:\n" + countAll
	cases := []struct{ name, after string }{
		{"another field key", strings.Replace(byEntity, "key: entity", "key: links.device", 1)},
		{"another name", strings.Replace(byEntity, "user-orders", "orders-of-users", 1)},
	}
	commits := []struct {
		name string
		// former and latter tell whether a commit follows the event before
		// the change and the one after it.
		former, latter bool
	}{
		{"every value committed", true, true},
		{"the former value not committed", false, true},
		{"one batch", false, false},
	}
	for _, tc := range cases {
		for _, committed := range commits {
			t.Run(tc.name+", "+committed.name, func(t *testing.T) {
				ctx := context.Background()
				memory := newMemory(t)
				before, after := loadPipeline(t, byEntity), loadPipeline(t, tc.after)
				cache := NewCache(before, memory, 1, 10)
				batch := store.NewBatch()
				commit := func() {
					t.Helper()
					if err := memory.Apply(ctx, batch); err != nil {
						t.Fatal(err)
					}
					cache.Committed()
					batch = store.NewBatch()
				}
				// apply applies an event of the user u1 with the device u1 and
				// checks how many events its state has then.
				apply := func(pipeline *Pipeline, number int, want float64) []byte {
					t.Helper()
					ev := order(number, time.Duration(number)*time.Minute, nil)
					ev.Links = map[string]string{"device": "u1"}
					key, _ := pipeline.KeyOf(&ev)
					got, err := cache.Shard(0).Apply(ctx, key, &ev)
					if err != nil {
						t.Fatal(err)
					}
					if key != "u1" || got.State.Count != uint64(want) || !slices.Equal(got.Vector, []float64{want}) {
						t.Errorf("event %d: key = %q, count = %d, vector = %v; want u1 and %v", number, key, got.State.Count, got.Vector, want)
					}
					batch.Put(got.StoreKey, got.Value)
					return bytes.Clone(got.Value)
				}
				holds := func(pipeline *Pipeline, want []byte) {
					t.Helper()
					got, _, err := memory.Get(ctx, pipeline.StoreKey("u1"))
					if err != nil || !bytes.Equal(got, want) {
						t.Errorf("%s holds %x, %v; want %x", pipeline.StoreKey("u1"), got, err, want)
					}
				}

				former := apply(before, 1, 1)
				if committed.former {
					commit()
				}
				cache.SetPipeline(after)
				latter := apply(after, 2, 1)
				if committed.latter {
					commit()
					holds(before, former)
					holds(after, latter)
				}

				// Back to the first config: its last state goes on, out of the
				// same batch too.
				cache.SetPipeline(before)
				former = apply(before, 3, 2)
				commit()
				holds(before, former)
				holds(after, latter)
			})
		}
	}
}

// Pipelines that differ in the field key alone take turns over one storage,
// while the links have the same values as the IDs of the entities. Each goes
// on as if the others were not there: the same vectors, and the same bytes in
// the storage.
func TestSetPipeline_fieldKeysInTurns(t *testing.T) {
	t.Logf("seed %d", propertySeed)
	random := rand.New(rand.NewPCG(propertySeed, 5))
	const keys = 12
	events := keyedEvents(random, 1500, keys)
	for i := range events {
		events[i].Links = map[string]string{
			"device":  fmt.Sprintf("k%d", random.IntN(keys)),
			"address": fmt.Sprintf("k%d", random.IntN(keys)),
		}
	}
	var pipelines []*Pipeline
	want := outcome{vectors: make([][]float64, len(events)), values: make(map[string][]byte)}
	for number, field := range []string{"entity", "links.device", "links.address"} {
		pipeline := newPipeline(t, "    key: "+field+"\n    history: 5\n    dedup: 8\n", everyFeature)
		pipelines = append(pipelines, pipeline)
		var own []event.Event
		var places []int
		for i := range events {
			if i/turnLength%3 == number {
				own, places = append(own, events[i]), append(places, i)
			}
		}
		alone := replay(t, newMemory(t), []*Pipeline{pipeline}, own, 1, 200_000, 1)
		for i, place := range places {
			want.vectors[place] = alone.vectors[i]
		}
		maps.Copy(want.values, alone.values)
	}
	if len(want.values) != 3*keys {
		t.Fatalf("the pipelines alone leave %d states, want %d", len(want.values), 3*keys)
	}
	cases := []struct {
		name                   string
		to                     store.Store
		shards, capacity, size int
	}{
		{"one state", newMemory(t), 1, 1, 1},
		{"one state, batches of 100", newMemory(t), 1, 1, 100},
		{"one state, one batch", newMemory(t), 1, 1, 1500},
		{"a whole cache", newMemory(t), 1, 200_000, 1},
		{"a whole cache, one batch", newMemory(t), 1, 200_000, 1500},
		{"two shards, batches of 100", newMemory(t), 2, 200_000, 100},
		{"one state on the disk, batches of 100", newDisk(t), 1, 1, 100},
		{"a whole cache on the disk, batches of 7", newDisk(t), 1, 200_000, 7},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := replay(t, tc.to, pipelines, events, tc.shards, tc.capacity, tc.size)
			for i := range want.vectors {
				if !slices.Equal(got.vectors[i], want.vectors[i]) {
					t.Fatalf("event %d: vector %v, want %v", i, got.vectors[i], want.vectors[i])
				}
			}
			if !reflect.DeepEqual(got.values, want.values) {
				t.Error("the values in the storage differ")
			}
		})
	}
}
