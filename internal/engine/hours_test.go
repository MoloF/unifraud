package engine

import (
	"context"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/store"
)

func TestHour_roundTrip(t *testing.T) {
	for _, want := range []hourCounts{
		{},
		{Events: 412, None: 403, Flag: 7, Act: 1, RawFlag: 5, RawAct: 2},
		{Events: math.MaxInt64, None: 1 << 60, RawAct: math.MaxInt64},
	} {
		encoded, err := encodeHour(want)
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		got, err := decodeHour(encoded)
		if err != nil || got != want {
			t.Errorf("%s gives %+v, error %v; want %+v", encoded, got, err, want)
		}
	}
	encoded, _ := encodeHour(hourCounts{Events: 412, None: 403, Flag: 7, RawFlag: 5, RawAct: 2})
	if want := `{"v":1,"events":412,"none":403,"flag":7,"act":0,"raw_flag":5,"raw_act":2}`; string(encoded) != want {
		t.Errorf("value %s, want %s", encoded, want)
	}
}

func TestHourKey(t *testing.T) {
	tests := []struct {
		at   time.Time
		want string
	}{
		{start, "n/user-orders/2026031409"},
		// The hour is of UTC, whatever zone the time is in.
		{time.Date(2026, 3, 15, 1, 0, 0, 0, time.FixedZone("", 3*60*60)), "n/user-orders/2026031422"},
		{time.Date(1969, 12, 31, 23, 59, 59, 999_000_000, time.UTC), "n/user-orders/1969123123"},
	}
	for _, tt := range tests {
		if got := string(hourKey("user-orders", tt.at)); got != tt.want {
			t.Errorf("%v gives %s, want %s", tt.at, got, tt.want)
		}
	}
}

// TestHours_brokenValue has a value in the storage that does not read: the
// batch fails and names the key. Taken for no value, it would start the
// counters of the hour anew.
func TestHours_brokenValue(t *testing.T) {
	good := `{"v":1,"events":4,"none":3,"flag":1,"act":0,"raw_flag":1,"raw_act":0}`
	tests := []struct {
		name, value, want string
	}{
		{"another version", strings.Replace(good, `"v":1`, `"v":2`, 1), "version 2"},
		{"no version", strings.Replace(good, `"v":1,`, "", 1), "no version"},
		{"unknown field", strings.Replace(good, `"act"`, `"acts"`, 1), "unknown field"},
		{"missing field", strings.Replace(good, `"act":0,`, "", 1), "missing"},
		{"null", strings.Replace(good, `"act":0`, `"act":null`, 1), "null"},
		{"name in another case", strings.Replace(good, `"act"`, `"Act"`, 1), "unknown field"},
		{"below zero", strings.Replace(good, `"none":3`, `"none":-3`, 1), "below zero"},
		{"wrong type", strings.Replace(good, `"none":3`, `"none":3.5`, 1), "wrong type"},
		{"cut off", good[:len(good)-1], "not JSON"},
		{"empty", "", "not JSON"},
		{"something after it", good + "1", "not JSON"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			memory := newMemory(t, store.Budget{})
			writes := store.NewBatch()
			writes.Put([]byte("n/user-orders/2026031409"), []byte(tt.value))
			if err := memory.Apply(context.Background(), writes); err != nil {
				t.Fatal(err)
			}
			e := newEngine(t, loadConfig(t, oneConfig("", lowPolicy)), memory, nil)
			err := feedAll(e, memory, newRecordLog("main", "t", orderBody(9, "10")), 1)
			if err == nil || !strings.Contains(err.Error(), "n/user-orders/2026031409") || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error %v, want one with the key and %q", err, tt.want)
			}
			if got := scan(t, memory, []byte("n/")); got["n/user-orders/2026031409"] != tt.value {
				t.Errorf("the value became %v", got)
			}
		})
	}
}

// TestHours_committed counts events of many hours in many chunks: the counters
// that are in the storage do not stay in memory, and they go on from there.
func TestHours_committed(t *testing.T) {
	memory := newMemory(t, store.Budget{})
	h := newHours(memory)
	at := func(hour int) *job {
		return &job{event: &event.Event{Time: start.Add(time.Duration(hour) * time.Hour)}, decided: true, verdict: verdict{level: event.LevelNone, rawLevel: event.LevelFlag}}
	}
	for round := range 3 {
		writes := store.NewBatch()
		for hour := range 50 {
			for range 2 {
				if err := h.add(context.Background(), writes, "p", at(hour)); err != nil {
					t.Fatal(err)
				}
			}
		}
		if writes.Len() != 50 {
			t.Errorf("round %d: %d operations before the end of the chunk, want 50", round, writes.Len())
		}
		if err := h.put(writes); err != nil {
			t.Fatal(err)
		}
		if err := memory.Apply(context.Background(), writes); err != nil {
			t.Fatal(err)
		}
		h.committed()
		if len(h.byKey) != 0 {
			t.Errorf("round %d: %d hours stay in memory", round, len(h.byKey))
		}
	}
	values := scan(t, memory, []byte("n/"))
	if len(values) != 50 {
		t.Fatalf("%d hours in the storage, want 50", len(values))
	}
	for key, value := range values {
		if want := `{"v":1,"events":6,"none":6,"flag":0,"act":0,"raw_flag":6,"raw_act":0}`; value != want {
			t.Errorf("%s has %s, want %s", key, value, want)
		}
	}
}
