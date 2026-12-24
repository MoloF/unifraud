package engine

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/rule"
	"github.com/MoloF/unifraud/internal/store"
)

func pointer[T any](value T) *T { return &value }

// TestPolicy_levels goes through the table of modes and raw levels and through
// the thresholds, and looks at what the storage keeps of each decision.
func TestPolicy_levels(t *testing.T) {
	// The rules give the raw level by the amount of the order.
	const rules = "      - {name: warn, when: e.amount == 5, level: flag}\n      - {name: stop, when: e.amount == 9, level: act}\n"
	amounts := map[event.Level]string{event.LevelNone: "1", event.LevelFlag: "5", event.LevelAct: "9"}
	tests := []struct {
		mode       event.Mode
		raw, level event.Level
	}{
		{event.ModeShadow, event.LevelNone, event.LevelNone},
		{event.ModeShadow, event.LevelFlag, event.LevelNone},
		{event.ModeShadow, event.LevelAct, event.LevelNone},
		{event.ModeAdvisory, event.LevelNone, event.LevelNone},
		{event.ModeAdvisory, event.LevelFlag, event.LevelFlag},
		{event.ModeAdvisory, event.LevelAct, event.LevelFlag},
		{event.ModeActive, event.LevelNone, event.LevelNone},
		{event.ModeActive, event.LevelFlag, event.LevelFlag},
		{event.ModeActive, event.LevelAct, event.LevelAct},
	}
	for _, tt := range tests {
		t.Run(string(tt.mode)+"/"+string(tt.raw), func(t *testing.T) {
			memory := newMemory(t, store.Budget{})
			e := newEngine(t, loadConfig(t, oneConfig(rules, `{mode: `+string(tt.mode)+`}`)), memory, nil)
			if err := feedAll(e, memory, newRecordLog("main", "t", orderBody(9, amounts[tt.raw])), 1); err != nil {
				t.Fatal(err)
			}
			if counts := e.Counts().Pipelines["user-orders"].Decisions; counts[tt.level] != 1 {
				t.Errorf("decisions %v, want one of the level %s", counts, tt.level)
			}
			stored := scan(t, memory, store.KeyPrefix(store.PrefixDecision))
			if tt.raw == event.LevelNone {
				if len(stored) != 0 {
					t.Errorf("a decision of the raw level none is stored: %v", stored)
				}
				return
			}
			if len(stored) != 1 {
				t.Fatalf("%d decisions are stored, want 1", len(stored))
			}
			for key := range stored {
				d, _, err := ReadDecision(context.Background(), memory, "user-orders", strings.TrimPrefix(key, "d/user-orders/"))
				if err != nil {
					t.Fatal(err)
				}
				if d.RawLevel != tt.raw || d.Level != tt.level || d.Mode != tt.mode {
					t.Errorf("raw level %s, level %s, mode %s; want %s, %s, %s", d.RawLevel, d.Level, d.Mode, tt.raw, tt.level, tt.mode)
				}
				// There is an action only where something follows.
				if hasAction := d.Action != ""; hasAction != (tt.level != event.LevelNone) {
					t.Errorf("action %q at the level %s", d.Action, tt.level)
				}
			}
		})
	}

	thresholds := []struct {
		score float64
		fired []*rule.Rule
		want  event.Level
	}{
		{0.99, nil, event.LevelFlag},
		{0.9899, nil, event.LevelNone},
		{0.999, nil, event.LevelAct},
		{0.9989, nil, event.LevelFlag},
		{0, nil, event.LevelNone},
		{1, nil, event.LevelAct},
		{0, []*rule.Rule{{Level: event.LevelFlag}}, event.LevelFlag},
		{0, []*rule.Rule{{Level: event.LevelFlag}, {Level: event.LevelAct}}, event.LevelAct},
	}
	p := policy{flagAt: 0.99, actAt: 0.999}
	for _, tt := range thresholds {
		if got := p.rawLevel(tt.score, tt.fired); got != tt.want {
			t.Errorf("score %v with %d rules gives %s, want %s", tt.score, len(tt.fired), got, tt.want)
		}
	}
}

// decideNext adds an order to the log and returns the decision on it, nil when
// none is stored.
func (r *running) decideNext(s store.Store, l *recordLog, body string) map[string]any {
	r.t.Helper()
	before := scan(r.t, s, store.KeyPrefix(store.PrefixDecision))
	l.add(body)
	waitPosition(r.t, s, l)
	for key, value := range scan(r.t, s, store.KeyPrefix(store.PrefixDecision)) {
		if _, old := before[key]; old {
			continue
		}
		var d map[string]any
		if err := decodeAny(value, &d); err != nil {
			r.t.Fatalf("decode %s: %v", value, err)
		}
		return d
	}
	return nil
}

func TestEngine_override(t *testing.T) {
	checkGoroutines(t)
	ctx := context.Background()
	memory := newProbe(newMemory(t, store.Budget{}))
	log := newRecordLog("main", "t")
	logs := map[string]*recordLog{"main": log}
	// The rule gives the score 0.95 to every order.
	cfg := loadConfig(t, oneConfig("      - {name: high, when: e.amount > 0, score: 0.95}\n", `{mode: advisory, flag_at: 0.9, act_at: 0.99}`))
	r := run(t, newEngine(t, cfg, memory, logs))
	level := func(number int) string {
		t.Helper()
		d := r.decideNext(memory, log, orderBody(number, "10"))
		return d["mode"].(string) + " " + d["raw_level"].(string) + " " + d["level"].(string)
	}
	if got := level(0); got != "advisory flag flag" {
		t.Errorf("by the file: %s", got)
	}

	for _, tt := range []struct {
		name     string
		pipeline string
		override Override
		want     string
	}{
		{"flag_at above act_at of the file", "user-orders", Override{FlagAt: pointer(0.995)}, "pipeline user-orders: policy.flag_at"},
		{"act_at below flag_at of the file", "user-orders", Override{Mode: pointer(event.ModeActive), ActAt: pointer(0.5)}, "pipeline user-orders: policy.flag_at"},
		{"act_at above 1", "user-orders", Override{ActAt: pointer(1.5)}, "pipeline user-orders: policy.act_at"},
		{"unknown mode", "user-orders", Override{Mode: pointer(event.Mode("loud"))}, "pipeline user-orders: policy.mode"},
		{"unknown pipeline", "others", Override{}, `no pipeline "others"`},
	} {
		if err := r.engine.SetOverride(ctx, tt.pipeline, tt.override); err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: error %v, want %q in it", tt.name, err, tt.want)
		}
	}
	if stored := scan(t, memory, []byte("p/")); len(stored) != 0 {
		t.Errorf("a refused override is stored: %v", stored)
	}
	if got := level(1); got != "advisory flag flag" {
		t.Errorf("after the refusals: %s", got)
	}

	_, syncs := memory.counts()
	if err := r.engine.SetOverride(ctx, "user-orders", Override{Mode: pointer(event.ModeActive), ActAt: pointer(0.95)}); err != nil {
		t.Fatalf("override: %v", err)
	}
	if _, now := memory.counts(); now != syncs+1 {
		t.Errorf("%d syncs of a control task, want 1", now-syncs)
	}
	want := map[string]string{"p/user-orders": `{"v":1,"mode":"active","act_at":0.95}`}
	if stored := scan(t, memory, []byte("p/")); !reflect.DeepEqual(stored, want) {
		t.Errorf("the storage has %v, want %v", stored, want)
	}
	if got := level(2); got != "active act act" {
		t.Errorf("with the override: %s", got)
	}

	// A new start on the same storage has the same values in force.
	r.stop()
	r = run(t, newEngine(t, cfg, memory, logs))
	if got := level(3); got != "active act act" {
		t.Errorf("after a new start: %s", got)
	}
	if err := r.engine.SetOverride(ctx, "user-orders", Override{}); err != nil {
		t.Fatalf("empty override: %v", err)
	}
	if stored := scan(t, memory, []byte("p/")); len(stored) != 0 {
		t.Errorf("an empty override is stored: %v", stored)
	}
	if got := level(4); got != "advisory flag flag" {
		t.Errorf("by the file again: %s", got)
	}
	r.stop()
	if err := r.engine.SetOverride(ctx, "user-orders", Override{}); err != errStopped {
		t.Errorf("after the stop: error %v, want %v", err, errStopped)
	}
}

func TestOverride_roundTrip(t *testing.T) {
	for _, want := range []Override{
		{},
		{Mode: pointer(event.ModeShadow)},
		{FlagAt: pointer(0.995)},
		{Mode: pointer(event.ModeActive), FlagAt: pointer(1e-9), ActAt: pointer(1.0)},
	} {
		memory := newMemory(t, store.Budget{})
		writes := store.NewBatch()
		if err := putOverride(writes, "user-orders", want); err != nil {
			t.Fatal(err)
		}
		if err := memory.Apply(context.Background(), writes); err != nil {
			t.Fatal(err)
		}
		got, err := readOverride(context.Background(), memory, "user-orders")
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("%+v, error %v; want %+v", got, err, want)
		}
	}
}

func TestReadOverride_brokenValue(t *testing.T) {
	tests := []struct {
		name, value, want string
	}{
		{"another version", `{"v":2,"mode":"active"}`, "version 2"},
		{"no version", `{"mode":"active"}`, "no version"},
		{"unknown field", `{"v":1,"action":"active"}`, "unknown field"},
		{"name in another case", `{"v":1,"MODE":"active"}`, "unknown field"},
		{"version in another case", `{"V":1,"mode":"active"}`, "unknown field"},
		{"null", `{"v":1,"mode":null}`, "null"},
		{"null beside a value", `{"v":1,"mode":"active","act_at":null}`, "null"},
		{"cut off", `{"v":1,"mode":"active"`, "not JSON"},
		{"empty", ``, "not JSON"},
		{"something after it", `{"v":1,"mode":"active"} 1`, "not JSON"},
		{"wrong type", `{"v":1,"flag_at":"active"}`, "wrong type"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			memory := newMemory(t, store.Budget{})
			writes := store.NewBatch()
			writes.Put([]byte("p/user-orders"), []byte(tt.value))
			if err := memory.Apply(context.Background(), writes); err != nil {
				t.Fatal(err)
			}
			_, err := New(context.Background(), options(loadConfig(t, oneConfig("", `{}`)), memory, nil, &logBuffer{}))
			if err == nil || !strings.Contains(err.Error(), "p/user-orders") || !strings.Contains(err.Error(), tt.want) || strings.Contains(err.Error(), "active") {
				t.Errorf("error %v, want one with the key and %q and without the value", err, tt.want)
			}
		})
	}
}
