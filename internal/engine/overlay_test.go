package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/output"
	"github.com/MoloF/unifraud/internal/rule"
	"github.com/MoloF/unifraud/internal/store"
)

func decodeAny(value string, target any) error {
	return json.Unmarshal([]byte(value), target)
}

// TestEngine_overlaySwap replaces the overlay again and again while batches go
// on. Every version adds a rule of its own that fires on everything, so a
// decision tells by its rules which version it is from.
func TestEngine_overlaySwap(t *testing.T) {
	checkGoroutines(t)
	const size, versions = 20, 25
	memory := newMemory(t, store.Budget{})
	log := newRecordLog("main", "t")
	cfg := loadConfig(t, fmt.Sprintf("engine: {max_batch: %d, workers: 4}\n", size)+
		oneConfig("      - {name: always, when: 'true'}\n", `{}`))
	r := run(t, newEngine(t, cfg, memory, map[string]*recordLog{"main": log}))

	stop := make(chan struct{})
	fed := make(chan int)
	go func() {
		number := 0
		for {
			select {
			case <-stop:
				fed <- number
				return
			default:
			}
			// The loop has its batches whole: a log that is longer than a
			// batch is there all the time.
			next, _, err := positionOf(memory, log)
			if err != nil || int64(number)-next < 3*size {
				bodies := make([]string, size)
				for i := range bodies {
					bodies[i] = fmt.Sprintf(`{"id": "o%d", "at": "2026-03-14T09:26:53.120Z", "user": "u%d", "amount": 1}`, number, number%7)
					number++
				}
				log.add(bodies...)
			}
		}
	}()
	for want := int64(1); want <= versions; want++ {
		overlay := rule.Overlay{Added: []rule.Rule{{Name: fmt.Sprintf("version-%d", want), When: "true"}}, By: "maria"}
		if want%2 == 0 {
			overlay.Disabled = []string{"always"}
		}
		version, err := r.engine.SetOverlay(context.Background(), "user-orders", overlay)
		if err != nil || version != want {
			t.Fatalf("version %d, error %v; want %d", version, err, want)
		}
		// Every version gets a batch or more.
		from := position(t, memory, log)
		waitFor(t, "batch of the version", func() bool { return position(t, memory, log) > from+size })
	}
	close(stop)
	number := <-fed
	waitPosition(t, memory, log)
	r.stop()

	// The offset of a record is in the number of its event, and all batches
	// but the last ones are whole.
	versionOf := make(map[int]int64)
	for _, value := range scan(t, memory, store.KeyPrefix(store.PrefixDecision)) {
		var d output.Decision
		if err := store.DecodeJSON([]byte(value), &d); err != nil {
			t.Fatal(err)
		}
		var offset int
		if _, err := fmt.Sscanf(d.EventID, "o%d", &offset); err != nil {
			t.Fatal(err)
		}
		versionOf[offset] = d.RulesVersion
		want := []string{"always"}
		if d.RulesVersion > 0 {
			want = append(want, fmt.Sprintf("version-%d", d.RulesVersion))
			if d.RulesVersion%2 == 0 {
				want = want[1:]
			}
		}
		if !slices.Equal(d.Rules, want) {
			t.Fatalf("decision of version %d has the rules %q, want %q", d.RulesVersion, d.Rules, want)
		}
	}
	if len(versionOf) != number {
		t.Fatalf("%d decisions on %d records", len(versionOf), number)
	}
	last, seen := int64(0), 0
	for offset := range number {
		version := versionOf[offset]
		if version != last {
			seen++
		}
		if version != last && (version < last || offset%size != 0) {
			t.Fatalf("version %d goes over to %d at the record %d, in the middle of a batch", last, version, offset)
		}
		last = version
	}

	if seen != versions {
		t.Errorf("%d versions gave decisions, want all %d", seen, versions)
	}

	history := scan(t, memory, store.KeyPrefix(store.PrefixOverlayHistory))
	if len(history) != versions {
		t.Errorf("the history has %d versions, want %d", len(history), versions)
	}
	current := scan(t, memory, []byte("r/"))["r/user-orders"]
	if current == "" || current != history[fmt.Sprintf("rh/user-orders/%020d", versions)] {
		t.Errorf("the overlay in force is %s, and the last one of the history is another", current)
	}
	if !strings.Contains(current, `"time":"2026-03-14T12:00:00.000Z"`) || !strings.Contains(current, `"by":"maria"`) {
		t.Errorf("the overlay has not the time of the server or its author: %s", current)
	}

	// A new start goes on from the same version.
	e := newEngine(t, cfg, memory, nil)
	if got := e.setup.pipelines[0].rulesVersion; got != versions {
		t.Errorf("version %d after a new start, want %d", got, versions)
	}
}

func TestEngine_overlayRejected(t *testing.T) {
	checkGoroutines(t)
	memory := newMemory(t, store.Budget{})
	log := newRecordLog("main", "t")
	cfg := loadConfig(t, oneConfig("      - {name: always, when: 'true'}\n", `{}`))
	r := run(t, newEngine(t, cfg, memory, map[string]*recordLog{"main": log}))
	good := rule.Overlay{Added: []rule.Rule{{Name: "night", When: "hour > 0"}}}
	if _, err := r.engine.SetOverlay(context.Background(), "user-orders", good); err != nil {
		t.Fatalf("overlay: %v", err)
	}
	before := dump(t, memory)

	added := func(r rule.Rule) rule.Overlay { return rule.Overlay{Added: []rule.Rule{r}} }
	tests := []struct {
		name     string
		pipeline string
		overlay  rule.Overlay
		// want are the parts of the error.
		want []string
	}{
		{"broken condition", "user-orders", added(rule.Rule{Name: "broken", When: "hour >"}), []string{"rule broken", "(1:"}},
		{"unknown feature", "user-orders", added(rule.Rule{Name: "lost", When: "f.orders_9h > 1"}), []string{"rule lost", "orders_9h"}},
		{"name of the file", "user-orders", added(rule.Rule{Name: "always", When: "true"}), []string{"rule always", "taken"}},
		{"name twice", "user-orders", rule.Overlay{Added: []rule.Rule{{Name: "twin", When: "true"}, {Name: "twin", When: "true"}}}, []string{"rule twin", "taken"}},
		{"unknown name in disabled", "user-orders", rule.Overlay{Disabled: []string{"never"}}, []string{`rule "never"`}},
		{"level none", "user-orders", added(rule.Rule{Name: "quiet", When: "true", Level: event.LevelNone}), []string{"rule quiet", "level"}},
		{"score above 1", "user-orders", added(rule.Rule{Name: "loud", When: "true", Score: pointer(1.5)}), []string{"rule loud", "score"}},
		{"unknown pipeline", "others", good, []string{`pipeline "others"`}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			version, err := r.engine.SetOverlay(context.Background(), tt.pipeline, tt.overlay)
			if err == nil || version != 0 {
				t.Fatalf("version %d, error %v; want an error", version, err)
			}
			for _, want := range tt.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q has no %q", err, want)
				}
			}
			checkDump(t, dump(t, memory), before)
		})
	}

	d := r.decideNext(memory, log, orderBody(9, "10"))
	if d["rules_version"] != 1. || !reflect.DeepEqual(d["rules"], []any{"always", "night"}) {
		t.Errorf("after the refusals: version %v, rules %v; want 1 and the rules of it", d["rules_version"], d["rules"])
	}
	if version, err := r.engine.SetOverlay(context.Background(), "user-orders", rule.Overlay{}); err != nil || version != 2 {
		t.Errorf("version %d, error %v; want 2", version, err)
	}
	r.stop()
}

// TestEngine_taskTooBig gives the engine values that no transaction takes. That
// is the fault of the one who gave them: the task is refused, nothing of it is
// kept, and the engine works on.
func TestEngine_taskTooBig(t *testing.T) {
	checkGoroutines(t)
	ctx := context.Background()
	small := rule.Overlay{Added: []rule.Rule{{Name: "added", When: "true", Reason: "small"}}}
	big := rule.Overlay{Added: []rule.Rule{{Name: "added", When: "true", Reason: strings.Repeat("r", 700_000)}}}
	t.Run("overlay", func(t *testing.T) {
		disk := newDisk(t)
		log := newRecordLog("main", "t")
		r := run(t, newEngine(t, loadConfig(t, oneConfig("", `{}`)), disk, map[string]*recordLog{"main": log}))
		if _, err := r.engine.SetOverlay(ctx, "user-orders", small); err != nil {
			t.Fatal(err)
		}
		before := scan(t, disk, []byte("r"))
		version, err := r.engine.SetOverlay(ctx, "user-orders", big)
		if !errors.Is(err, store.ErrBatchTooBig) || version != 0 {
			t.Errorf("version %d, error %v; want a refusal", version, err)
		}
		checkDump(t, scan(t, disk, []byte("r")), before)
		d := r.decideNext(disk, log, orderBody(9, "1"))
		if reasons := fmt.Sprint(d["reasons"]); d["rules_version"] != 1. || !strings.Contains(reasons, "small") {
			t.Errorf("after the refusal the decision is %v", d)
		}
		// The refused version leaves no gap.
		if version, err := r.engine.SetOverlay(ctx, "user-orders", small); err != nil || version != 2 {
			t.Errorf("version %d, error %v; want 2", version, err)
		}
		r.stop()
	})
	t.Run("override", func(t *testing.T) {
		storage := newProbe(newMemory(t, store.Budget{}))
		log := newRecordLog("main", "t")
		storage.before = func(number int, _ *store.Batch) error {
			if number == 1 {
				return fmt.Errorf("apply: %w", store.ErrBatchTooBig)
			}
			return nil
		}
		r := run(t, newEngine(t, loadConfig(t, oneConfig("      - {name: always, when: 'true'}\n", `{mode: active}`)), storage, map[string]*recordLog{"main": log}))
		if err := r.engine.SetOverride(ctx, "user-orders", Override{Mode: pointer(event.ModeShadow)}); !errors.Is(err, store.ErrBatchTooBig) {
			t.Errorf("error %v, want a refusal", err)
		}
		if d := r.decideNext(storage, log, orderBody(9, "1")); d["mode"] != "active" {
			t.Errorf("after the refusal the decision is %v", d)
		}
		r.stop()
	})
}

// TestEngine_overlayNotWritten has a storage that fails under a control task:
// the one who asked and Run both get the error.
func TestEngine_overlayNotWritten(t *testing.T) {
	checkGoroutines(t)
	for _, tt := range []struct {
		name string
		set  func(p *probe)
	}{
		{"apply", func(p *probe) { p.before = func(int, *store.Batch) error { return errKilled } }},
		{"sync", func(p *probe) { p.onSync = func() error { return errKilled } }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			failing := newProbe(newMemory(t, store.Budget{}))
			tt.set(failing)
			r := run(t, newEngine(t, loadConfig(t, oneConfig("", `{}`)), failing, nil))
			_, err := r.engine.SetOverlay(context.Background(), "user-orders", rule.Overlay{})
			if err == nil || !strings.Contains(err.Error(), errKilled.Error()) {
				t.Errorf("error %v, want the one of the storage", err)
			}
			if err := r.wait(); err == nil || !strings.Contains(err.Error(), errKilled.Error()) {
				t.Errorf("Run returned %v, want the error of the storage", err)
			}
		})
	}
}
