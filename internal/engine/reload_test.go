package engine

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/rule"
	"github.com/MoloF/unifraud/internal/source"
	"github.com/MoloF/unifraud/internal/store"
)

// sourcesConfig is a config of a pipeline and of the given sources; every
// source reads the topic of its name.
func sourcesConfig(sources ...string) string {
	text := "routes:\n  - {name: orders, topics: [\"*\"], event: {id: =body.id, time: =body.at, type: orders.created, entity: {type: user, id: =body.user}}}\n" +
		"pipelines:\n  - {name: user-orders, model: {train: {every: 0}}, entity_type: user}\n"
	if len(sources) == 0 {
		return text
	}
	text += "sources:\n"
	for _, s := range sources {
		text += "  - {type: kafka, brokers: [\"127.0.0.1:1\"], " + s + "}\n"
	}
	return text
}

// scripted is a source that does what the test says. A test tells the sources of
// one name apart by their number.
type scripted struct {
	name   string
	number int
	// run is called with the number.
	run func(ctx context.Context, number int, out chan<- *source.Batch) error
}

func (s *scripted) Name() string          { return s.name }
func (s *scripted) Counts() source.Counts { return source.Counts{DLQ: 1} }
func (s *scripted) Run(ctx context.Context, out chan<- *source.Batch) error {
	return s.run(ctx, s.number, out)
}

// record is a record of a scripted source with an order of its own.
func recordOf(name string, offset int64) event.Record {
	return event.Record{Source: name, Topic: name, Offset: offset, Value: []byte(orderBody(int(offset)%24, "1")), Time: start}
}

// journal is what the sources of a test tell, in order.
type journal struct {
	mu    sync.Mutex
	lines []string
}

func (j *journal) add(format string, args ...any) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.lines = append(j.lines, fmt.Sprintf(format, args...))
}

func (j *journal) all() []string {
	j.mu.Lock()
	defer j.mu.Unlock()
	return append([]string(nil), j.lines...)
}

func (j *journal) has(line string) bool {
	for _, told := range j.all() {
		if told == line {
			return true
		}
	}
	return false
}

// TestEngine_reloadSource changes the sources of a config while one of them is
// slow to stop. Its batch that comes after the change is not processed; the
// next source of the name reads only after its end; the loop works on.
func TestEngine_reloadSource(t *testing.T) {
	changes := []struct {
		name string
		// steps are the descriptions of the source "main" one after another;
		// empty means a config without it.
		steps []string
	}{
		{"changed", []string{"name: main, topics: [main], group: b"}},
		{"changed twice", []string{"name: main, topics: [main], group: b", "name: main, topics: [main], group: c"}},
		{"gone and back", []string{"", "name: main, topics: [main]"}},
		{"back and gone", []string{"", "name: main, topics: [main]", ""}},
		{"other topics", []string{"name: main, topics: [main, more]"}},
	}
	for _, tt := range changes {
		t.Run(tt.name, func(t *testing.T) {
			checkGoroutines(t)
			memory := newMemory(t, store.Budget{})
			told := &journal{}
			reading, stopped, finish := make(chan struct{}), make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(finish) })
			created := 0
			o := options(loadConfig(t, sourcesConfig("name: main, topics: [main]", "name: side, topics: [side]")), memory, nil, &logBuffer{})
			side := newRecordLog("side", "side")
			o.NewSource = func(described *config.Source, topics []string, options source.Options) (source.Source, error) {
				if described.Name == "side" {
					return &stream{name: "side", store: options.Store, records: side, size: 10}, nil
				}
				created++
				return &scripted{name: "main", number: created, run: func(ctx context.Context, number int, out chan<- *source.Batch) error {
					told.add("%d starts", number)
					defer told.add("%d ends", number)
					if number > 1 {
						next, _, err := source.ReadPosition(ctx, memory, "main", "main", 0)
						told.add("%d reads from %d, error %v", number, next, err)
						<-ctx.Done()
						return nil
					}
					// The batch is handed over while the source works, and
					// comes to the loop when it is stopped already.
					handed := make(chan *source.Batch)
					answer := make(chan error, 1)
					go func() {
						_, err := source.NewBatch("main", nil, []event.Record{recordOf("main", 5)}).Deliver(ctx, handed)
						answer <- err
					}()
					b := <-handed
					close(reading)
					<-ctx.Done()
					close(stopped)
					<-finish
					out <- b
					told.add("%d has the answer %v", number, <-answer)
					return nil
				}}, nil
			}
			e, err := New(context.Background(), o)
			if err != nil {
				t.Fatal(err)
			}
			r := run(t, e)
			defer release()
			receive(t, "source at work", reading)

			for _, step := range tt.steps {
				sources := []string{"name: side, topics: [side]"}
				if step != "" {
					sources = append(sources, step)
				}
				if err := e.Reload(context.Background(), loadConfig(t, sourcesConfig(sources...))); err != nil {
					t.Fatalf("reload: %v", err)
				}
			}
			receive(t, "end of the first source", stopped)
			// The loop does not wait for the source that is slow to stop.
			side.add(orderBody(1, "1"))
			waitPosition(t, memory, side)
			if lines := told.all(); !reflect.DeepEqual(lines, []string{"1 starts"}) {
				t.Errorf("before the end of the first source: %q", lines)
			}

			release()
			last := tt.steps[len(tt.steps)-1]
			want := []string{"1 starts", "1 has the answer " + source.ErrNotTaken.Error(), "1 ends"}
			if last != "" {
				// The sources in between never start: they are stopped
				// while they wait.
				want = append(want, fmt.Sprintf("%d starts", created), fmt.Sprintf("%d reads from 0, error <nil>", created))
			}
			waitFor(t, fmt.Sprintf("line %q", want[len(want)-1]), func() bool { return told.has(want[len(want)-1]) })
			if lines := told.all(); !reflect.DeepEqual(lines, want) {
				t.Errorf("the sources told %q, want %q", lines, want)
			}
			if got := scan(t, memory, []byte("o/main/")); len(got) != 0 {
				t.Errorf("the batch of the stopped source has moved the position: %v", got)
			}
			r.stop()
			if got := len(scan(t, memory, []byte("s/"))); got != 1 {
				t.Errorf("%d states, want the one of the source that works", got)
			}
		})
	}
}

// TestEngine_reloadKeepsSources has configs that change nothing of a source:
// it works on, and so does the HTTP intake.
func TestEngine_reloadKeepsSources(t *testing.T) {
	checkGoroutines(t)
	memory := newMemory(t, store.Budget{})
	log := newRecordLog("main", "main")
	created := 0
	o := options(loadConfig(t, sourcesConfig("name: main")), memory, nil, &logBuffer{})
	o.NewSource = func(_ *config.Source, topics []string, options source.Options) (source.Source, error) {
		created++
		return &stream{name: "main", store: options.Store, records: log, size: 10}, nil
	}
	e, err := New(context.Background(), o)
	if err != nil {
		t.Fatal(err)
	}
	r := run(t, e)
	server := serve(t, e)
	for i, text := range []string{
		sourcesConfig("name: main"),
		strings.Replace(sourcesConfig("name: main"), "entity_type: user", "entity_type: user, dedup: 3", 1),
	} {
		if err := e.Reload(context.Background(), loadConfig(t, text)); err != nil {
			t.Fatal(err)
		}
		log.add(orderBody(i, "1"))
		waitPosition(t, memory, log)
		if status, body, err := post(server, "t", orderBody(i+5, "1")); err != nil || status != 200 {
			t.Errorf("answer %d %s, error %v", status, body, err)
		}
	}
	if created != 1 {
		t.Errorf("%d sources are made, want 1", created)
	}
	// The topics of the source come from the routes: another route is
	// another subscription.
	if err := e.Reload(context.Background(), loadConfig(t, strings.Replace(sourcesConfig("name: main"), `["*"]`, `["*", more]`, 1))); err != nil {
		t.Fatal(err)
	}
	if created != 2 {
		t.Errorf("%d sources are made after a change of the subscription, want 2", created)
	}
	r.stop()
	if got := e.Counts().Sources["main"].Records; got != 2 {
		t.Errorf("%d records are counted, want 2", got)
	}
}

// TestEngine_reloadSeries reloads two configs in turn many times: no goroutines
// and no slots are left behind, and every record is processed once.
func TestEngine_reloadSeries(t *testing.T) {
	checkGoroutines(t)
	memory := newMemory(t, store.Budget{})
	logs := map[string]*recordLog{"main": newRecordLog("main", "main"), "side": newRecordLog("side", "side")}
	configs := []*config.Config{
		loadConfig(t, sourcesConfig("name: main, group: a", "name: side")),
		loadConfig(t, sourcesConfig("name: main, group: b")),
		loadConfig(t, sourcesConfig("name: side, group: c")),
	}
	e := newEngine(t, configs[0], memory, logs)
	r := run(t, e)
	const rounds = 60
	for i := range rounds {
		if err := e.Reload(context.Background(), configs[i%len(configs)]); err != nil {
			t.Fatal(err)
		}
		for name, log := range logs {
			log.add(fmt.Sprintf(`{"id": "%s-%d", "at": "2026-03-14T09:26:53Z", "user": "u1"}`, name, i))
		}
	}
	if err := e.Reload(context.Background(), configs[0]); err != nil {
		t.Fatal(err)
	}
	for _, log := range logs {
		waitPosition(t, memory, log)
	}
	// Two sources, the intake, the watchdog, the training, Run and the wait of a
	// source that is on its way out.
	waitFor(t, "end of the old sources", func() bool { return len(goroutines()) <= 6 })
	r.stop()
	if got := len(e.slots); got != 2 {
		t.Errorf("%d slots are kept, want 2", got)
	}
	hours := scan(t, memory, []byte("n/"))
	if want := fmt.Sprintf(`{"v":1,"events":%d,"none":%[1]d,"flag":0,"act":0,"raw_flag":0,"raw_act":0}`, 2*rounds); hours["n/user-orders/2026031409"] != want {
		t.Errorf("counters %s, want %s: a record is lost or processed twice", hours["n/user-orders/2026031409"], want)
	}
}

// versionConfig is a config whose route, feature and rule carry its number.
func versionConfig(t *testing.T, maxBatch, number int) *config.Config {
	t.Helper()
	return loadConfig(t, fmt.Sprintf(`engine: {max_batch: %d, workers: 4}
sources:
  - {name: main, type: kafka, brokers: ["127.0.0.1:1"], topics: [t]}
routes:
  - {name: orders-%d, topics: [t], event: {id: =body.id, time: =body.at, type: orders.v%[2]d, entity: {type: user, id: =body.user}}}
pipelines:
  - name: user-orders
    entity_type: user
    model: {train: {every: 0}}
    features:
      - {name: count_v%[2]d, agg: count, window: 1h}
    rules:
      - {name: rule-%[2]d, when: f.count_v%[2]d > 0}
`, maxBatch, number))
}

// TestEngine_reload replaces the rules and the routes while batches go on: a
// batch is processed by one config whole.
func TestEngine_reload(t *testing.T) {
	checkGoroutines(t)
	const size = 20
	version := func(n int) *config.Config { return versionConfig(t, size, n) }
	memory := newMemory(t, store.Budget{})
	log := newRecordLog("main", "t")
	e := newEngine(t, version(0), memory, map[string]*recordLog{"main": log})
	r := run(t, e)
	const versions = 12
	number := 0
	for n := range versions {
		if n > 0 {
			if err := e.Reload(context.Background(), version(n)); err != nil {
				t.Fatal(err)
			}
		}
		for range 3 {
			bodies := make([]string, size)
			for i := range bodies {
				bodies[i] = fmt.Sprintf(`{"id": "%d", "at": "2026-03-14T09:26:53.120Z", "user": "u%d"}`, number, number%7)
				number++
			}
			log.add(bodies...)
		}
		// The next config comes in the middle of these batches.
		waitFor(t, "first batch of the config", func() bool { return position(t, memory, log) > int64(number-3*size) })
	}
	waitPosition(t, memory, log)
	r.stop()

	of := make([]string, number)
	for _, value := range scan(t, memory, store.KeyPrefix(store.PrefixDecision)) {
		var d struct {
			EventID   string             `json:"event_id"`
			EventType string             `json:"event_type"`
			Rules     []string           `json:"rules"`
			Features  map[string]float64 `json:"features"`
		}
		if err := decodeAny(value, &d); err != nil {
			t.Fatal(err)
		}
		n := strings.TrimPrefix(d.EventType, "orders.v")
		if _, ok := d.Features["count_v"+n]; !ok || len(d.Features) != 1 || !reflect.DeepEqual(d.Rules, []string{"rule-" + n}) {
			t.Fatalf("the decision %+v is of two configs", d)
		}
		var offset int
		if _, err := fmt.Sscan(d.EventID, &offset); err != nil {
			t.Fatal(err)
		}
		of[offset] = n
	}
	for offset := range of {
		if of[offset] == "" {
			t.Fatalf("no decision on the record %d", offset)
		}
		if offset%size != 0 && of[offset] != of[offset-1] {
			t.Fatalf("the config changes from %s to %s at the record %d, in the middle of a batch", of[offset-1], of[offset], offset)
		}
	}
}

// TestEngine_reloadInBatch has a config that comes when the first part of a
// batch is on its way to the storage and the other records are not read yet:
// they are read by the former config too.
func TestEngine_reloadInBatch(t *testing.T) {
	checkGoroutines(t)
	const records = 20
	storage := newProbe(newMemory(t, store.Budget{Ops: 1}))
	held := newGate(storage)
	lift := sync.OnceFunc(held.lift)
	defer lift()
	r := run(t, newEngine(t, versionConfig(t, 2, 0), storage, nil))
	bodies := make([]string, records)
	for i := range bodies {
		bodies[i] = fmt.Sprintf(`{"id": "%d", "at": "2026-03-14T09:26:53.120Z", "user": "u%d"}`, i, i%7)
	}
	batch, _ := newRecordLog("main", "t", bodies...).from(0, records)
	written, reloaded := make(chan error, 1), make(chan error, 1)
	go func() {
		_, err := source.NewBatch("main", nil, batch).Deliver(context.Background(), r.engine.batches)
		written <- err
	}()
	receive(t, "first part in the storage", held.held)
	go func() { reloaded <- r.engine.Reload(context.Background(), versionConfig(t, 2, 1)) }()
	waitFor(t, "reload at the loop", func() bool {
		return strings.Contains(strings.Join(goroutines(), "\n"), "engine.(*Engine).do(")
	})
	held.release <- struct{}{}
	receive(t, "second part in the storage", held.held)
	select {
	case err := <-reloaded:
		t.Fatalf("the config is taken in the middle of a batch, error %v", err)
	default:
	}
	lift()
	for what, answer := range map[string]chan error{"batch": written, "reload": reloaded} {
		if err := receive(t, what, answer); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}
	r.stop()
	decisions := scan(t, storage, store.KeyPrefix(store.PrefixDecision))
	if len(decisions) != records {
		t.Errorf("%d decisions on %d records", len(decisions), records)
	}
	for key, value := range decisions {
		if !strings.Contains(value, `"event_type":"orders.v0"`) || !strings.Contains(value, `"rules":["rule-0"]`) {
			t.Errorf("%s: the decision %s is not of the former config", key, value)
		}
	}
}

// TestEngine_reloadRefused has configs that do not fit what is in the storage or
// what only a new start changes: nothing of them is taken.
func TestEngine_reloadRefused(t *testing.T) {
	checkGoroutines(t)
	const base = "      - {name: always, when: 'true'}\n"
	memory := newMemory(t, store.Budget{})
	log := newRecordLog("main", "t")
	broken := errors.New("no such file")
	o := options(loadConfig(t, oneConfig(base, `{flag_at: 0.5}`)), memory, map[string]*recordLog{"main": log}, &logBuffer{})
	newStream := o.NewSource
	o.NewSource = func(described *config.Source, topics []string, options source.Options) (source.Source, error) {
		if described.Group == "broken" {
			return nil, broken
		}
		return newStream(described, topics, options)
	}
	e, err := New(context.Background(), o)
	if err != nil {
		t.Fatal(err)
	}
	r := run(t, e)
	ctx := context.Background()
	overlay := rule.Overlay{Added: []rule.Rule{{Name: "added", When: "f.orders_1h > 0"}}, Disabled: []string{"always"}}
	if _, err := e.SetOverlay(ctx, "user-orders", overlay); err != nil {
		t.Fatal(err)
	}
	if err := e.SetOverride(ctx, "user-orders", Override{ActAt: pointer(0.6)}); err != nil {
		t.Fatal(err)
	}
	good := oneConfig(base, `{flag_at: 0.5}`)
	tests := []struct {
		name, text string
		want       []string
	}{
		{"name of an added rule", oneConfig(base+"      - {name: added, when: 'true'}\n", `{flag_at: 0.5}`), []string{"pipeline user-orders", "rule added"}},
		{"no feature of an added rule", strings.Replace(good, "orders_1h", "orders_2h", 1), []string{"rule added", "orders_1h"}},
		{"flag_at above act_at of the override", oneConfig(base, `{flag_at: 0.7}`), []string{"pipeline user-orders", "policy.flag_at"}},
		{"engine", "engine: {workers: 3, linger: 1s}\n" + good, []string{"engine.workers", "engine.linger", "restart"}},
		{"token", "server: {admin_token: my-secret}\n" + good, []string{"server.admin_token"}},
		{"source", strings.Replace(good, "topics: [t]}", "topics: [t], group: broken}", 1), []string{broken.Error()}},
	}
	setup, slots, feeds := e.setup, e.slots["main"], e.feeds
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := e.Reload(ctx, loadConfig(t, tt.text))
			if err == nil {
				t.Fatal("the config is taken")
			}
			for _, want := range tt.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q has no %q", err, want)
				}
			}
			if strings.Contains(err.Error(), "my-secret") {
				t.Errorf("the error has a secret: %v", err)
			}
			if e.setup != setup || e.slots["main"] != slots || !reflect.DeepEqual(e.feeds, feeds) {
				t.Error("something of the config is taken")
			}
		})
	}
	d := r.decideNext(memory, log, orderBody(9, "1"))
	if d == nil || !reflect.DeepEqual(d["rules"], []any{"added"}) || d["rules_version"] != 1. {
		t.Errorf("after the refusals the decision is %v", d)
	}

	// A rule that is off by the overlay may go from the file.
	if err := e.Reload(ctx, loadConfig(t, oneConfig("", `{flag_at: 0.5}`))); err != nil {
		t.Errorf("a file without a rule that is off: %v", err)
	}
	r.stop()
	if err := e.Reload(ctx, loadConfig(t, good)); !errors.Is(err, errStopped) {
		t.Errorf("after the stop: error %v, want %v", err, errStopped)
	}
	// A new start with the same storage has the overlay of a rule that is
	// not in the file any more.
	if _, err := New(ctx, options(loadConfig(t, oneConfig("", `{flag_at: 0.5}`)), memory, nil, &logBuffer{})); err != nil {
		t.Errorf("a new start: %v", err)
	}
}

// TestEngine_reloadPipelines takes a pipeline out of the config and brings it
// back: its overlay and override are read from the storage again, and a value
// that does not read refuses the config.
func TestEngine_reloadPipelines(t *testing.T) {
	checkGoroutines(t)
	ctx := context.Background()
	memory := newMemory(t, store.Budget{})
	with := loadConfig(t, sourcesConfig()+"  - {name: others, model: {train: {every: 0}}, entity_type: user}\n")
	without := loadConfig(t, sourcesConfig())
	e := newEngine(t, with, memory, nil)
	r := run(t, e)
	if _, err := e.SetOverlay(ctx, "others", rule.Overlay{Added: []rule.Rule{{Name: "a", When: "true"}}}); err != nil {
		t.Fatal(err)
	}
	if err := e.SetOverride(ctx, "others", Override{Mode: pointer(event.ModeActive)}); err != nil {
		t.Fatal(err)
	}
	for _, cfg := range []*config.Config{without, with} {
		if err := e.Reload(ctx, cfg); err != nil {
			t.Fatal(err)
		}
	}
	server := serve(t, e)
	if status, body, err := post(server, "t?sync=1", orderBody(9, "1")); err != nil || status != 200 || !strings.Contains(body, `"mode":"active","action":"review","rules":["a"]`) {
		t.Errorf("answer %d %s, error %v; want a decision by the overlay and the override", status, body, err)
	}
	if _, ok := e.Counts().Pipelines["others"]; !ok {
		t.Error("the pipeline that came back is not counted")
	}
	if err := e.Reload(ctx, without); err != nil {
		t.Fatal(err)
	}
	writes := store.NewBatch()
	writes.Put([]byte("p/others"), []byte(`{"v":1`))
	if err := memory.Apply(ctx, writes); err != nil {
		t.Fatal(err)
	}
	if err := e.Reload(ctx, with); err == nil || !strings.Contains(err.Error(), "p/others") {
		t.Errorf("error %v, want one with the key p/others", err)
	}
	r.stop()
}

// TestEngine_taskWaits has a caller that gives up while the loop is busy: the
// task is not performed. One whose task is taken waits for its end.
func TestEngine_taskWaits(t *testing.T) {
	checkGoroutines(t)
	storage := newProbe(newMemory(t, store.Budget{}))
	held := newGate(storage)
	defer held.lift()
	log := newRecordLog("main", "t", orderBody(1, "1"))
	r := run(t, newEngine(t, loadConfig(t, oneConfig("", `{}`)), storage, map[string]*recordLog{"main": log}))
	receive(t, "batch in the storage", held.held)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if err := r.engine.SetOverride(ctx, "user-orders", Override{ActAt: pointer(1.0)}); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("error %v, want the deadline of the caller", err)
	}
	held.release <- struct{}{}
	waitPosition(t, storage, log)

	ctx, cancel = context.WithCancel(context.Background())
	answer := make(chan error, 1)
	go func() { answer <- r.engine.SetOverride(ctx, "user-orders", Override{ActAt: pointer(1.0)}) }()
	receive(t, "override in the storage", held.held)
	cancel()
	held.release <- struct{}{}
	if err := receive(t, "answer", answer); err != nil {
		t.Errorf("error %v of a task that is performed", err)
	}
	if got := len(scan(t, storage, []byte("p/"))); got != 1 {
		t.Errorf("%d overrides, want 1", got)
	}
	r.stop()
}

// TestChangedKeys changes every field of the sections that hold until a new
// start, one by one: a field that the check does not know would be changed in
// silence.
func TestChangedKeys(t *testing.T) {
	keys := make(map[string]bool)
	for _, section := range []string{"Server", "Storage", "Engine"} {
		fields := reflect.TypeOf(config.Config{})
		described, _ := fields.FieldByName(section)
		for i := range described.Type.NumField() {
			old, next := &config.Config{}, &config.Config{}
			field := reflect.ValueOf(next).Elem().FieldByName(section).Field(i)
			switch field.Kind() {
			case reflect.String:
				field.SetString("x")
			case reflect.Bool:
				field.SetBool(true)
			default:
				field.SetInt(7)
			}
			changed := changedKeys(old, next)
			if len(changed) != 1 || !strings.HasPrefix(changed[0], strings.ToLower(section)+".") || keys[changed[0]] {
				t.Errorf("a change of %s.%s gives the keys %q", section, described.Type.Field(i).Name, changed)
				continue
			}
			keys[changed[0]] = true
		}
	}
	if same := changedKeys(&config.Config{}, &config.Config{}); len(same) != 0 {
		t.Errorf("no change gives the keys %q", same)
	}
}
