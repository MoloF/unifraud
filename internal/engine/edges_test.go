package engine

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"net"
	"net/http"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/output"
	"github.com/MoloF/unifraud/internal/rule"
	"github.com/MoloF/unifraud/internal/source"
	"github.com/MoloF/unifraud/internal/store"
)

// everyRule is the rule of a config that fires on every event.
const everyRule = "      - {name: always, when: 'true'}\n"

// TestNew_workers has the numbers of workers of the config: zero, which is the
// default, means one for each processor the process may take.
func TestNew_workers(t *testing.T) {
	for text, want := range map[string]int{"": runtime.GOMAXPROCS(0), "engine: {workers: 0}\n": runtime.GOMAXPROCS(0), "engine: {workers: 3}\n": 3} {
		if got := newEngine(t, loadConfig(t, text+oneConfig("", `{}`)), newMemory(t, store.Budget{}), nil).workers; got != want {
			t.Errorf("%d workers with %q, want %d", got, text, want)
		}
	}
}

// TestEngine_lifetimes moves the clock of the storage over the lifetimes of the
// config: a decision goes with its index, a record of the DLQ goes by a time of
// its own, and what the engine works by stays forever.
func TestEngine_lifetimes(t *testing.T) {
	const kinds = "d de n o q s"
	tests := []struct {
		name    string
		storage string
		// left are the kinds of keys after 59 minutes, 61 minutes and 121
		// minutes.
		left [3]string
	}{
		{"decisions live longer", "{decision_ttl: 2h, dlq_ttl: 1h}", [3]string{kinds, "d de n o s", "n o s"}},
		{"dead letters live longer", "{decision_ttl: 1h, dlq_ttl: 2h}", [3]string{kinds, "n o q s", "n o s"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			watch := &clock{now: serverTime}
			memory := store.NewMemory(store.Budget{}, watch.Now)
			defer memory.Close()
			e := newEngine(t, loadConfig(t, "storage: "+tt.storage+"\n"+oneConfig(everyRule, `{}`)), memory, nil)
			if err := feedAll(e, memory, newRecordLog("main", "t", orderBody(1, "1"), `{"id": "broken"}`), 10); err != nil {
				t.Fatal(err)
			}
			for i, after := range []time.Duration{59 * time.Minute, 2 * time.Minute, time.Hour} {
				watch.add(after)
				found := make(map[string]bool)
				for key := range dump(t, memory) {
					kind, _, _ := strings.Cut(key, "/")
					found[kind] = true
				}
				var left []string
				for _, kind := range strings.Fields(kinds) {
					if found[kind] {
						left = append(left, kind)
					}
				}
				if got := strings.Join(left, " "); got != tt.left[i] {
					t.Errorf("%v after the batch the storage has %q, want %q", watch.Now().Sub(serverTime), got, tt.left[i])
				}
			}
		})
	}
}

// decideAt gives the time at which the storage has a decision on an event of a
// time, given as it stands in the record, and false when the record went to the
// DLQ instead.
func decideAt(t *testing.T, at string) (time.Time, bool) {
	t.Helper()
	memory := newMemory(t, store.Budget{})
	e := newEngine(t, loadConfig(t, oneConfig(everyRule, `{}`)), memory, nil)
	body := fmt.Sprintf(`{"id": "o1", "at": %s, "user": "u1", "amount": 1}`, at)
	if err := feedAll(e, memory, newRecordLog("main", "t", body), 10); err != nil {
		t.Fatalf("the loop ends on the time %s: %v", at, err)
	}
	stored := scan(t, memory, store.KeyPrefix(store.PrefixDecision, "user-orders"))
	if failed := scan(t, memory, store.KeyPrefix(store.PrefixDLQ)); len(stored)+len(failed) != 1 {
		t.Fatalf("%d decisions and %d records in the DLQ, want one of the two", len(stored), len(failed))
	}
	for key, value := range stored {
		id := strings.TrimPrefix(key, "d/user-orders/")
		var message struct {
			Time string `json:"time"`
		}
		if err := json.Unmarshal([]byte(value), &message); err != nil {
			t.Fatalf("decode %s: %v", value, err)
		}
		if _, err := time.Parse(time.RFC3339, message.Time); err != nil {
			t.Errorf("the message has the time %q, and it is not RFC 3339: %v", message.Time, err)
		}
		d, found, err := ReadDecision(context.Background(), memory, "user-orders", id)
		if err != nil || !found {
			t.Fatalf("the decision %s does not read back: found %t, error %v", id, found, err)
		}
		return d.Time.Time, true
	}
	return time.Time{}, false
}

// TestReadDecision_anyTime has events of the times at the borders of what a
// record may hold: the decision on each reads back with the same time.
func TestReadDecision_anyTime(t *testing.T) {
	for _, tt := range []struct {
		at   string
		want time.Time
	}{
		{`0`, time.Unix(0, 0)},
		{`-1`, time.Unix(-1, 0)},
		{`-0.001`, time.UnixMilli(-1)},
		{`"1969-12-31T23:59:59.999Z"`, time.UnixMilli(-1)},
		{`"0001-01-01"`, time.Time{}},
		{`"0000-01-01"`, time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC)},
		{`"9999-12-31T23:59:59.999Z"`, time.Date(9999, 12, 31, 23, 59, 59, 999_000_000, time.UTC)},
		{`99999999999`, time.Unix(99_999_999_999, 0)},
		{`9223372036854775807`, time.Unix(0, math.MaxInt64).Truncate(time.Millisecond)},
	} {
		t.Run(tt.at, func(t *testing.T) {
			if got, found := decideAt(t, tt.at); !found || !got.Equal(tt.want) {
				t.Errorf("a decision: %t, its time %v, want %v", found, got, tt.want.UTC())
			}
		})
	}
}

// TestReadDecision_beforeYearZero has a Unix time that a record may hold and
// whose year is below zero: RFC 3339 has no form for it. Either the record goes
// to the DLQ, or its decision is one that the readers of messages and the engine
// itself understand.
func TestReadDecision_beforeYearZero(t *testing.T) {
	for _, at := range []string{`-62200000000`, `-99999999999`} {
		t.Run(at, func(t *testing.T) { decideAt(t, at) })
	}
}

// TestEngine_unusualValues sends what an odd sender may send to a storage on
// the disk. Nothing ends the loop, and the records after it are processed.
func TestEngine_unusualValues(t *testing.T) {
	checkGoroutines(t)
	pipeline := "p" + strings.Repeat("x", 62)
	link := strings.Repeat("k", 255)
	cfg := loadConfig(t, `engine: {workers: 3, max_batch: 4}
sources:
  - {name: main, type: kafka, brokers: ["127.0.0.1:1"], topics: [t]}
routes:
  - name: orders
    topics: [t]
    when: body.lines == nil
    event:
      id: =body.id
      time: =body.at
      type: orders.created
      entity: {type: user, id: =body.user}
      attrs: {amount: =body.amount, rest: =body}
      links: {`+link+`: =body.shop}
  - name: lines
    topics: [t]
    when: body.lines != nil
    foreach: body.lines
    event: {id: =item.id, time: =body.at, type: orders.line, entity: {type: user, id: =body.user}, attrs: {amount: =item.amount}}
pipelines:
  - name: `+pipeline+`
    key: links.`+link+`
    model: {train: {every: 0}}
    features: &features
      - {name: amount_1h, agg: sum, value: e.amount, window: 1h}
      - {name: infinite, expr: f.amount_1h / 0}
      - {name: undefined, expr: 0.0 / 0}
    rules: &rules
      - {name: over, when: f.infinite > 0}
      - {name: undefined, when: f.undefined == f.undefined}
      - {name: divided, when: e.amount / 0 > 1, score: 1}
      - {name: deep, when: e.rest.none.none == 1}
      - {name: rest, when: e.amount % 0 == 1}
    policy: {mode: active}
  - {name: users, model: {train: {every: 0}}, entity_type: user, features: *features, rules: *rules, policy: {mode: active}}
`)
	// A part of a key takes three bytes for "/" and "%".
	longest := strings.Repeat("/", 100) + strings.Repeat("%", 100) + strings.Repeat("a", 64_000-600)
	order := func(id, user, shop, amount string) string {
		return fmt.Sprintf(`{"id": %s, "at": "2026-03-14T09:26:53Z", "user": %s, "shop": %s, "amount": %s}`, id, user, shop, amount)
	}
	tests := []struct {
		name string
		body string
		// want is the number of new events, or -1 for a record that goes
		// to the DLQ.
		want int
	}{
		{"longest keys", order(`"1"`, `"`+longest+`"`, `"`+longest+`"`, `1`), 1},
		{"keys over the limit", order(`"2"`, `"`+longest+`a"`, `"`+longest+`"`, `1`), -1},
		{"empty entity", order(`"3"`, `""`, `"s"`, `1`), -1},
		{"empty link", order(`"4"`, `"u"`, `""`, `1`), 1},
		{"no link", order(`"5"`, `"u"`, `null`, `1`), 1},
		{"NUL and line breaks", order(`"6"`, `"\u0000\n\r\u2028"`, `"\u0000"`, `1`), 1},
		{"half of a surrogate pair", order(`"7"`, `"\ud800"`, `"\udfff"`, `1`), 1},
		{"greatest number", order(`"8"`, `"u"`, `"s"`, `1.7976931348623157e308`), 1},
		{"sum over the greatest number", order(`"9"`, `"u"`, `"s"`, `1.7976931348623157e308`), 1},
		{"least number", order(`"10"`, `"u"`, `"s"`, `-1.7976931348623157e308`), 1},
		{"number no float holds", order(`"11"`, `"u"`, `"s"`, `1e999`), -1},
		{"integer over 64 bits", order(`"12"`, `"u"`, `"s"`, `123456789012345678901234567890`), 1},
		{"zero below zero", order(`"13"`, `"u"`, `"s"`, `-0.0`), 1},
		{"amount of another type", order(`"14"`, `"u"`, `"s"`, `{"a": [1]}`), 1},
		{"empty foreach", `{"lines": [], "at": 1, "user": "u"}`, 0},
		{"foreach of nothing", `{"lines": [null, {}], "at": 1, "user": "u"}`, -1},
		{"foreach of another type", `{"lines": "abc", "at": 1, "user": "u"}`, -1},
		{"empty body", ``, 0},
		{"null", `null`, -1},
		{"list", `[]`, -1},
		{"not JSON", "\xff\xfe\x00", -1},
		{"two values", `{} {}`, -1},
	}
	storage := newDisk(t)
	log := newRecordLog("main", "t")
	r := run(t, newEngine(t, cfg, storage, nil))
	send := func(t *testing.T, offset int, body string) source.Result {
		t.Helper()
		log.add(body)
		records, _ := log.from(int64(offset), 1)
		results, err := source.NewBatch("main", nil, records).Deliver(context.Background(), r.engine.batches)
		if err != nil {
			t.Fatalf("the engine does not take the record: %v", err)
		}
		return results[0]
	}
	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := send(t, i, tt.body)
			t.Logf("outcome %d, %d events, error %v", result.Outcome, result.Events, result.Err)
			if failed := result.Err != nil; failed != (tt.want < 0) {
				t.Errorf("the record gives the error %v, want one: %t", result.Err, tt.want < 0)
			}
			if tt.want >= 0 && result.Events != tt.want {
				t.Errorf("%d events, want %d", result.Events, tt.want)
			}
		})
	}
	if result := send(t, len(tests), order(`"last"`, `"u"`, `"s"`, `1`)); result.Events != 1 {
		t.Errorf("the last record gives %+v, want an event", result)
	}
	r.stop()

	stored := scan(t, storage, store.KeyPrefix(store.PrefixDecision))
	if len(stored) < 10 {
		t.Errorf("%d decisions are stored; the test checks too little", len(stored))
	}
	for key := range stored {
		parts := strings.Split(key, "/")
		d, found, err := ReadDecision(context.Background(), storage, parts[1], parts[2])
		if err != nil || !found {
			t.Fatalf("the decision %s does not read back: found %t, error %v", parts[2], found, err)
		}
		for name, value := range d.Features {
			if math.IsNaN(value) || math.IsInf(value, 0) {
				t.Errorf("the decision %s has %s = %v", d.ID, name, value)
			}
		}
	}
	// Another process goes on from the same storage.
	again := run(t, newEngine(t, cfg, storage, map[string]*recordLog{"main": log}))
	log.add(order(`"next"`, `"`+longest+`"`, `"`+longest+`"`, `1`))
	waitPosition(t, storage, log)
	again.stop()
}

// TestLoop_committedAtTheEnd has batches that are one chunk each: the values in
// memory that stand for uncommitted ones go at the end of a batch as well, or
// the engine would hold every state it ever had. They are seen to go because
// the next batch reads the storage again.
func TestLoop_committedAtTheEnd(t *testing.T) {
	counting := &countingGet{Store: newMemory(t, store.Budget{}), reads: make(map[string]int)}
	e := newEngine(t, loadConfig(t, "engine: {workers: 1}\nstorage: {cache_entities: 1}\n"+oneConfig("", `{}`)), counting, nil)
	body := func(number int) string {
		return fmt.Sprintf(`{"id": "o%d", "at": "2026-03-14T09:26:53Z", "user": "u%d", "amount": 1}`, number, number%2)
	}
	const batches = 6
	for number := range batches {
		// Both users are in every batch, and the cache has a place for one.
		log := newRecordLog("main", "t", body(2*number), body(2*number+1))
		records, _ := log.from(0, 2)
		if err := e.process(context.Background(), source.NewBatch("main", nil, records)); err != nil {
			t.Fatal(err)
		}
	}
	if counting.reads["s/"] != 2*batches || counting.reads["n/"] != batches {
		t.Errorf("%d reads of states and %d of hours, want %d and %d", counting.reads["s/"], counting.reads["n/"], 2*batches, batches)
	}
}

// TestLoop_startsWithRecords has a batch with the start of a partition that has
// no records in it: the position is written along with the records.
func TestLoop_startsWithRecords(t *testing.T) {
	memory := newMemory(t, store.Budget{})
	e := newEngine(t, loadConfig(t, oneConfig("", `{}`)), memory, nil)
	log := newRecordLog("main", "t", orderBody(1, "1"))
	records, _ := log.from(0, 1)
	starts := []source.Position{{Topic: "t", Partition: 0, Next: 0}, {Topic: "t", Partition: 1, Next: 40}}
	if err := e.process(context.Background(), source.NewBatch("main", starts, records)); err != nil {
		t.Fatal(err)
	}
	for partition, want := range []int64{1, 40} {
		next, found, err := source.ReadPosition(context.Background(), memory, "main", "t", int32(partition))
		if err != nil || !found || next != want {
			t.Errorf("partition %d: position %d, found %t, error %v; want %d", partition, next, found, err, want)
		}
	}
}

// TestEngine_reloadKeepsVersion replaces the config between two overlays: the
// overlay and its version go over to the new config, and the next version
// takes no key of the history that is taken.
func TestEngine_reloadKeepsVersion(t *testing.T) {
	checkGoroutines(t)
	memory := newMemory(t, store.Budget{})
	log := newRecordLog("main", "t")
	text := oneConfig(everyRule, `{}`)
	r := run(t, newEngine(t, loadConfig(t, text), memory, map[string]*recordLog{"main": log}))
	overlay := func(name string, want int64) {
		t.Helper()
		version, err := r.engine.SetOverlay(context.Background(), "user-orders", rule.Overlay{Added: []rule.Rule{{Name: name, When: "true"}}})
		if err != nil || version != want {
			t.Fatalf("version %d, error %v; want %d", version, err, want)
		}
	}
	overlay("first", 1)
	overlay("second", 2)
	if err := r.engine.Reload(context.Background(), loadConfig(t, text+"  - {name: others, model: {train: {every: 0}}, entity_type: user}\n")); err != nil {
		t.Fatalf("reload: %v", err)
	}
	if d := r.decideNext(memory, log, orderBody(1, "1")); d["rules_version"] != 2. || fmt.Sprint(d["rules"]) != "[always second]" {
		t.Errorf("after the reload: version %v, rules %v; want 2 and [always second]", d["rules_version"], d["rules"])
	}
	overlay("third", 3)
	if history := scan(t, memory, store.KeyPrefix(store.PrefixOverlayHistory)); len(history) != 3 {
		t.Errorf("the history has %d versions, want 3", len(history))
	}
	r.stop()
}

// TestEngine_reloadFeatures replaces the features of a pipeline whose states are
// in the cache: the next decisions are the ones of an engine that starts anew
// with the same config.
func TestEngine_reloadFeatures(t *testing.T) {
	checkGoroutines(t)
	config := func(features ...string) string {
		text := oneConfig(everyRule, `{mode: active}`)
		return strings.Replace(text, "      - {name: orders_1h, agg: count, window: 1h}\n", "      - "+strings.Join(features, "\n      - ")+"\n", 1)
	}
	const (
		count = "{name: orders_24h, agg: count, window: 24h}"
		sum   = "{name: amount_24h, agg: sum, value: e.amount, window: 24h}"
	)
	first := loadConfig(t, config(count))
	for _, tt := range []struct {
		name string
		next string
		// features are the ones of the decision after three orders of 10,
		// one of them after the reload.
		features string
	}{
		{"one more in front", config(sum, count), "map[amount_24h:10 orders_24h:3]"},
		{"another one", config(sum), "map[amount_24h:10]"},
		{"a wider window", config(strings.ReplaceAll(count, "24h", "48h")), ""},
		{"none", strings.Replace(config(count), "    features:\n      - "+count+"\n", "", 1), "map[]"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			// after gives the decision on the third order, when the config
			// is changed by change in front of it.
			after := func(change func(r *running, s store.Store, log *recordLog) *running) map[string]any {
				memory := newMemory(t, store.Budget{})
				log := newRecordLog("main", "t", orderBody(1, "10"), orderBody(2, "10"))
				r := run(t, newEngine(t, first, memory, map[string]*recordLog{"main": log}))
				waitPosition(t, memory, log)
				r = change(r, memory, log)
				d := r.decideNext(memory, log, orderBody(3, "10"))
				r.stop()
				return d
			}
			next := loadConfig(t, tt.next)
			reloaded := after(func(r *running, _ store.Store, _ *recordLog) *running {
				if err := r.engine.Reload(context.Background(), next); err != nil {
					t.Fatalf("reload: %v", err)
				}
				return r
			})
			restarted := after(func(r *running, s store.Store, log *recordLog) *running {
				r.stop()
				return run(t, newEngine(t, next, s, map[string]*recordLog{"main": log}))
			})
			if reloaded == nil || !reflect.DeepEqual(reloaded, restarted) {
				t.Errorf("after a reload the decision is\n%v, after a new start\n%v", reloaded, restarted)
			}
			if got := fmt.Sprint(reloaded["features"]); tt.features != "" && got != tt.features {
				t.Errorf("features %s, want %s", got, tt.features)
			}
		})
	}
}

// TestEngine_reloadsAtOnce has many callers reload the config at the same time:
// the reloads go one after another, two sources of one name never read at once,
// and the last config is the one in force.
func TestEngine_reloadsAtOnce(t *testing.T) {
	checkGoroutines(t)
	var mu sync.Mutex
	reading, most := make(map[string]int), 0
	count := func(name string, change int) {
		mu.Lock()
		defer mu.Unlock()
		reading[name] += change
		most = max(most, reading[name])
	}
	o := options(loadConfig(t, sourcesConfig("name: main, group: g")), newMemory(t, store.Budget{}), nil, &logBuffer{})
	o.NewSource = func(described *config.Source, _ []string, _ source.Options) (source.Source, error) {
		return &scripted{name: described.Name, run: func(ctx context.Context, _ int, _ chan<- *source.Batch) error {
			count(described.Name, 1)
			defer count(described.Name, -1)
			<-ctx.Done()
			return nil
		}}, nil
	}
	e, err := New(context.Background(), o)
	if err != nil {
		t.Fatal(err)
	}
	r := run(t, e)
	var callers sync.WaitGroup
	for caller := range 8 {
		configs := []*config.Config{
			loadConfig(t, sourcesConfig(fmt.Sprintf("name: main, group: g%d", caller))),
			loadConfig(t, sourcesConfig("name: side", fmt.Sprintf("name: main, group: h%d", caller))),
			loadConfig(t, sourcesConfig("name: side")),
		}
		callers.Go(func() {
			for i := range 30 {
				if err := e.Reload(context.Background(), configs[i%len(configs)]); err != nil {
					t.Errorf("reload: %v", err)
				}
			}
		})
	}
	callers.Wait()
	if err := e.Reload(context.Background(), loadConfig(t, sourcesConfig("name: last"))); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the source of the last config alone", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return reading["last"] == 1 && reading["main"] == 0 && reading["side"] == 0
	})
	r.stop()
	if most != 1 {
		t.Errorf("%d sources of one name have read at once, want 1", most)
	}
}

// TestEngine_reloadAfterRefused has a config with a new source that is refused
// because of a rule, and then the same config without that rule: the new source
// must take the place of the old one now, for the engine did not take it before.
func TestEngine_reloadAfterRefused(t *testing.T) {
	checkGoroutines(t)
	var mu sync.Mutex
	working := make(map[string]bool)
	set := func(group string, works bool) {
		mu.Lock()
		defer mu.Unlock()
		working[group] = works
	}
	groups := func() string {
		mu.Lock()
		defer mu.Unlock()
		var works []string
		for _, group := range []string{"old", "new"} {
			if working[group] {
				works = append(works, group)
			}
		}
		return strings.Join(works, " ")
	}
	text := func(group, rules string) string {
		return strings.Replace(sourcesConfig("name: main, group: "+group), "entity_type: user}", "entity_type: user, rules: ["+rules+"]}", 1)
	}
	o := options(loadConfig(t, text("old", "")), newMemory(t, store.Budget{}), nil, &logBuffer{})
	o.NewSource = func(described *config.Source, _ []string, _ source.Options) (source.Source, error) {
		return &scripted{name: described.Name, run: func(ctx context.Context, _ int, _ chan<- *source.Batch) error {
			set(described.Group, true)
			defer set(described.Group, false)
			<-ctx.Done()
			return nil
		}}, nil
	}
	e, err := New(context.Background(), o)
	if err != nil {
		t.Fatal(err)
	}
	r := run(t, e)
	if _, err := e.SetOverlay(context.Background(), "user-orders", rule.Overlay{Added: []rule.Rule{{Name: "taken", When: "true"}}}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "first source", func() bool { return groups() == "old" })
	if err := e.Reload(context.Background(), loadConfig(t, text("new", "{name: taken, when: 'true'}"))); err == nil {
		t.Fatal("a config whose rule has the name of an added one is taken")
	}
	if got := groups(); got != "old" {
		t.Errorf("after the refusal the sources %q work, want the old one", got)
	}
	if err := e.Reload(context.Background(), loadConfig(t, text("new", ""))); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "new source alone", func() bool { return groups() == "new" })
	r.stop()
}

// impatient is a storage that does nothing for a caller whose context is done.
// The one who asks waits in front of it at a gate.
type impatient struct{ store.Store }

func (i impatient) Apply(ctx context.Context, b *store.Batch) error {
	return errors.Join(ctx.Err(), i.Store.Apply(ctx, b))
}

func (i impatient) Sync(ctx context.Context) error {
	return errors.Join(ctx.Err(), i.Store.Sync(ctx))
}

// TestEngine_stopInTask stops the engine while a control task is being written:
// the task is brought to its end, and the administrator learns that it is done.
func TestEngine_stopInTask(t *testing.T) {
	checkGoroutines(t)
	storage := newProbe(impatient{newMemory(t, store.Budget{})})
	held := newGate(storage)
	defer held.lift()
	r := run(t, newEngine(t, loadConfig(t, oneConfig("", `{}`)), storage, nil))
	done := make(chan error, 1)
	go func() {
		version, err := r.engine.SetOverlay(context.Background(), "user-orders", rule.Overlay{Added: []rule.Rule{{Name: "added", When: "true"}}})
		if err == nil && version != 1 {
			err = fmt.Errorf("version %d, want 1", version)
		}
		done <- err
	}()
	receive(t, "task in the storage", held.held)
	r.cancel()
	held.release <- struct{}{}
	if err := receive(t, "end of the task", done); err != nil {
		t.Errorf("overlay: %v", err)
	}
	r.stop()
	if got := len(scan(t, storage, []byte("r/"))); got != 1 {
		t.Errorf("%d overlays are stored, want 1", got)
	}
	if _, err := r.engine.SetOverlay(context.Background(), "user-orders", rule.Overlay{}); !errors.Is(err, errStopped) {
		t.Errorf("a task after the stop gets %v, want %v", err, errStopped)
	}
}

// TestEngine_clientGone has clients that ask for decisions and go away while
// their records are being written. The records stay written, the next client
// gets its answer, and nothing of the requests is left.
func TestEngine_clientGone(t *testing.T) {
	checkGoroutines(t)
	storage := newProbe(newMemory(t, store.Budget{}))
	held := newGate(storage)
	defer held.lift()
	r := run(t, newEngine(t, loadConfig(t, oneConfig(everyRule, `{}`)), storage, nil))
	server := serve(t, r.engine)
	const clients = 5
	for number := 1; number <= clients; number++ {
		ctx, cancel := context.WithCancel(context.Background())
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/api/v1/ingest/t?sync=1", strings.NewReader(orderBody(number, "1")))
		if err != nil {
			t.Fatal(err)
		}
		gone := make(chan error, 1)
		go func() {
			answer, err := server.Client().Do(request)
			if err == nil {
				answer.Body.Close()
			}
			gone <- err
		}()
		receive(t, "batch in the storage", held.held)
		cancel()
		if err := receive(t, "end of the client", gone); err == nil {
			t.Error("the client has an answer; the test checks nothing")
		}
		held.release <- struct{}{}
	}
	storage.mu.Lock()
	storage.before = nil
	storage.mu.Unlock()
	status, body, err := post(server, "t?sync=1", orderBody(clients+1, "1"))
	if err != nil || status != http.StatusOK || strings.Count(body, `"event_id"`) != 1 {
		t.Errorf("answer %d %s, error %v; want a decision", status, body, err)
	}
	if got := len(scan(t, storage, store.KeyPrefix(store.PrefixDecision))); got != clients+1 {
		t.Errorf("%d decisions, want %d", got, clients+1)
	}
	r.stop()
}

// TestEngine_clientReadsNothing has a client that asks for a big answer and
// does not read it: the loop goes on without it.
func TestEngine_clientReadsNothing(t *testing.T) {
	checkGoroutines(t)
	memory := newMemory(t, store.Budget{})
	r := run(t, newEngine(t, loadConfig(t, "engine: {max_batch: 100}\n"+oneConfig(everyRule, `{}`)), memory, nil))
	server := serve(t, r.engine)
	connection, err := net.Dial("tcp", server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	var body strings.Builder
	for i := range 400 {
		fmt.Fprintf(&body, `{"id": "o%d", "at": 1, "user": "%s", "amount": 1}`+"\n", i, strings.Repeat("u", 20_000))
	}
	writer := bufio.NewWriter(connection)
	fmt.Fprintf(writer, "POST /api/v1/ingest/t?sync=1 HTTP/1.1\r\nHost: engine\r\nContent-Type: application/x-ndjson\r\nContent-Length: %d\r\n\r\n%s", body.Len(), body.String())
	if err := writer.Flush(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "records of the client", func() bool { return r.engine.Counts().Pipelines["user-orders"].Decisions[event.LevelFlag] >= 400 })
	if status, text, err := post(server, "t?sync=1", orderBody(1, "1")); err != nil || status != http.StatusOK {
		t.Errorf("another client gets %d %s, error %v", status, text, err)
	}
	r.stop()
	// The answer fits no buffer, so the request is still there.
	connection.Close()
}

// TestEngine_syncMemory has a small request with thousands of events, whose
// decisions are far bigger than an answer may be. What the answer does not take
// must not be held in memory either: the size of a request says nothing about
// the size of its decisions, and anybody may send it.
func TestEngine_syncMemory(t *testing.T) {
	const (
		lines = 1000
		// limit is what an answer takes, twice: as it is gathered and as it
		// is written.
		limit = 2 * 32 << 20
	)
	record := fmt.Sprintf(`{"user": %q, "lines": [%s1]}`+"\n", strings.Repeat("u", 60_000), strings.Repeat("1,", lines-1))
	// held gives the memory in use when the first of two records goes to
	// the storage.
	held := func(target string) int64 {
		storage := newProbe(newMemory(t, store.Budget{Ops: 1}))
		var before, during runtime.MemStats
		storage.before = func(number int, _ *store.Batch) error {
			if number == 1 {
				runtime.GC()
				runtime.ReadMemStats(&during)
			}
			return nil
		}
		r := run(t, newEngine(t, loadConfig(t, `engine: {workers: 2, max_batch: 1000}
routes:
  - {name: lines, topics: [t], foreach: body.lines, event: {type: orders.line, entity: {type: user, id: =body.user}}}
pipelines:
  - {name: user-orders, model: {train: {every: 0}}, entity_type: user}
`), storage, nil))
		runtime.GC()
		runtime.ReadMemStats(&before)
		if status, _, err := post(serve(t, r.engine), target, record+record); err != nil || status != http.StatusOK {
			t.Fatalf("answer %d, error %v", status, err)
		}
		r.stop()
		return int64(during.HeapAlloc) - int64(before.HeapAlloc)
	}
	without, with := held("t"), held("t?sync=1")
	if more := with - without; more > limit {
		t.Errorf("a request of %d kB holds %d MB more when it asks for the decisions, want at most %d", 2*len(record)>>10, more>>20, limit>>20)
	}
}

// TestEngine_syncStored asks for decisions that go to the storage as well, more
// of them than an answer takes. The answer has the first ones, in the order of
// the events and, for one event, of the pipelines, and a decision in it is the
// very bytes that lie in the storage. The ones over the answer are stored all
// the same.
func TestEngine_syncStored(t *testing.T) {
	checkGoroutines(t)
	const records, lines = 9, 30
	storage := newMemory(t, store.Budget{Ops: 100})
	r := run(t, newEngine(t, loadConfig(t, `engine: {workers: 4, max_batch: 50}
routes:
  - name: lines
    topics: [t]
    foreach: body.lines
    event: {id: =item.id, type: orders.line, entity: {type: user, id: =body.user}, attrs: {amount: =item.amount}, links: {shop: =item.shop}}
pipelines:
  - name: user-orders
    entity_type: user
    model: {train: {every: 0}}
    features: [{name: lines_1h, agg: count, window: 1h}]
    rules: [{name: every, when: e.amount >= 0, reason: "a < b && c > d"}]
  - name: shop-orders
    key: links.shop
    model: {train: {every: 0}}
    features: [{name: amount_1h, agg: sum, value: e.amount, window: 1h}]
    rules: [{name: odd, when: e.amount % 2 == 1}, {name: third, when: e.amount % 3 == 0, level: act}]
    policy: {mode: active}
`), storage, nil))
	var body strings.Builder
	var want []string
	for record := range records {
		var list []string
		for line := range lines {
			number := record*lines + line
			list = append(list, fmt.Sprintf(`{"id": "o%d", "amount": %d, "shop": "<s%d>"}`, number, number, number%5))
			want = append(want, fmt.Sprintf("o%d user-orders", number), fmt.Sprintf("o%d shop-orders", number))
		}
		fmt.Fprintf(&body, `{"user": "u%d&%s", "lines": [%s]}`+"\n", record%3, strings.Repeat("u", 60_000), strings.Join(list, ","))
	}
	status, text, err := post(serve(t, r.engine), "t?sync=1", body.String())
	if err != nil || status != http.StatusOK {
		t.Fatalf("answer %d, error %v", status, err)
	}
	r.stop()
	var reply struct {
		Decisions []json.RawMessage `json:"decisions"`
		Omitted   int               `json:"decisions_omitted"`
	}
	if err := json.Unmarshal([]byte(text), &reply); err != nil {
		t.Fatal(err)
	}
	if reply.Omitted == 0 || len(reply.Decisions)+reply.Omitted != len(want) {
		t.Fatalf("%d decisions and %d omitted, want %d together and some of them omitted", len(reply.Decisions), reply.Omitted, len(want))
	}

	stored := scan(t, storage, store.KeyPrefix(store.PrefixDecision))
	features := map[string][]string{"user-orders": {"lines_1h"}, "shop-orders": {"amount_1h"}}
	silent := 0
	for i, message := range reply.Decisions {
		var d output.Decision
		if err := json.Unmarshal(message, &d); err != nil {
			t.Fatal(err)
		}
		if got := d.EventID + " " + d.Pipeline; got != want[i] {
			t.Fatalf("decision %d is %s, want %s", i, got, want[i])
		}
		if got := slices.Sorted(maps.Keys(d.Features)); !slices.Equal(got, features[d.Pipeline]) {
			t.Fatalf("the decision %s has the features %v, want %v", want[i], got, features[d.Pipeline])
		}
		value, found := stored["d/"+d.Pipeline+"/"+d.ID]
		if d.RawLevel == event.LevelNone {
			silent++
			if found {
				t.Fatalf("the decision %s says nothing and is stored", want[i])
			}
		} else if value != string(message) {
			t.Fatalf("the decision %s is stored: %t; its bytes are other than in the answer", want[i], found)
		}
	}
	if silent == 0 {
		t.Error("the answer has no decision that says nothing")
	}
	// Of the numbers from 0 on, a third are neither odd nor divided by 3.
	if want := records*lines + records*lines*2/3; len(stored) != want {
		t.Errorf("%d decisions are stored, want %d with the ones over the answer", len(stored), want)
	}
}

// TestEngine_syncRepeated sends a request again, as a client without an answer
// does. An event that had its decision gets no other one, and none of it is told
// to be left out of the answer.
func TestEngine_syncRepeated(t *testing.T) {
	checkGoroutines(t)
	storage := newMemory(t, store.Budget{})
	r := run(t, newEngine(t, loadConfig(t, oneConfig(everyRule, `{}`)), storage, nil))
	server := serve(t, r.engine)
	for i, want := range []struct{ body, decided string }{
		{orderBody(1, "1"), "o1"},
		{orderBody(1, "1"), ""},
		{orderBody(1, "1") + "\n" + orderBody(2, "1") + "\n" + orderBody(2, "1"), "o2"},
	} {
		status, text, err := post(server, "t?sync=1", want.body)
		var reply syncReply
		if err != nil || status != http.StatusOK || json.Unmarshal([]byte(text), &reply) != nil {
			t.Fatalf("request %d: answer %d %s, error %v", i, status, text, err)
		}
		var decided []string
		for _, d := range reply.Decisions {
			decided = append(decided, d.EventID)
		}
		if got := strings.Join(decided, " "); got != want.decided || reply.Omitted != 0 || reply.Events != strings.Count(want.body, "id") {
			t.Errorf("request %d: decisions on %q, %d omitted, %d events; want one on %q and none omitted", i, got, reply.Omitted, reply.Events, want.decided)
		}
	}
	r.stop()
	if stored := scan(t, storage, store.KeyPrefix(store.PrefixDecision)); len(stored) != 2 {
		t.Errorf("%d decisions are stored, want 2", len(stored))
	}
}

// TestMerge_messageFails has a decision with a score JSON has no form for. No
// config gives one, and still a decision must not be lost without a word: the
// batch fails.
func TestMerge_messageFails(t *testing.T) {
	storage := newMemory(t, store.Budget{})
	e := newEngine(t, loadConfig(t, oneConfig(everyRule, `{}`)), storage, nil)
	m := &merge{
		engine: e, batch: source.NewBatch("main", nil, []event.Record{{Topic: "t"}}), writes: store.NewBatch(),
		hours: newHours(storage), messages: newMessages(),
	}
	j := job{
		pipeline: e.setup.pipelines[0], event: &event.Event{ID: "o1", Time: start}, key: "u1", storeKey: []byte("s/user-orders/u1"),
		decided: true, verdict: verdict{score: math.NaN(), level: event.LevelNone, rawLevel: event.LevelFlag}, vector: []float64{1},
	}
	if err := m.add(context.Background(), 0, &work{jobs: []job{j}}); err == nil {
		t.Error("the merge says nothing of a decision it could not write")
	}
}

// TestWatchdog_afterTheSignal has a batch that hangs when the engine is told to
// stop: this is what holds the stop, and the log must show it.
func TestWatchdog_afterTheSignal(t *testing.T) {
	checkGoroutines(t)
	h := newHanging(t, "10s")
	defer h.lift()
	h.records.add(orderBody(1, "1"))
	receive(t, "batch in the storage", h.held)
	h.cancel()
	h.clock.add(time.Minute)
	h.look()
	h.trips(1)
	h.release <- struct{}{}
	h.stop()
}

// TestWatchdog_task has a control task that hangs in the storage.
func TestWatchdog_task(t *testing.T) {
	checkGoroutines(t)
	h := newHanging(t, "10s")
	defer h.lift()
	done := make(chan error, 1)
	go func() {
		done <- h.engine.SetOverride(context.Background(), "user-orders", Override{ActAt: pointer(1.0)})
	}()
	receive(t, "task in the storage", h.held)
	h.look()
	h.trips(0)
	h.clock.add(time.Minute)
	h.look()
	h.trips(1)
	h.release <- struct{}{}
	if err := receive(t, "end of the task", done); err != nil {
		t.Errorf("override: %v", err)
	}
	h.stop()
}
