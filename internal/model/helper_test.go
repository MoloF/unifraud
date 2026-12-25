package model

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/store"
)

// The tests of this package run one after another: some of them look at the
// goroutines of the process.

// waitLimit is how long a test waits for what must happen. It is far above
// what any step takes, so that a busy machine does not fail a test.
const waitLimit = 60 * time.Second

var (
	// start is the time of the first decision of a test.
	start = time.Date(2026, 3, 14, 9, 26, 53, 120_000_000, time.UTC)
	// serverTime is where the clock of a bench begins.
	serverTime = time.Date(2026, 3, 14, 12, 0, 0, 0, time.UTC)

	hashA = strings.Repeat("a1b2c3d4", 8)
	hashB = strings.Repeat("0f1e2d3c", 8)
)

// checkGoroutines fails the test when a goroutine of a trainer or a connection of
// an external model is alive after everything the test started is closed. It is
// called first, so its check runs last.
func checkGoroutines(t testing.TB) {
	t.Helper()
	t.Cleanup(func() {
		if t.Failed() {
			return
		}
		deadline := time.Now().Add(10 * time.Second)
		for {
			left := goroutines()
			if len(left) == 0 {
				return
			}
			if time.Now().After(deadline) {
				t.Errorf("%d goroutines are left:\n%s", len(left), strings.Join(left, "\n\n"))
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	})
}

func goroutines() []string {
	stacks := make([]byte, 4<<20)
	stacks = stacks[:runtime.Stack(stacks, true)]
	var found []string
	for _, stack := range strings.Split(string(stacks), "\n\n") {
		for _, owner := range []string{"internal/model.(*", "net/http.(*persistConn)"} {
			if strings.Contains(stack, owner) {
				found = append(found, stack)
				break
			}
		}
	}
	return found
}

// logBuffer collects the lines of the log.
type logBuffer struct {
	mu   sync.Mutex
	data bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.data.Write(p)
}

func (b *logBuffer) text() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.data.String()
}

// pipelineOfConfig is a pipeline with every key of the section model at its default.
func pipelineOfConfig(t testing.TB) *config.Pipeline {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	text := `
sources: [{name: main, type: kafka, brokers: ["localhost:9092"], group: unifraud}]
routes:
  - name: orders
    source: main
    topics: [orders]
    event: {type: orders.created, time: =body.time, entity: {type: user, id: =body.user}}
pipelines:
  - name: user-orders
    entity_type: user
    key: entity
    label: marked
    features:
      - {name: orders_1h, agg: count, window: 1h}
      - {name: sum_30d, agg: sum, value: e.attrs.amount, window: 30d}
`
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, _, err := config.Load(path, os.LookupEnv)
	if err != nil {
		t.Fatalf("load the config: %v", err)
	}
	return &cfg.Pipelines[0]
}

// usual is a pipeline of two features with the defaults of a config.
func usual(t testing.TB) Pipeline {
	t.Helper()
	file := pipelineOfConfig(t)
	return Describe(file, hashA, []string{"orders_1h", "sum_30d"})
}

// bench is a pipeline with its models and what stands around them.
type bench struct {
	t     testing.TB
	store store.Store
	// clock is the clock of the server; every look at it moves it by a second.
	clock  time.Time
	log    *logBuffer
	models *Models
}

func newBench(t testing.TB, p Pipeline) *bench {
	t.Helper()
	b := &bench{t: t, store: store.NewMemory(store.Budget{}, time.Now), clock: serverTime, log: &logBuffer{}}
	b.open(p)
	return b
}

func (b *bench) options() Options {
	return Options{
		Store: b.store, Log: slog.New(slog.NewJSONHandler(b.log, nil)), Workers: 8, MaxBundle: MaxBundle,
		Now: func() time.Time { b.clock = b.clock.Add(time.Second); return b.clock },
	}
}

// open opens the models, as a new start of the process does.
func (b *bench) open(p Pipeline) {
	b.t.Helper()
	models, err := Open(b.t.Context(), b.options(), p)
	if err != nil {
		b.t.Fatalf("open the models: %v", err)
	}
	b.models = models
	b.t.Cleanup(models.Close)
}

func (b *bench) pipeline() *Pipeline { return &b.models.Set().Pipeline }

// apply writes what fill puts into a batch.
func (b *bench) apply(fill func(writes *store.Batch) error) {
	b.t.Helper()
	writes := store.NewBatch()
	if err := fill(writes); err != nil {
		b.t.Fatalf("fill the batch: %v", err)
	}
	if err := b.store.Apply(b.t.Context(), writes); err != nil {
		b.t.Fatalf("apply the batch: %v", err)
	}
}

func (b *bench) put(key []byte, value string) {
	b.t.Helper()
	b.apply(func(writes *store.Batch) error { writes.Put(key, []byte(value)); return nil })
}

// decide gives the models decisions as the loop does: the set scores them, the
// counters go at the end of the batch.
func (b *bench) decide(decisions ...Decided) {
	b.t.Helper()
	b.apply(func(writes *store.Batch) error {
		for i := range decisions {
			d := &decisions[i]
			set := b.models.Set()
			d.Scores = make([]Scored, len(set.Members))
			for k := range set.Members {
				d.Scores[k] = set.Members[k].Score(b.t.Context(), d.Vector)
			}
			if err := b.models.Add(writes, d); err != nil {
				return err
			}
		}
		return b.models.Put(writes)
	})
}

// commit writes a change and puts it in force.
func (b *bench) commit(change func(writes *store.Batch) (*Change, error)) error {
	b.t.Helper()
	writes := store.NewBatch()
	ready, refused := change(writes)
	if refused != nil {
		return refused
	}
	if err := b.store.Apply(b.t.Context(), writes); err != nil {
		b.t.Fatalf("apply the change: %v", err)
	}
	ready.Install()
	return nil
}

// train makes a whole pass, with its check and its registration, as the engine does.
func (b *bench) train() *LastTrain {
	b.t.Helper()
	pass, err := runPass(b.t.Context(), &b.models.options, &Job{Pipeline: *b.pipeline(), FlagAt: 0.99})
	if err != nil {
		b.t.Fatalf("the pass was interrupted: %v", err)
	}
	return b.finish(pass)
}

func (b *bench) finish(pass Pass) *LastTrain {
	b.t.Helper()
	var candidate *Candidate
	if pass.Status == StatusDone {
		var err error
		if candidate, err = b.models.Check(b.t.Context(), pass.Bundle); err != nil {
			pass = Pass{Status: StatusFailed, Reason: err.Error()}
		}
	}
	if err := b.commit(func(writes *store.Batch) (*Change, error) { return b.models.Finish(writes, pass, candidate) }); err != nil {
		b.t.Fatalf("finish the pass: %v", err)
	}
	return b.models.Set().LastTrain
}

// upload registers a bundle, as an administrator does.
func (b *bench) upload(data []byte) error {
	candidate, err := b.models.Check(b.t.Context(), data)
	if err != nil {
		return err
	}
	err = b.commit(func(writes *store.Batch) (*Change, error) { return b.models.Register(writes, candidate) })
	if err != nil {
		candidate.Close()
	}
	return err
}

func (b *bench) promote(version string) error {
	candidate, err := b.models.Candidate(b.t.Context(), version)
	if err != nil {
		return err
	}
	err = b.commit(func(writes *store.Batch) (*Change, error) { return b.models.Promote(writes, candidate) })
	if err != nil {
		candidate.Close()
	}
	return err
}

func (b *bench) archive(version string) error {
	leaver, err := b.models.Leaver(b.t.Context(), version)
	if err != nil {
		return err
	}
	return b.commit(func(writes *store.Batch) (*Change, error) { return b.models.Archive(writes, leaver) })
}

// follow puts another description of the pipeline in force, as a new config does.
func (b *bench) follow(next Pipeline) {
	b.t.Helper()
	prepared, err := b.models.Prepare(b.t.Context(), next)
	if err != nil {
		b.t.Fatalf("prepare another description: %v", err)
	}
	b.models.Follow(prepared)
}

// roles returns the versions of the registry in the storage with their roles, in
// order, such as "v1:archived".
func (b *bench) roles() []string {
	b.t.Helper()
	registry, err := ReadRegistry(b.t.Context(), b.store, b.pipeline().Name)
	if err != nil {
		b.t.Fatal(err)
	}
	var roles []string
	for _, v := range registry.Versions {
		roles = append(roles, v.Version+":"+v.Role)
	}
	return roles
}

func (b *bench) checkRoles(want ...string) {
	b.t.Helper()
	if got := b.roles(); !slices.Equal(got, want) {
		b.t.Errorf("the registry has %v, want %v", got, want)
	}
}

// members returns the versions of the set with their roles and failures.
func (b *bench) checkMembers(want ...string) {
	b.t.Helper()
	var got []string
	for _, m := range b.models.Set().Members {
		text := m.Version + ":" + m.Role
		if m.Failure != "" {
			text += ":" + m.Failure
		}
		got = append(got, text)
	}
	if !slices.Equal(got, want) {
		b.t.Errorf("the set has %v, want %v", got, want)
	}
}

func dump(t testing.TB, s store.Store, prefix []byte) map[string]string {
	t.Helper()
	found := make(map[string]string)
	err := s.Scan(context.Background(), prefix, nil, func(key, value []byte) (bool, error) {
		found[string(key)] = string(value)
		return true, nil
	})
	if err != nil {
		t.Fatalf("scan %q: %v", prefix, err)
	}
	return found
}

// checkDump compares two dumps byte by byte.
func checkDump(t testing.TB, got, want map[string]string) {
	t.Helper()
	for key, value := range want {
		if other, ok := got[key]; !ok {
			t.Errorf("the storage has no key %s", key)
		} else if other != value {
			t.Errorf("key %s:\n%.300q, want\n%.300q", key, other, value)
		}
	}
	for key := range got {
		if _, ok := want[key]; !ok {
			t.Errorf("the storage has key %s, and must not", key)
		}
	}
}

// stream makes decisions of the usual kind, one a second: two features that vary, and
// a hundred entities.
func stream(count int) []Decided {
	random := rand.New(rand.NewPCG(1, 0))
	decisions := make([]Decided, count)
	for i := range decisions {
		decisions[i] = Decided{
			Time: start.Add(time.Duration(i) * time.Second), Key: fmt.Sprintf("u-%04d", i%100), EventType: "orders.created",
			Vector: []float64{float64(random.IntN(20)), random.ExpFloat64() * 40}, FlagAt: 0.99, ActAt: 0.999,
		}
	}
	return decisions
}

// snapshot puts a snapshot of an entity that was made with a value of the label.
func (b *bench) snapshot(key string, at time.Time, value int, vector []float64, hash string) {
	b.t.Helper()
	p := b.pipeline()
	ms := max(at.UnixMilli(), 0)
	encoded, err := json.Marshal(map[string]any{
		"v": 1, "time": at.UnixMilli(), "key": key, "label": p.Label, "value": value, "vector": vector, "schema_hash": hash,
	})
	if err != nil {
		b.t.Fatal(err)
	}
	b.put(store.Key("v", p.Name, "l", p.Label, fmt.Sprint(value), fmt.Sprintf("%012x", ms), key), string(encoded))
}

// truth sets the label in force of an entity.
func (b *bench) truth(key string, value int) {
	b.t.Helper()
	b.put(store.Key("lc", b.pipeline().Label, b.pipeline().KeyType, key), fmt.Sprintf(`{"v":1,"value":%d,"time":%d}`, value, start.UnixMilli()))
}

// labeled puts snapshots of so many entities with a value, and the labels in force.
func (b *bench) labeled(count, value int, at func(i int) time.Time, vector func(i int) []float64) {
	b.t.Helper()
	for i := range count {
		key := fmt.Sprintf("marked-%d-%05d", value, i)
		b.snapshot(key, at(i), value, vector(i), b.pipeline().SchemaHash)
		b.truth(key, value)
	}
}

func newRandom(seed uint64) *rand.Rand { return rand.New(rand.NewPCG(seed, 0)) }

// countdown is a context that is over after its error was asked for so many times.
type countdown struct {
	context.Context
	left int
}

var errCountdown = errors.New("the time is over")

func (c *countdown) Err() error {
	if c.left--; c.left < 0 {
		return errCountdown
	}
	return nil
}
