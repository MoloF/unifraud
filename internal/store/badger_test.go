package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
)

func TestOpenBadger_reopen(t *testing.T) {
	// The directory does not exist, and neither does its parent.
	path := filepath.Join(t.TempDir(), "engine", "data")
	s := mustOpen(t, testOptions(path))
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("the data directory was not created: %v", err)
	}
	batch := NewBatch()
	batch.Put([]byte("k/1"), []byte("one"))
	batch.Put([]byte("k/2"), []byte("two"))
	mustApply(t, s, batch)
	batch = NewBatch()
	batch.Delete([]byte("k/2"))
	mustApply(t, s, batch)
	if err := s.Sync(context.Background()); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	s = mustOpen(t, testOptions(path))
	defer func() { _ = s.Close() }()
	if got, want := scan(t, s, "", nil), "k/1=one"; got != want {
		t.Errorf("the storage has %q after it was opened again, want %q", got, want)
	}
}

func TestOpenBadger_directoryInUse(t *testing.T) {
	path := t.TempDir()
	first := mustOpen(t, testOptions(path))
	second, err := OpenBadger(testOptions(path))
	if err == nil {
		_ = second.Close()
		t.Fatal("the directory was opened twice")
	}
	if !strings.Contains(err.Error(), path) {
		t.Errorf("the error does not name the directory %s: %v", path, err)
	}
	// The first one still works, and its Close lets the directory go.
	batch := NewBatch()
	batch.Put([]byte("k"), []byte("1"))
	mustApply(t, first, batch)
	if err := first.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	third := mustOpen(t, testOptions(path))
	if err := third.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
}

func TestOpenBadger_failure(t *testing.T) {
	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, []byte("not a directory"), 0o600); err != nil {
		t.Fatal(err)
	}
	damaged := t.TempDir()
	if err := os.WriteFile(filepath.Join(damaged, "MANIFEST"), []byte("not a manifest of the storage"), 0o600); err != nil {
		t.Fatal(err)
	}
	with := func(change func(*BadgerOptions)) BadgerOptions {
		options := testOptions(t.TempDir())
		change(&options)
		return options
	}
	cases := []struct {
		name    string
		options BadgerOptions
	}{
		{"file in place of the directory", testOptions(file)},
		{"damaged directory", testOptions(damaged)},
		{"memtable of zero", with(func(o *BadgerOptions) { o.MemtableMB = 0 })},
		{"memtable that Badger cannot address", with(func(o *BadgerOptions) { o.MemtableMB = 2048 })},
		{"block cache of zero", with(func(o *BadgerOptions) { o.BlockCacheMB = 0 })},
		{"block cache past int64", with(func(o *BadgerOptions) { o.BlockCacheMB = 1 << 45 })},
		{"block cache whose counters no memory holds", with(func(o *BadgerOptions) { o.BlockCacheMB = 1 << 39 })},
		{"block cache above a terabyte", with(func(o *BadgerOptions) { o.BlockCacheMB = 1<<20 + 1 })},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, err := OpenBadger(tc.options)
			if err == nil {
				_ = s.Close()
				t.Fatal("the storage was opened")
			}
			if !strings.Contains(err.Error(), tc.options.Path) {
				t.Errorf("the error does not name the directory %s: %v", tc.options.Path, err)
			}
		})
	}
}

func TestBadger_budgetFollowsMemtable(t *testing.T) {
	budgets := make(map[int]Budget)
	for _, megabytes := range []int{1, 4} {
		options := testOptions(t.TempDir())
		options.MemtableMB = megabytes
		s := mustOpen(t, options)
		got := s.Budget()
		want := Budget{Bytes: s.db.MaxBatchSize() / 4, Ops: s.db.MaxBatchCount() / 4}
		if got != want || got.Bytes <= 0 || got.Ops <= 0 {
			t.Errorf("the budget at %d MB is %+v, want %+v", megabytes, got, want)
		}
		budgets[megabytes] = got
		if err := s.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}
	if budgets[4].Bytes <= budgets[1].Bytes || budgets[4].Ops <= budgets[1].Ops {
		t.Errorf("the budget does not grow with the memtable: %+v", budgets)
	}
}

// The check of Apply stands where the limit of Badger does: the largest batch
// it lets through is committed, and one more byte or operation is turned down
// with nothing written.
func TestBadger_batchOverLimit(t *testing.T) {
	s := mustOpen(t, testOptions(t.TempDir()))
	defer func() { _ = s.Close() }()
	// The values are below the size from which one goes to the value log:
	// every byte of them counts.
	ofBytes := func(size int64) *Batch {
		batch := NewBatch()
		for i := 0; batch.Size() < size; i++ {
			key := []byte(fmt.Sprintf("k/%05d", i))
			rest := size - batch.Size() - int64(len(key)) - opOverhead
			// What is left for the last value may be over the size of one
			// value but too little for two operations.
			if rest >= s.logged {
				rest = min(s.logged-1, rest-100)
			}
			batch.Put(key, make([]byte, rest))
		}
		return batch
	}
	ofOps := func(count int64) *Batch {
		batch := NewBatch()
		for i := range count {
			batch.Put([]byte(fmt.Sprintf("k/%05d", i)), nil)
		}
		return batch
	}
	maxBytes := s.db.MaxBatchSize() - finalEntrySize - 1
	maxOps := s.db.MaxBatchCount() - 2

	for name, batch := range map[string]*Batch{"bytes": ofBytes(maxBytes + 1), "operations": ofOps(maxOps + 1)} {
		err := s.Apply(context.Background(), batch)
		if !errors.Is(err, ErrBatchTooBig) {
			t.Fatalf("a batch over the limit of %s: %v, want ErrBatchTooBig", name, err)
		}
		for _, part := range []string{
			fmt.Sprint(batch.Size()), fmt.Sprint(batch.Len()),
			fmt.Sprint(s.db.MaxBatchSize()), fmt.Sprint(s.db.MaxBatchCount()), "storage.memtable_mb",
		} {
			if !strings.Contains(err.Error(), part) {
				t.Errorf("the error does not name %s: %v", part, err)
			}
		}
		if got := scan(t, s, "", nil); got != "" {
			t.Errorf("a batch over the limit of %s left %d bytes in the storage", name, len(got))
		}
	}
	mustApply(t, s, ofBytes(maxBytes))
	mustApply(t, s, ofOps(maxOps))
}

// A value over the limit of a transaction goes to the value log and takes a
// pointer in the transaction, so a batch with it is applied: a record that
// did not map is kept as it arrived, whatever its size. The rest of the batch
// counts as before.
func TestBadger_valueOverLimit(t *testing.T) {
	options := testOptions(t.TempDir())
	options.MemtableMB = 8
	s := mustOpen(t, options)
	const size = 3 << 20
	if limit := s.db.MaxBatchSize(); limit >= size {
		t.Fatalf("the limit of a transaction is %d bytes, the test needs a value of %d bytes to be over it", limit, size)
	}
	// Bytes that do not repeat: a block read back from a wrong place shows.
	large := make([]byte, size)
	_, _ = rand.NewChaCha8([32]byte{}).Read(large)
	key := Key(PrefixDLQ, "1", "main", "orders", "0", "7")
	batch := NewBatch()
	batch.PutTTL(key, large, time.Hour)
	batch.Put(Key(PrefixOffset, "main", "orders", "0"), []byte("8"))
	mustApply(t, s, batch)

	// The batch is over the limit again as soon as the values that stay in
	// the memtable are.
	small := make([]byte, s.logged-1)
	for i := int64(0); i*s.logged <= s.db.MaxBatchSize(); i++ {
		batch.Put(Key(PrefixState, fmt.Sprint(i)), small)
	}
	if err := s.Apply(context.Background(), batch); !errors.Is(err, ErrBatchTooBig) {
		t.Errorf("Apply with small values over the limit: %v, want ErrBatchTooBig", err)
	}

	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	s = mustOpen(t, options)
	defer func() { _ = s.Close() }()
	got, found, err := s.Get(context.Background(), key)
	if err != nil || !found {
		t.Fatalf("Get after a reopen: found %v, error %v", found, err)
	}
	if !bytes.Equal(got, large) {
		t.Errorf("the value read back has %d bytes and differs from the %d bytes written", len(got), len(large))
	}
	if offset, _ := mustGet(t, s, string(Key(PrefixOffset, "main", "orders", "0"))); offset != "8" {
		t.Errorf("the offset of the same batch = %q, want 8", offset)
	}
}

// The size from which a value goes to the value log is counted the way Badger
// counts it: a value one byte below it takes all its bytes in a transaction,
// a value of that very size takes a pointer of 12 bytes. A batch of exactly
// the limit is applied with either of them, and one more byte is over it.
func TestBadger_valueAtTheThreshold(t *testing.T) {
	s := mustOpen(t, testOptions(t.TempDir()))
	defer func() { _ = s.Close() }()
	maxBytes := s.db.MaxBatchSize() - finalEntrySize - 1

	for _, tc := range []struct {
		name string
		// length is the length of the value, counted is what it takes.
		length  int64
		counted int64
	}{
		{"below the threshold", s.logged - 1, s.logged - 1},
		{"at the threshold", s.logged, 12},
	} {
		// ofBytes is a batch with that value that takes size bytes. Two more
		// values, far below the threshold, fill it up.
		ofBytes := func(size int64) *Batch {
			batch := NewBatch()
			batch.Put([]byte("k/value"), make([]byte, tc.length))
			rest := size - tc.counted - 3*(int64(len("k/value"))+opOverhead)
			batch.Put([]byte("k/first"), make([]byte, rest/2))
			batch.Put([]byte("k/other"), make([]byte, rest-rest/2))
			return batch
		}
		err := s.Apply(context.Background(), ofBytes(maxBytes+1))
		if !errors.Is(err, ErrBatchTooBig) {
			t.Fatalf("%s: a batch one byte over the limit: %v, want ErrBatchTooBig", tc.name, err)
		}
		if want := fmt.Sprintf("the batch takes %d bytes", maxBytes+1); !strings.Contains(err.Error(), want) {
			t.Errorf("%s: error = %q, want it to contain %q", tc.name, err, want)
		}
		if err := s.Apply(context.Background(), ofBytes(maxBytes)); err != nil {
			t.Errorf("%s: a batch of exactly the limit: %v", tc.name, err)
		}
	}
}

// A power failure cannot be staged in a test. What can be seen is that Sync
// knows the logs Badger has filled and left, and leaves none of them out.
func TestBadger_syncCoversFullLogs(t *testing.T) {
	s, err := openBadger(testOptions(t.TempDir()), 1<<10, newTicker)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	// More than a memtable of 1 MB, so that Badger starts another log.
	for i := range 40 {
		batch := NewBatch()
		for j := range 100 {
			batch.Put([]byte(fmt.Sprintf("k/%d/%d", i, j)), make([]byte, 500))
		}
		batch.Put([]byte(fmt.Sprintf("k/%d/large", i)), make([]byte, 2000))
		mustApply(t, s, batch)
	}
	if err := s.Sync(context.Background()); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	files, err := os.ReadDir(s.sealed.directory)
	if err != nil {
		t.Fatal(err)
	}
	for _, suffix := range logSuffixes {
		current := lastLog(files, suffix)
		if current == "" {
			t.Fatalf("Badger has no log %s", suffix)
		}
		if flushed, known := s.sealed.seen[current]; !known || flushed {
			t.Errorf("the log in use %s: known %v, taken for a full one %v", current, known, flushed)
		}
	}
	for name, flushed := range s.sealed.seen {
		if !flushed && name != lastLog(files, filepath.Ext(name)) {
			t.Errorf("Sync left out the full log %s", name)
		}
	}
}

func TestSealedLogs(t *testing.T) {
	directory := t.TempDir()
	create := func(names ...string) {
		for _, name := range names {
			if err := os.WriteFile(filepath.Join(directory, name), []byte("log"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	logs := &sealedLogs{directory: directory}
	check := func(want map[string]bool) {
		t.Helper()
		if err := logs.sync(); err != nil {
			t.Fatalf("sync: %v", err)
		}
		if fmt.Sprint(logs.seen) != fmt.Sprint(want) {
			t.Errorf("the logs are %v, want %v", logs.seen, want)
		}
	}
	create("00001.mem", "000001.vlog", "MANIFEST", "000001.sst")
	check(map[string]bool{"00001.mem": false, "000001.vlog": false})
	create("99999.mem", "100000.mem")
	check(map[string]bool{"00001.mem": true, "99999.mem": true, "100000.mem": false, "000001.vlog": false})
	// A log that is gone is forgotten, so the list does not grow.
	if err := os.Remove(filepath.Join(directory, "00001.mem")); err != nil {
		t.Fatal(err)
	}
	check(map[string]bool{"99999.mem": true, "100000.mem": false, "000001.vlog": false})
}

// manualTicker gives the test the ticks of the garbage collection and tells
// the period it was started with and that it was stopped.
type manualTicker struct {
	ticks   chan time.Time
	periods []time.Duration
	stopped int
}

func (m *manualTicker) start(period time.Duration) (<-chan time.Time, func()) {
	m.periods = append(m.periods, period)
	return m.ticks, func() { m.stopped++ }
}

func valueLogs(t *testing.T, directory string) map[string]bool {
	t.Helper()
	files, err := os.ReadDir(directory)
	if err != nil {
		t.Fatal(err)
	}
	names := make(map[string]bool)
	for _, file := range files {
		if filepath.Ext(file.Name()) == ".vlog" {
			names[file.Name()] = true
		}
	}
	return names
}

// The garbage collection runs on the ticks of its timer: it rewrites a file
// with garbage, the live values of that file stay, and Close ends it.
func TestBadger_garbageCollection(t *testing.T) {
	path := t.TempDir()
	options := testOptions(path)
	// Values of a kilobyte go to the value log, and opening the storage again
	// starts a new file of it, so the first file can be rewritten.
	const inline = 512
	value := func(version, i int) []byte {
		return []byte(strings.Repeat(fmt.Sprintf("%d-%d.", version, i), 300))
	}
	s, err := openBadger(options, inline, newTicker)
	if err != nil {
		t.Fatal(err)
	}
	for version := range 5 {
		for i := range 100 {
			// A fifth of the keys is written once and lives in the first file.
			if version > 0 && i%5 == 0 {
				continue
			}
			batch := NewBatch()
			batch.Put([]byte(fmt.Sprintf("k/%02d", i)), value(version, i))
			mustApply(t, s, batch)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Badger learns of the garbage from a compaction, and this option makes
	// one at once.
	db, err := badger.Open(badger.DefaultOptions(path).
		WithMemTableSize(1 << 20).WithValueThreshold(inline).WithCompactL0OnClose(true).
		WithLogger(badgerLog{options.Log}))
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	options.GCEvery = 7 * time.Minute
	timer := &manualTicker{ticks: make(chan time.Time)}
	s, err = openBadger(options, inline, timer.start)
	if err != nil {
		t.Fatal(err)
	}
	if len(timer.periods) != 1 || timer.periods[0] != options.GCEvery {
		t.Errorf("the timer was started with the periods %v, want one of %s", timer.periods, options.GCEvery)
	}
	before := scan(t, s, "", nil)
	files := valueLogs(t, path)
	// The second tick is taken only when the work of the first is over.
	timer.ticks <- time.Time{}
	timer.ticks <- time.Time{}
	rewritten := 0
	left := valueLogs(t, path)
	for name := range files {
		if !left[name] {
			rewritten++
		}
	}
	if rewritten == 0 {
		t.Errorf("no file of the value log was rewritten: %v, then %v", files, left)
	}
	if after := scan(t, s, "", nil); after != before {
		t.Error("the garbage collection changed the content of the storage")
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if timer.stopped != 1 {
		t.Errorf("the timer was stopped %d times, want 1", timer.stopped)
	}
	s = mustOpen(t, testOptions(path))
	defer func() { _ = s.Close() }()
	if after := scan(t, s, "", nil); after != before {
		t.Error("the content of the storage changed after it was opened again")
	}
}

// One tick rewrites every file with enough garbage, not only the first one.
func TestBadger_garbageCollectionTakesEveryFile(t *testing.T) {
	path := t.TempDir()
	options := testOptions(path)
	const inline = 512
	// Every opening starts a new file of the value log, and every round
	// overwrites all the values of the round before: the first two files hold
	// nothing but garbage.
	for round := range 3 {
		s, err := openBadger(options, inline, newTicker)
		if err != nil {
			t.Fatal(err)
		}
		for i := range 100 {
			batch := NewBatch()
			batch.Put([]byte(fmt.Sprintf("k/%02d", i)), []byte(strings.Repeat(fmt.Sprintf("%d-%d.", round, i), 300)))
			mustApply(t, s, batch)
		}
		if err := s.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}
	db, err := badger.Open(badger.DefaultOptions(path).
		WithMemTableSize(1 << 20).WithValueThreshold(inline).WithCompactL0OnClose(true).
		WithLogger(badgerLog{options.Log}))
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	options.GCEvery = time.Minute
	timer := &manualTicker{ticks: make(chan time.Time)}
	s, err := openBadger(options, inline, timer.start)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	before, files := scan(t, s, "", nil), valueLogs(t, path)
	timer.ticks <- time.Time{}
	poll := time.NewTicker(time.Millisecond)
	defer poll.Stop()
	deadline := time.NewTimer(30 * time.Second)
	defer deadline.Stop()
	for {
		rewritten, left := 0, valueLogs(t, path)
		for name := range files {
			if !left[name] {
				rewritten++
			}
		}
		if rewritten >= 2 {
			break
		}
		select {
		case <-poll.C:
		case <-deadline.C:
			t.Fatalf("one tick rewrote %d files, want 2: %v, then %v", rewritten, files, left)
		}
	}
	if after := scan(t, s, "", nil); after != before {
		t.Error("the garbage collection changed the content of the storage")
	}
}

func TestBadger_garbageCollectionIsOff(t *testing.T) {
	timer := &manualTicker{ticks: make(chan time.Time)}
	s, err := openBadger(testOptions(t.TempDir()), maxInlineValue, timer.start)
	if err != nil {
		t.Fatal(err)
	}
	if len(timer.periods) != 0 {
		t.Errorf("the timer was started with %v at gc_every 0", timer.periods)
	}
	select {
	case timer.ticks <- time.Time{}:
		t.Error("the garbage collection takes ticks at gc_every 0")
	default:
	}
	if err := s.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
}

// Nothing of the storage runs after Close.
func TestBadger_closeLeavesNoGoroutines(t *testing.T) {
	before := runtime.NumGoroutine()
	for range 5 {
		options := testOptions(t.TempDir())
		options.GCEvery = time.Minute
		if err := mustOpen(t, options).Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}
	// A goroutine that was told to stop needs a moment to end.
	poll := time.NewTicker(time.Millisecond)
	defer poll.Stop()
	deadline := time.NewTimer(30 * time.Second)
	defer deadline.Stop()
	for runtime.NumGoroutine() > before {
		select {
		case <-poll.C:
		case <-deadline.C:
			stacks := make([]byte, 1<<16)
			t.Fatalf("%d goroutines before, %d after:\n%s", before, runtime.NumGoroutine(), stacks[:runtime.Stack(stacks, true)])
		}
	}
}
