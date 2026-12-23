package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeClock is a clock the test moves.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 3, 3, 9, 15, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func testOptions(path string) BadgerOptions {
	return BadgerOptions{Path: path, MemtableMB: 1, BlockCacheMB: 1, Log: slog.New(slog.DiscardHandler)}
}

func mustOpen(t *testing.T, options BadgerOptions) *Badger {
	t.Helper()
	s, err := OpenBadger(options)
	if err != nil {
		t.Fatalf("OpenBadger: %v", err)
	}
	return s
}

func mustApply(t *testing.T, s Store, batch *Batch) {
	t.Helper()
	if err := s.Apply(context.Background(), batch); err != nil {
		t.Fatalf("Apply: %v", err)
	}
}

func mustGet(t *testing.T, s Store, key string) (string, bool) {
	t.Helper()
	value, found, err := s.Get(context.Background(), []byte(key))
	if err != nil {
		t.Fatalf("Get(%q): %v", key, err)
	}
	return string(value), found
}

// scan returns the pairs of a walk as "key=value", joined with spaces.
func scan(t *testing.T, s Store, prefix string, after []byte) string {
	t.Helper()
	var pairs []string
	err := s.Scan(context.Background(), []byte(prefix), after, func(key, value []byte) (bool, error) {
		pairs = append(pairs, string(key)+"="+string(value))
		return true, nil
	})
	if err != nil {
		t.Fatalf("Scan(%q): %v", prefix, err)
	}
	return strings.Join(pairs, " ")
}

// implementations are the storages one set of tests runs on. expire waits
// until the TTL of the entries written before it passes.
var implementations = []struct {
	name string
	open func(t *testing.T) (s Store, expire func(ttl time.Duration, gone func() bool))
}{
	{"badger", func(t *testing.T) (Store, func(time.Duration, func() bool)) {
		s := mustOpen(t, testOptions(t.TempDir()))
		return s, func(ttl time.Duration, gone func() bool) {
			// Badger reads the clock of the machine: the test waits for the
			// condition, and the deadline only bounds a failure.
			poll := time.NewTicker(10 * time.Millisecond)
			defer poll.Stop()
			deadline := time.NewTimer(ttl + 30*time.Second)
			defer deadline.Stop()
			for !gone() {
				select {
				case <-poll.C:
				case <-deadline.C:
					t.Fatalf("the entries are still there long after their TTL of %s", ttl)
				}
			}
		}
	}},
	{"memory", func(*testing.T) (Store, func(time.Duration, func() bool)) {
		clock := newFakeClock()
		return NewMemory(Budget{}, clock.Now), func(ttl time.Duration, _ func() bool) { clock.Advance(ttl) }
	}},
}

// onEach runs a test on every implementation and closes the storage after it.
func onEach(t *testing.T, test func(t *testing.T, s Store)) {
	for _, implementation := range implementations {
		t.Run(implementation.name, func(t *testing.T) {
			s, _ := implementation.open(t)
			t.Cleanup(func() {
				if err := s.Close(); err != nil && !errors.Is(err, ErrClosed) {
					t.Errorf("Close: %v", err)
				}
			})
			test(t, s)
		})
	}
}

func TestStore_getAndApply(t *testing.T) {
	onEach(t, func(t *testing.T, s Store) {
		if _, found := mustGet(t, s, "k/1"); found {
			t.Error("an empty storage has the key")
		}
		batch := NewBatch()
		batch.Put([]byte("k/1"), []byte("one"))
		batch.Put([]byte("k/2"), []byte("two"))
		batch.Put([]byte("k/empty"), nil)
		mustApply(t, s, batch)
		if value, found := mustGet(t, s, "k/1"); !found || value != "one" {
			t.Errorf("k/1 = %q, %v", value, found)
		}
		if value, found := mustGet(t, s, "k/empty"); !found || value != "" {
			t.Errorf("k/empty = %q, %v; want an empty value that is there", value, found)
		}

		batch = NewBatch()
		batch.Delete([]byte("k/1"))
		batch.Put([]byte("k/2"), []byte("second"))
		batch.Delete([]byte("k/none"))
		mustApply(t, s, batch)
		if got, want := scan(t, s, "k/", nil), "k/2=second k/empty="; got != want {
			t.Errorf("the storage has %q, want %q", got, want)
		}
	})
}

// The bytes a caller holds after a call are its own.
func TestStore_bytesAreCopied(t *testing.T) {
	onEach(t, func(t *testing.T, s Store) {
		key, value := []byte("k/1"), []byte("one")
		batch := NewBatch()
		batch.Put(key, value)
		mustApply(t, s, batch)
		key[2], value[0] = 'x', 'x'
		got, _, err := s.Get(context.Background(), []byte("k/1"))
		if err != nil || string(got) != "one" {
			t.Fatalf("k/1 = %q, %v", got, err)
		}
		got[0] = 'x'
		if value, _ := mustGet(t, s, "k/1"); value != "one" {
			t.Errorf("k/1 = %q after the caller changed what Get gave", value)
		}
	})
}

func TestStore_lastOperationOfKeyHolds(t *testing.T) {
	onEach(t, func(t *testing.T, s Store) {
		batch := NewBatch()
		batch.Put([]byte("k/put"), []byte("first"))
		batch.Put([]byte("k/put"), []byte("last"))
		batch.Put([]byte("k/deleted"), []byte("first"))
		batch.Delete([]byte("k/deleted"))
		batch.Delete([]byte("k/again"))
		batch.PutTTL([]byte("k/again"), []byte("short"), 0)
		batch.Put([]byte("k/again"), []byte("last"))
		if batch.Len() != 3 {
			t.Errorf("the batch has %d operations, want 3, one for each key", batch.Len())
		}
		if want := int64(len("k/put"+"last"+"k/deleted"+"k/again"+"last") + 3*opOverhead); batch.Size() != want {
			t.Errorf("the size of the batch is %d, want %d", batch.Size(), want)
		}
		mustApply(t, s, batch)
		if got, want := scan(t, s, "k/", nil), "k/again=last k/put=last"; got != want {
			t.Errorf("the storage has %q, want %q", got, want)
		}
	})
}

func TestStore_emptyBatch(t *testing.T) {
	onEach(t, func(t *testing.T, s Store) {
		mustApply(t, s, NewBatch())
		if got := scan(t, s, "", nil); got != "" {
			t.Errorf("the storage has %q", got)
		}
	})
}

func TestStore_invalidKey(t *testing.T) {
	onEach(t, func(t *testing.T, s Store) {
		longest := bytes.Repeat([]byte("k"), MaxKeyLen)
		for name, key := range map[string][]byte{"empty": {}, "too long": append(longest, 'k')} {
			batch := NewBatch()
			batch.Put([]byte("a"), []byte("1"))
			batch.Put(key, []byte("1"))
			if err := s.Apply(context.Background(), batch); !errors.Is(err, ErrInvalidKey) {
				t.Errorf("Apply with a key that is %s: %v, want ErrInvalidKey", name, err)
			}
		}
		if _, _, err := s.Get(context.Background(), nil); !errors.Is(err, ErrInvalidKey) {
			t.Errorf("Get of an empty key: %v, want ErrInvalidKey", err)
		}
		if got := scan(t, s, "", nil); got != "" {
			t.Error("a batch with an invalid key left something in the storage")
		}
		batch := NewBatch()
		batch.Put(longest[:MaxKeyLen], []byte("1"))
		mustApply(t, s, batch)
	})
}

// A reader that runs together with a writer sees a batch whole or not at all.
func TestStore_batchIsAtomicForReader(t *testing.T) {
	onEach(t, func(t *testing.T, s Store) {
		const keys, batches = 20, 100
		write := func(version int) {
			batch := NewBatch()
			for i := range keys {
				batch.Put([]byte(fmt.Sprintf("k/%02d", i)), []byte(fmt.Sprint(version)))
			}
			mustApply(t, s, batch)
		}
		write(0)

		done := make(chan struct{})
		failures := make(chan error, 1)
		var readers sync.WaitGroup
		for range 2 {
			readers.Add(1)
			go func() {
				defer readers.Done()
				for {
					seen := make(map[string]int)
					err := s.Scan(context.Background(), []byte("k/"), nil, func(_, value []byte) (bool, error) {
						seen[string(value)]++
						return true, nil
					})
					if err != nil || len(seen) != 1 {
						select {
						case failures <- fmt.Errorf("a walk saw the versions %v (err = %v), want one", seen, err):
						default:
						}
						return
					}
					select {
					case <-done:
						return
					default:
					}
				}
			}()
		}
		for version := 1; version <= batches; version++ {
			write(version)
		}
		close(done)
		readers.Wait()
		select {
		case err := <-failures:
			t.Error(err)
		default:
		}
	})
}

// Several goroutines apply batches at once, and each batch stays whole.
func TestStore_applyInParallel(t *testing.T) {
	onEach(t, func(t *testing.T, s Store) {
		const writers, batches, keys = 4, 20, 10
		var running sync.WaitGroup
		errs := make([]error, writers)
		for writer := range writers {
			running.Add(1)
			go func() {
				defer running.Done()
				for range batches {
					batch := NewBatch()
					for i := range keys {
						batch.Put([]byte(fmt.Sprintf("k/%d", i)), []byte(fmt.Sprint(writer)))
					}
					if err := s.Apply(context.Background(), batch); err != nil {
						errs[writer] = err
						return
					}
				}
			}()
		}
		running.Wait()
		if err := errors.Join(errs...); err != nil {
			t.Fatal(err)
		}
		seen := make(map[string]bool)
		for i := range keys {
			value, _ := mustGet(t, s, fmt.Sprintf("k/%d", i))
			seen[value] = true
		}
		if len(seen) != 1 {
			t.Errorf("the keys are of the writers %v, want one: the last batch holds whole", seen)
		}
	})
}

func TestStore_expiredKeyIsNotSeen(t *testing.T) {
	// Badger counts in whole seconds: a shorter TTL may be over at once.
	const ttl = 2 * time.Second
	for _, implementation := range implementations {
		t.Run(implementation.name, func(t *testing.T) {
			s, expire := implementation.open(t)
			defer func() { _ = s.Close() }()
			batch := NewBatch()
			batch.Put([]byte("k/kept"), []byte("1"))
			batch.PutTTL([]byte("k/long"), []byte("1"), 24*time.Hour)
			batch.PutTTL([]byte("k/short"), []byte("1"), ttl)
			batch.PutTTL([]byte("k/zero"), []byte("1"), 0)
			mustApply(t, s, batch)
			if got, want := scan(t, s, "k/long", nil), "k/long=1"; got != want {
				t.Fatalf("the storage has %q, want %q", got, want)
			}
			if _, found := mustGet(t, s, "k/zero"); found {
				t.Error("a key with a TTL of zero is there")
			}
			expire(ttl, func() bool {
				_, found := mustGet(t, s, "k/short")
				return !found
			})
			if _, found := mustGet(t, s, "k/short"); found {
				t.Error("Get sees a key whose TTL has passed")
			}
			if got, want := scan(t, s, "k/", nil), "k/kept=1 k/long=1"; got != want {
				t.Errorf("Scan gives %q, want %q", got, want)
			}
		})
	}
}

func TestStore_scan(t *testing.T) {
	onEach(t, func(t *testing.T, s Store) {
		batch := NewBatch()
		for _, key := range []string{"b/2", "b/10", "a/1", "b/1", "c/1", "b/\xff", "b", "b0"} {
			batch.Put([]byte(key), []byte("v"))
		}
		mustApply(t, s, batch)
		cases := []struct {
			name   string
			prefix string
			after  []byte
			want   string
		}{
			{"ascending bytes", "b/", nil, "b/1=v b/10=v b/2=v b/\xff=v"},
			{"after a key", "b/", []byte("b/10"), "b/2=v b/\xff=v"},
			{"after a key that is not there", "b/", []byte("b/11"), "b/2=v b/\xff=v"},
			{"after the last key", "b/", []byte("b/\xff"), ""},
			{"after a key before the prefix", "b/", []byte("a"), "b/1=v b/10=v b/2=v b/\xff=v"},
			{"after a key past the prefix", "b/", []byte("c"), ""},
			{"everything", "", nil, "a/1=v b=v b/1=v b/10=v b/2=v b/\xff=v b0=v c/1=v"},
			{"no such prefix", "x/", nil, ""},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				if got := scan(t, s, tc.prefix, tc.after); got != tc.want {
					t.Errorf("Scan gives %q, want %q", got, tc.want)
				}
			})
		}
	})
}

func TestStore_scanStops(t *testing.T) {
	onEach(t, func(t *testing.T, s Store) {
		batch := NewBatch()
		for i := range 5 {
			batch.Put([]byte(fmt.Sprintf("k/%d", i)), []byte("v"))
		}
		mustApply(t, s, batch)

		visited := 0
		err := s.Scan(context.Background(), []byte("k/"), nil, func(key, _ []byte) (bool, error) {
			visited++
			// The storage may be read from inside a walk.
			if _, found := mustGet(t, s, string(key)); !found {
				t.Errorf("Get does not see %q", key)
			}
			return visited < 2, nil
		})
		if err != nil || visited != 2 {
			t.Errorf("the walk visited %d keys (err = %v), want 2", visited, err)
		}

		visited = 0
		failure := errors.New("enough")
		err = s.Scan(context.Background(), []byte("k/"), nil, func(_, _ []byte) (bool, error) {
			visited++
			return true, failure
		})
		if err != failure || visited != 1 {
			t.Errorf("the walk visited %d keys and gave %v, want 1 and the error of visit", visited, err)
		}

		visited = 0
		ctx, cancel := context.WithCancel(context.Background())
		err = s.Scan(ctx, []byte("k/"), nil, func(_, _ []byte) (bool, error) {
			visited++
			cancel()
			return true, nil
		})
		if !errors.Is(err, context.Canceled) || visited != 1 {
			t.Errorf("the walk visited %d keys and gave %v, want 1 and the cancellation", visited, err)
		}
	})
}

// A part of a key that comes from the data and has "/" in it is not in the
// walk over the keys of a part that starts the same.
func TestStore_scanOverEscapedParts(t *testing.T) {
	onEach(t, func(t *testing.T, s Store) {
		batch := NewBatch()
		for _, entity := range []string{"a", "a/b", "a%2Fb", "ab"} {
			batch.Put(Key("de", "orders", entity, "1"), []byte(entity))
		}
		mustApply(t, s, batch)
		if batch.Len() != 4 {
			t.Fatalf("the four parts gave %d keys", batch.Len())
		}
		for _, entity := range []string{"a", "a/b", "a%2Fb", "ab"} {
			prefix := string(KeyPrefix("de", "orders", entity))
			if got, want := scan(t, s, prefix, nil), prefix+"1="+entity; got != want {
				t.Errorf("the walk over %q gives %q, want %q", entity, got, want)
			}
		}
	})
}

func TestStore_afterClose(t *testing.T) {
	onEach(t, func(t *testing.T, s Store) {
		if err := s.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		ctx := context.Background()
		full := NewBatch()
		full.Put([]byte("k"), nil)
		_, _, getErr := s.Get(ctx, []byte("k"))
		operations := []struct {
			name string
			err  error
		}{
			{"Get", getErr},
			{"Scan", s.Scan(ctx, nil, nil, func(_, _ []byte) (bool, error) { return true, nil })},
			{"Apply", s.Apply(ctx, full)},
			{"Apply of an empty batch", s.Apply(ctx, NewBatch())},
			{"Sync", s.Sync(ctx)},
			{"Close", s.Close()},
		}
		for _, operation := range operations {
			if !errors.Is(operation.err, ErrClosed) {
				t.Errorf("%s after Close: %v, want ErrClosed", operation.name, operation.err)
			}
		}
	})
}

// Close may come while other goroutines use the storage: each operation
// either works or returns ErrClosed.
func TestStore_closeWhileInUse(t *testing.T) {
	onEach(t, func(t *testing.T, s Store) {
		const users = 4
		var ready, running sync.WaitGroup
		errs := make([]error, users)
		for user := range users {
			ready.Add(1)
			running.Add(1)
			go func() {
				defer running.Done()
				for i := 0; ; i++ {
					batch := NewBatch()
					batch.Put([]byte(fmt.Sprintf("k/%d", user)), []byte(fmt.Sprint(i)))
					err := s.Apply(context.Background(), batch)
					if err == nil {
						err = s.Scan(context.Background(), []byte("k/"), nil, func(_, _ []byte) (bool, error) { return true, nil })
					}
					if err == nil {
						err = s.Sync(context.Background())
					}
					if i == 0 {
						ready.Done()
					}
					if err != nil {
						errs[user] = err
						return
					}
				}
			}()
		}
		ready.Wait()
		if err := s.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
		running.Wait()
		for _, err := range errs {
			if !errors.Is(err, ErrClosed) {
				t.Errorf("an operation ended with %v, want ErrClosed", err)
			}
		}
	})
}

func TestStore_cancelledContext(t *testing.T) {
	onEach(t, func(t *testing.T, s Store) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		batch := NewBatch()
		batch.Put([]byte("k"), []byte("1"))
		if err := s.Apply(ctx, batch); !errors.Is(err, context.Canceled) {
			t.Errorf("Apply: %v, want the cancellation", err)
		}
		if _, _, err := s.Get(ctx, []byte("k")); !errors.Is(err, context.Canceled) {
			t.Errorf("Get: %v, want the cancellation", err)
		}
		if err := s.Sync(ctx); !errors.Is(err, context.Canceled) {
			t.Errorf("Sync: %v, want the cancellation", err)
		}
		if got := scan(t, s, "", nil); got != "" {
			t.Errorf("the storage has %q after an Apply that was cancelled", got)
		}
	})
}

func TestMemory_budgetIsGiven(t *testing.T) {
	want := Budget{Bytes: 1000, Ops: 7}
	s := NewMemory(want, newFakeClock().Now)
	if got := s.Budget(); got != want {
		t.Errorf("Budget = %+v, want %+v", got, want)
	}
	// The budget is for the writer: the storage in memory has no limit.
	batch := NewBatch()
	for i := range 10 {
		batch.Put([]byte(fmt.Sprintf("k/%d", i)), make([]byte, 1000))
	}
	mustApply(t, s, batch)
}

// The storage in memory frees the entries whose TTL has passed, and an entry
// that was written again keeps its new TTL.
func TestMemory_freesExpired(t *testing.T) {
	clock := newFakeClock()
	s := NewMemory(Budget{}, clock.Now)
	batch := NewBatch()
	for i := range 100 {
		batch.PutTTL([]byte(fmt.Sprintf("k/%d", i)), []byte("1"), time.Minute)
	}
	mustApply(t, s, batch)
	batch = NewBatch()
	batch.PutTTL([]byte("k/0"), []byte("2"), time.Hour)
	batch.Put([]byte("k/1"), []byte("2"))
	mustApply(t, s, batch)

	clock.Advance(time.Minute)
	mustApply(t, s, NewBatch())
	if len(s.entries) != 2 || len(s.expiries) != 1 {
		t.Errorf("the storage holds %d entries and %d moments, want 2 and 1", len(s.entries), len(s.expiries))
	}
	if got, want := scan(t, s, "k/", nil), "k/0=2 k/1=2"; got != want {
		t.Errorf("the storage has %q, want %q", got, want)
	}
}

func TestKey(t *testing.T) {
	cases := []struct {
		name   string
		prefix string
		parts  []string
		want   string
	}{
		{"state", PrefixState, []string{"user-orders", "1042"}, "s/user-orders/1042"},
		{"slash", PrefixState, []string{"user-orders", "a/b"}, "s/user-orders/a%2Fb"},
		{"percent", PrefixState, []string{"user-orders", "a%2Fb"}, "s/user-orders/a%252Fb"},
		{"empty part", PrefixState, []string{"user-orders", ""}, "s/user-orders/"},
		{"other bytes stay", PrefixState, []string{"p", "\x00é \xff"}, "s/p/\x00é \xff"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := string(Key(tc.prefix, tc.parts...)); got != tc.want {
				t.Errorf("Key = %q, want %q", got, tc.want)
			}
		})
	}
	if got := string(KeyPrefix("de", "p", "a/b")); got != "de/p/a%2Fb/" {
		t.Errorf("KeyPrefix = %q", got)
	}
}
