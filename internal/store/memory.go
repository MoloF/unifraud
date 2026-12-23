package store

import (
	"bytes"
	"container/heap"
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

// Memory is the storage in memory, for tests and short demos: nothing is left
// of it when the process stops. It has no limit of a transaction and nothing
// to sync.
type Memory struct {
	budget Budget
	now    func() time.Time

	mu      sync.RWMutex
	closed  bool
	entries map[string]memoryEntry
	// expiries holds the moments the entries with a TTL expire at, the
	// nearest first. An entry that was overwritten leaves its old moment
	// here until it comes.
	expiries expiryHeap
}

type memoryEntry struct {
	value []byte
	// expires is zero for an entry without a TTL.
	expires time.Time
}

func (e memoryEntry) alive(now time.Time) bool {
	return e.expires.IsZero() || now.Before(e.expires)
}

// NewMemory returns an empty storage in memory. budget is what it tells its
// writers; the zero Budget sets none. now is the clock the TTL of the entries
// is counted by.
func NewMemory(budget Budget, now func() time.Time) *Memory {
	return &Memory{budget: budget, now: now, entries: make(map[string]memoryEntry)}
}

// Get implements Store.
func (m *Memory) Get(ctx context.Context, key []byte) ([]byte, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, fmt.Errorf("get: %w", err)
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed {
		return nil, false, fmt.Errorf("get: %w", ErrClosed)
	}
	if len(key) == 0 {
		return nil, false, fmt.Errorf("get: %w: it is empty", ErrInvalidKey)
	}
	entry, ok := m.entries[string(key)]
	if !ok || !entry.alive(m.now()) {
		return nil, false, nil
	}
	return append([]byte{}, entry.value...), true, nil
}

// Scan implements Store.
func (m *Memory) Scan(ctx context.Context, prefix, after []byte, visit func(key, value []byte) (bool, error)) error {
	type pair struct {
		key   string
		value []byte
	}
	m.mu.RLock()
	if m.closed {
		m.mu.RUnlock()
		return fmt.Errorf("scan: %w", ErrClosed)
	}
	// The pairs are gathered under the lock and visited without it: visit
	// may call the storage. The stored values are never changed in place.
	now := m.now()
	var pairs []pair
	for key, entry := range m.entries {
		if strings.HasPrefix(key, string(prefix)) && (after == nil || key > string(after)) && entry.alive(now) {
			pairs = append(pairs, pair{key: key, value: entry.value})
		}
	}
	m.mu.RUnlock()

	sort.Slice(pairs, func(i, j int) bool { return pairs[i].key < pairs[j].key })
	for _, p := range pairs {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("scan: %w", err)
		}
		more, err := visit([]byte(p.key), p.value)
		if err != nil || !more {
			return err
		}
	}
	return nil
}

// Apply implements Store.
func (m *Memory) Apply(ctx context.Context, batch *Batch) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("apply: %w", err)
	}
	if err := batch.check(); err != nil {
		return fmt.Errorf("apply: %w", err)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return fmt.Errorf("apply: %w", ErrClosed)
	}
	now := m.now()
	for i := range batch.ops {
		op := &batch.ops[i]
		if op.delete {
			delete(m.entries, string(op.key))
			continue
		}
		entry := memoryEntry{value: bytes.Clone(op.value)}
		if op.hasTTL {
			entry.expires = now.Add(op.ttl)
			heap.Push(&m.expiries, expiry{at: entry.expires, key: string(op.key)})
		}
		m.entries[string(op.key)] = entry
	}
	m.dropExpired(now)
	return nil
}

// dropExpired frees the entries whose TTL has passed.
func (m *Memory) dropExpired(now time.Time) {
	for len(m.expiries) > 0 && !now.Before(m.expiries[0].at) {
		key := heap.Pop(&m.expiries).(expiry).key
		if entry, ok := m.entries[key]; ok && !entry.alive(now) {
			delete(m.entries, key)
		}
	}
}

// Sync implements Store: there is no disk to flush to.
func (m *Memory) Sync(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("sync: %w", err)
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed {
		return fmt.Errorf("sync: %w", ErrClosed)
	}
	return nil
}

// Close implements Store and frees the data.
func (m *Memory) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return fmt.Errorf("close: %w", ErrClosed)
	}
	m.closed = true
	m.entries = nil
	m.expiries = nil
	return nil
}

// Budget implements Store.
func (m *Memory) Budget() Budget {
	return m.budget
}

type expiry struct {
	at  time.Time
	key string
}

// expiryHeap implements heap.Interface.
type expiryHeap []expiry

func (h expiryHeap) Len() int           { return len(h) }
func (h expiryHeap) Less(i, j int) bool { return h[i].at.Before(h[j].at) }
func (h expiryHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }

func (h *expiryHeap) Push(item any) { *h = append(*h, item.(expiry)) }

func (h *expiryHeap) Pop() any {
	old := *h
	last := old[len(old)-1]
	old[len(old)-1] = expiry{}
	*h = old[:len(old)-1]
	return last
}
