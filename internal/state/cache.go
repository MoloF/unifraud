package state

import (
	"container/list"
	"context"

	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/feature"
	"github.com/MoloF/unifraud/internal/store"
)

// Cache holds the decoded states of a pipeline in front of the storage. It is
// split into shards, and each shard belongs to one worker of the processing
// loop: shards work in parallel, a shard does not. The caller gives all the
// events of a key to one shard.
type Cache struct {
	shards []*Shard
}

// NewCache returns an empty cache of a pipeline. capacity is the number of
// the states of the whole cache; a shard holds at least one.
func NewCache(pipeline *Pipeline, from store.Store, shards, capacity int) *Cache {
	cache := &Cache{shards: make([]*Shard, max(1, shards))}
	for i := range cache.shards {
		// The first shards take the remainder of the division.
		share := capacity / len(cache.shards)
		if i < capacity%len(cache.shards) {
			share++
		}
		cache.shards[i] = &Shard{store: from, capacity: max(1, share), uncommitted: make(map[owner][]byte)}
	}
	cache.SetPipeline(pipeline)
	return cache
}

// Shards is the number of the shards.
func (c *Cache) Shards() int {
	return len(c.shards)
}

// Shard returns a shard by its number, from 0.
func (c *Cache) Shard(number int) *Shard {
	return c.shards[number]
}

// SetPipeline puts a pipeline of a new config in the place of the old one and
// drops the decoded states: they follow the old definitions. The values that
// are not committed yet stay readable, each for a pipeline with the name and
// the field key it was written under. No shard works during the call.
func (c *Cache) SetPipeline(pipeline *Pipeline) {
	for _, shard := range c.shards {
		shard.pipeline = pipeline
		shard.run = pipeline.features.NewRun()
		shard.states = make(map[string]*list.Element)
		shard.recent = list.New()
	}
}

// Len is the number of the decoded states the cache holds.
func (c *Cache) Len() int {
	total := 0
	for _, shard := range c.shards {
		total += len(shard.states)
	}
	return total
}

// Committed tells that every value Apply returned so far is in the storage.
// No shard works during the call.
func (c *Cache) Committed() {
	for _, shard := range c.shards {
		clear(shard.uncommitted)
	}
}

// Shard is a part of the cache with one writer.
type Shard struct {
	pipeline *Pipeline
	store    store.Store
	run      *feature.Run
	capacity int
	// states holds the elements of recent by the key of the pipeline;
	// recent holds *cached, the most recently used one first.
	states map[string]*list.Element
	recent *list.List
	// uncommitted are the values the storage does not have yet. A state
	// that leaves the cache before its batch is committed is read back from
	// here.
	uncommitted map[owner][]byte
}

// owner is what a state belongs to, the parts of its key of the storage. The
// key alone is not enough: a new config may change the pipeline of a shard in
// the middle of a batch.
type owner struct {
	pipeline, field, key string
}

// cached is a decoded state in the cache.
type cached struct {
	key   string
	state *State
	// storeKey is the key of the state in the storage. The events of the key
	// share it: the ID of an entity may be long, and one record may give
	// thousands of its events.
	storeKey []byte
	// size is the length of the last encoded value: the next one is about as
	// long.
	size int
}

// Applied is what an event did to a key.
type Applied struct {
	// Repeated tells that the event had been applied already. Nothing is
	// changed then and the other fields but State are empty.
	Repeated bool
	// StoreKey and Value go into the batch of the storage. The caller does
	// not change them.
	StoreKey []byte
	Value    []byte
	// State, Vector and Counts are valid until the next call of the shard,
	// and the caller does not change them.
	State  *State
	Vector []float64
	Counts []feature.Counts
}

// Apply applies an event to the state of a key. An error means the state was
// not read: nothing is changed, and the value in the storage is as it was.
func (s *Shard) Apply(ctx context.Context, key string, ev *event.Event) (Applied, error) {
	entry, err := s.get(ctx, key)
	if err != nil {
		return Applied{}, err
	}
	vector, applied := s.pipeline.apply(s.run, entry.state, ev)
	if !applied {
		return Applied{Repeated: true, State: entry.state}, nil
	}
	value := s.pipeline.encode(entry.state, entry.size+entry.size/8+64)
	entry.size = len(value)
	s.uncommitted[s.pipeline.owner(key)] = value
	return Applied{
		StoreKey: entry.storeKey,
		Value:    value,
		State:    entry.state,
		Vector:   vector,
		Counts:   s.run.Counts(),
	}, nil
}

// get returns the last state of a key: from the cache, from the values that
// are not committed or from the storage. A key without a state gets an empty
// one.
func (s *Shard) get(ctx context.Context, key string) (*cached, error) {
	if element, ok := s.states[key]; ok {
		s.recent.MoveToFront(element)
		return element.Value.(*cached), nil
	}
	entry := &cached{key: key, storeKey: s.pipeline.StoreKey(key)}
	var err error
	if value, ok := s.uncommitted[s.pipeline.owner(key)]; ok {
		if entry.state, err = s.pipeline.decode(value); err != nil {
			return nil, s.pipeline.readError(key, err)
		}
		entry.size = len(value)
	} else if entry.state, entry.size, err = s.pipeline.load(ctx, s.store, key, entry.storeKey); err != nil {
		return nil, err
	}
	if entry.state == nil {
		entry.state = s.pipeline.newState()
	}
	// The oldest state leaves before the new one enters. Its last value is
	// in a batch already.
	if s.recent.Len() >= s.capacity {
		oldest := s.recent.Back()
		s.recent.Remove(oldest)
		delete(s.states, oldest.Value.(*cached).key)
	}
	s.states[key] = s.recent.PushFront(entry)
	return entry, nil
}
