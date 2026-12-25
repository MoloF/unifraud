package state

import (
	"context"
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"slices"
	"strings"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/feature"
	"github.com/MoloF/unifraud/internal/store"
)

// linksPrefix starts a key of a pipeline that names a link.
const linksPrefix = "links."

// Pipeline is what the state of a pipeline depends on, ready for work: the
// key, the features and the lengths of the rings. It does not change and is
// safe for concurrent use.
type Pipeline struct {
	name string
	// key is the field key of the config as it takes effect: "entity" or
	// "links.<name>".
	key string
	// link is the name of the link that is the key; empty means the ID of
	// the entity.
	link     string
	history  int
	dedup    int
	features *feature.Set
	// places tells where the state of a feature stands by the hash of its
	// definition.
	places map[feature.DefinitionHash]int
}

// NewPipeline prepares a pipeline of a checked config.
func NewPipeline(source *config.Pipeline) (*Pipeline, error) {
	features, err := feature.Compile(source)
	if err != nil {
		return nil, err
	}
	pipeline := &Pipeline{
		name:     source.Name,
		key:      source.Key,
		history:  source.History,
		dedup:    source.Dedup,
		features: features,
		places:   make(map[feature.DefinitionHash]int),
	}
	if link, ok := strings.CutPrefix(source.Key, linksPrefix); ok {
		pipeline.link = link
	}
	for place, info := range features.States() {
		pipeline.places[info.Definition] = place
	}
	return pipeline, nil
}

// Features returns the features of the pipeline.
func (p *Pipeline) Features() *feature.Set {
	return p.features
}

// KeyOf returns the key of the pipeline an event belongs to. It is false for
// an event without the link that is the key: the pipeline skips such an event
// and the caller counts it.
func (p *Pipeline) KeyOf(ev *event.Event) (string, bool) {
	key := ev.Entity.ID
	if p.link != "" {
		key = ev.Links[p.link]
	}
	return key, key != ""
}

// StoreKey is the key of the storage the state of a key lies under. The field
// key is a part of it: a link and the ID of an entity may have one value, and
// a pipeline whose field changed does not take the states of the former one.
func (p *Pipeline) StoreKey(key string) []byte {
	return store.Key(store.PrefixState, p.name, p.key, key)
}

func (p *Pipeline) owner(key string) owner {
	return owner{pipeline: p.name, field: p.key, key: key}
}

func (p *Pipeline) newState() *State {
	return &State{Features: make([]feature.State, len(p.features.States()))}
}

// load reads the state of a key from the storage, where it lies under storeKey;
// without a value the result is nil.
func (p *Pipeline) load(ctx context.Context, from store.Store, key string, storeKey []byte) (*State, int, error) {
	value, found, err := from.Get(ctx, storeKey)
	if err != nil {
		return nil, 0, p.readError(key, err)
	}
	if !found {
		return nil, 0, nil
	}
	state, err := p.decode(value)
	if err != nil {
		return nil, 0, p.readError(key, err)
	}
	return state, len(value), nil
}

func (p *Pipeline) readError(key string, err error) error {
	return fmt.Errorf("read state of pipeline %s, key %q: %w", p.name, key, err)
}

// View is the state of a key with its vector.
type View struct {
	State *State
	// Vector is read at the moment State.LastSeen.
	Vector []float64
	Counts []feature.Counts
}

// Read reads a key outside of the processing loop: the last committed value,
// at the last moment of the key and not of the clock. It is false when the
// key has no state.
func (p *Pipeline) Read(ctx context.Context, from store.Store, key string) (View, bool, error) {
	state, _, err := p.load(ctx, from, key, p.StoreKey(key))
	if err != nil || state == nil {
		return View{}, false, err
	}
	run := p.features.NewRun()
	vector := run.Read(state.Features, state.LastSeen)
	return View{State: state, Vector: vector, Counts: run.Counts()}, true, nil
}

// apply applies an event to a state and returns the vector after it. It is
// false for a repeat: the state is then as it was.
func (p *Pipeline) apply(run *feature.Run, state *State, ev *event.Event) ([]float64, bool) {
	hash := eventHash(ev.Route, ev.ID)
	if p.dedup > 0 && slices.Contains(state.Dedup, hash) {
		return nil, false
	}
	at := ev.Time.UTC()
	if state.Count == 0 || at.Before(state.FirstSeen) {
		state.FirstSeen = at
	}
	if state.Count == 0 || at.After(state.LastSeen) {
		state.LastSeen = at
	}
	state.Count++
	state.Dedup = push(state.Dedup, hash, p.dedup)
	if p.history > 0 {
		state.History = push(state.History, newEntry(ev, at), p.history)
	}
	return run.Apply(state.Features, ev, state.LastSeen), true
}

// eventHash is the hash of an event for the deduplication. The length of the
// route stands first: without it the pairs ("a", "bc") and ("ab", "c") would
// be one.
func eventHash(route, id string) uint64 {
	var length [binary.MaxVarintLen64]byte
	size := binary.PutUvarint(length[:], uint64(len(route)))
	hash := fnv.New64a()
	// Write of a hash never fails.
	_, _ = hash.Write(length[:size])
	_, _ = hash.Write([]byte(route))
	_, _ = hash.Write([]byte(id))
	return hash.Sum64()
}
