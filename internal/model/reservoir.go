package model

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"

	"github.com/MoloF/unifraud/internal/store"
)

const (
	samplesVersion = 1
	// The parts of the keys of the samples after the name of the pipeline.
	samplesReservoir = "r"
	samplesLabeled   = "l"
)

// sampleCounts are the counters of the samples of a pipeline.
type sampleCounts struct {
	// schemaHash and size are of the vectors in the reservoir. With another schema
	// or size the pipeline starts the reservoir anew.
	schemaHash string
	size       int64
	// seen is the number of decisions since the reservoir was started.
	seen int64
	// labeled is the number of snapshots by the name of the label and its value.
	labeled map[string][2]int64
}

// rows is how many slots of the reservoir are filled for a pipeline as it is now.
func (c *sampleCounts) rows(p *Pipeline) int64 {
	if !c.belongs(p) {
		return 0
	}
	return min(c.seen, c.size)
}

func (c *sampleCounts) belongs(p *Pipeline) bool {
	return c.schemaHash == p.SchemaHash && c.size == int64(p.Model.Train.Reservoir)
}

// countsValue is the value of the storage. The pointers let the reader tell a field
// that is not there from a zero.
type countsValue struct {
	V          int                      `json:"v"`
	SchemaHash *string                  `json:"schema_hash"`
	Reservoir  *int64                   `json:"reservoir"`
	Seen       *int64                   `json:"seen"`
	Labeled    *map[string]labeledValue `json:"labeled"`
}

type labeledValue struct {
	Zero *int64 `json:"0"`
	One  *int64 `json:"1"`
}

func countsKey(pipeline string) []byte {
	return store.Key(store.PrefixSampleCounts, pipeline)
}

func (c *sampleCounts) encode() ([]byte, error) {
	labeled := make(map[string]labeledValue, len(c.labeled))
	for label, counts := range c.labeled {
		labeled[label] = labeledValue{Zero: &counts[0], One: &counts[1]}
	}
	return store.EncodeJSON(countsValue{
		V: samplesVersion, SchemaHash: &c.schemaHash, Reservoir: &c.size, Seen: &c.seen, Labeled: &labeled,
	})
}

func decodeCounts(encoded []byte) (sampleCounts, error) {
	var value countsValue
	if err := store.DecodeVersionedJSON(encoded, samplesVersion, &value); err != nil {
		return sampleCounts{}, err
	}
	if value.SchemaHash == nil || value.Reservoir == nil || value.Seen == nil || value.Labeled == nil {
		return sampleCounts{}, errFieldMissing
	}
	c := sampleCounts{schemaHash: *value.SchemaHash, size: *value.Reservoir, seen: *value.Seen, labeled: make(map[string][2]int64)}
	if c.schemaHash == "" {
		return sampleCounts{}, errors.New("the hash of the schema is empty")
	}
	if c.size < 0 || c.seen < 0 {
		return sampleCounts{}, errBelowZero
	}
	for label, counts := range *value.Labeled {
		if counts.Zero == nil || counts.One == nil {
			return sampleCounts{}, errFieldMissing
		}
		if *counts.Zero < 0 || *counts.One < 0 {
			return sampleCounts{}, errBelowZero
		}
		c.labeled[label] = [2]int64{*counts.Zero, *counts.One}
	}
	return c, nil
}

var errBelowZero = errors.New("a counter is below zero")

// readCounts returns the counters of a pipeline, empty ones when the storage has
// none.
func readCounts(ctx context.Context, s store.Store, pipeline string) (sampleCounts, error) {
	key := countsKey(pipeline)
	encoded, found, err := s.Get(ctx, key)
	if err != nil {
		return sampleCounts{}, fmt.Errorf("read %s: %w: %w", key, store.ErrGet, err)
	}
	if !found {
		return sampleCounts{}, nil
	}
	c, err := decodeCounts(encoded)
	if err != nil {
		return sampleCounts{}, fmt.Errorf("read %s: %w", key, err)
	}
	return c, nil
}

// reservoir keeps an even sample of all the vectors a pipeline has seen: every one
// of them is in it with the same probability. It belongs to the loop.
type reservoir struct {
	counts sampleCounts
	// hashed is the buffer for the input of the hash: a decision costs no
	// allocation while the reservoir does not take it.
	hashed []byte
}

// add counts a decision and puts its row into writes when the reservoir takes it.
// score is nil when the champion has given none.
func (r *reservoir) add(writes *store.Batch, p *Pipeline, d *Decided, score *float64) error {
	c := &r.counts
	if !c.belongs(p) {
		// The rows that are in the storage stay there until others take their
		// slots: a reader looks no further than seen.
		c.schemaHash, c.size, c.seen = p.SchemaHash, int64(p.Model.Train.Reservoir), 0
	}
	c.seen++
	slot, taken := r.slotOf(p.Name, d, c.seen, c.size)
	if !taken {
		return nil
	}
	key := slotKey(p.Name, slot)
	at := d.Time.UnixMilli()
	vector := d.Vector
	if vector == nil {
		vector = []float64{}
	}
	encoded, err := store.EncodeJSON(reservoirValue{
		V: samplesVersion, Time: &at, Key: &d.Key, EventType: d.EventType, Vector: vector, Score: score,
	})
	if err != nil {
		return fmt.Errorf("encode %s: %w", key, err)
	}
	writes.Put(key, encoded)
	return nil
}

// slotOf returns the slot the decision of the number seen takes, from 1, and false
// when the reservoir lets it go. The number is not random but a hash of the
// decision: the same input gives the same reservoir, after a crash too.
func (r *reservoir) slotOf(pipeline string, d *Decided, seen, size int64) (slot int64, taken bool) {
	if seen <= size {
		return seen, true
	}
	r.hashed = append(r.hashed[:0], pipeline...)
	r.hashed = append(r.hashed, 0)
	r.hashed = append(r.hashed, d.Key...)
	r.hashed = append(r.hashed, 0)
	r.hashed = strconv.AppendInt(r.hashed, d.Time.UnixMilli(), 10)
	r.hashed = append(r.hashed, 0)
	r.hashed = strconv.AppendInt(r.hashed, seen, 10)
	sum := sha256.Sum256(r.hashed)
	slot = int64(binary.BigEndian.Uint64(sum[:8])%uint64(seen)) + 1
	return slot, slot <= size
}

// slotKey has ten digits whatever the size is: the keys of the slots go in the
// order of their numbers after a change of the size too.
func slotKey(pipeline string, slot int64) []byte {
	return store.Key(store.PrefixSamples, pipeline, samplesReservoir, fmt.Sprintf("%010d", slot))
}

// reservoirValue is a row of the reservoir in the storage.
type reservoirValue struct {
	V    int     `json:"v"`
	Time *int64  `json:"time"`
	Key  *string `json:"key"`
	// EventType is empty for a decision that no event has led to.
	EventType string    `json:"event_type,omitempty"`
	Vector    []float64 `json:"vector"`
	Score     *float64  `json:"score,omitempty"`
}
