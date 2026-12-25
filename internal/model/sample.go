package model

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/MoloF/unifraud/internal/store"
)

// Row is a row of the sample of a pipeline.
type Row struct {
	// Time is the time of the decision or of the label.
	Time time.Time
	Key  string
	// Vector is in the order of the features of the pipeline.
	Vector []float64
	// Labeled tells a snapshot of an entity with a label from a row of the
	// reservoir, about which nothing is known.
	Labeled bool
	// Positive is, for a snapshot, what the label of the entity says now and not
	// what it said when the snapshot was made.
	Positive bool
}

// errRestarted ends a reading of a reservoir that the loop has started anew
// meanwhile: the rows would be a mixture of two.
var errRestarted = errors.New("the reservoir was started anew while it was read")

// ReadSamples gives visit the rows of a pipeline that have its schema now: the
// snapshots by the value they were made with and by their time, then the reservoir
// by its slots. skipped is the number of snapshots of other schemas. An error of
// visit ends the reading and is returned as it is; any other one names the key.
//
// The reading goes page by page beside the loop, so that neither a slow visit nor a
// big sample holds the storage or the memory.
func ReadSamples(ctx context.Context, s store.Store, p *Pipeline, visit func(*Row) error) (skipped int64, err error) {
	if skipped, err = readSnapshots(ctx, s, p, visit); err != nil {
		return 0, err
	}
	return skipped, readReservoir(ctx, s, p, visit)
}

// readReservoir reads the slots that were filled when the reading began. The loop
// writes meanwhile: a slot that has got another row is as good, but not one of
// another schema or size.
func readReservoir(ctx context.Context, s store.Store, p *Pipeline, visit func(*Row) error) error {
	before, err := readCounts(ctx, s, p.Name)
	if err != nil {
		return err
	}
	rows := before.rows(p)
	if rows == 0 {
		return nil
	}
	read := int64(0)
	var refused error
	reading := scanPages(ctx, s, store.KeyPrefix(store.PrefixSamples, p.Name, samplesReservoir), func(key, value []byte) (bool, error) {
		read++
		if want := slotKey(p.Name, read); !bytes.Equal(key, want) {
			return false, fmt.Errorf("read %s: the slot is missing", want)
		}
		row, err := decodeReservoirRow(value, len(p.Features))
		if err != nil {
			return false, fmt.Errorf("read %s: %w", key, err)
		}
		refused = visit(row)
		return read < rows, refused
	})
	if refused != nil {
		return refused
	}
	if reading == nil && read < rows {
		reading = fmt.Errorf("read %s: the slot is missing", slotKey(p.Name, read+1))
	}
	// A reservoir that was started anew explains whatever was found in its rows.
	after, err := readCounts(ctx, s, p.Name)
	if err != nil {
		return err
	}
	if after.schemaHash != before.schemaHash || after.size != before.size || after.seen < before.seen {
		return errRestarted
	}
	return reading
}

func decodeReservoirRow(encoded []byte, features int) (*Row, error) {
	var value reservoirValue
	if err := store.DecodeVersionedJSON(encoded, samplesVersion, &value); err != nil {
		return nil, err
	}
	switch {
	case value.Time == nil || value.Key == nil || value.Vector == nil:
		return nil, errFieldMissing
	case value.Score != nil && !(*value.Score >= 0 && *value.Score <= 1):
		return nil, errors.New("the score is not from 0 to 1")
	case len(value.Vector) != features:
		return nil, errVectorLength
	}
	return &Row{Time: time.UnixMilli(*value.Time).UTC(), Key: *value.Key, Vector: value.Vector}, nil
}

var errVectorLength = errors.New("the vector has not as many values as the pipeline has features")

// snapshotValue is a snapshot of an entity with a label in the storage.
type snapshotValue struct {
	V          int       `json:"v"`
	Time       *int64    `json:"time"`
	Key        *string   `json:"key"`
	Label      *string   `json:"label"`
	Value      *int      `json:"value"`
	Vector     []float64 `json:"vector"`
	SchemaHash *string   `json:"schema_hash"`
}

// readSnapshots reads the snapshots of the label of a pipeline.
func readSnapshots(ctx context.Context, s store.Store, p *Pipeline, visit func(*Row) error) (skipped int64, err error) {
	if p.Label == "" {
		return 0, nil
	}
	prefix := store.KeyPrefix(store.PrefixSamples, p.Name, samplesLabeled, p.Label)
	err = scanPages(ctx, s, prefix, func(key, encoded []byte) (bool, error) {
		var value snapshotValue
		err := store.DecodeVersionedJSON(encoded, samplesVersion, &value)
		if err == nil {
			err = value.check()
		}
		if err != nil {
			return false, fmt.Errorf("read %s: %w", key, err)
		}
		if *value.SchemaHash != p.SchemaHash {
			skipped++
			return true, nil
		}
		if len(value.Vector) != len(p.Features) {
			return false, fmt.Errorf("read %s: %w", key, errVectorLength)
		}
		positive, known, err := readTruth(ctx, s, p, *value.Key)
		if err != nil {
			return false, err
		}
		if !known {
			return false, fmt.Errorf("read %s: there is no label in force for the snapshot %s", truthKey(p, *value.Key), key)
		}
		return true, visit(&Row{
			Time: time.UnixMilli(*value.Time).UTC(), Key: *value.Key, Vector: value.Vector, Labeled: true, Positive: positive,
		})
	})
	return skipped, err
}

func (value *snapshotValue) check() error {
	switch {
	case value.Time == nil || value.Key == nil || value.Label == nil || value.Value == nil || value.Vector == nil || value.SchemaHash == nil:
		return errFieldMissing
	case *value.Value != 0 && *value.Value != 1:
		return errLabelValue
	}
	return nil
}

var errLabelValue = errors.New("the value of the label is neither 0 nor 1")

// truthValue is the label in force of an entity in the storage.
type truthValue struct {
	V     int    `json:"v"`
	Value *int   `json:"value"`
	Time  *int64 `json:"time"`
}

func truthKey(p *Pipeline, key string) []byte {
	return store.Key(store.PrefixLabel, p.Label, p.KeyType, key)
}

// readTruth returns what the label of the pipeline says now about the entity of a
// key; known is false when it says nothing.
func readTruth(ctx context.Context, s store.Store, p *Pipeline, key string) (positive, known bool, err error) {
	at := truthKey(p, key)
	encoded, found, err := s.Get(ctx, at)
	if err != nil {
		return false, false, fmt.Errorf("read %s: %w: %w", at, store.ErrGet, err)
	}
	if !found {
		return false, false, nil
	}
	var value truthValue
	err = store.DecodeVersionedJSON(encoded, samplesVersion, &value)
	switch {
	case err != nil:
	case value.Value == nil || value.Time == nil:
		err = errFieldMissing
	case *value.Value != 0 && *value.Value != 1:
		err = errLabelValue
	}
	if err != nil {
		return false, false, fmt.Errorf("read %s: %w", at, err)
	}
	return *value.Value == 1, true, nil
}

// pageBytes is how much of a sample is copied out of the storage at once.
const pageBytes = 1 << 20

// scanPages gives visit the values under a prefix, in the order of their keys, until
// it returns false or an error. The walk of the storage is over whenever visit
// works. The error of a walk names the prefix.
func scanPages(ctx context.Context, s store.Store, prefix []byte, visit func(key, value []byte) (bool, error)) error {
	type entry struct{ key, value []byte }
	var after []byte
	for {
		var page []entry
		size, more := 0, false
		err := s.Scan(ctx, prefix, after, func(key, value []byte) (bool, error) {
			if size >= pageBytes {
				more = true
				return false, nil
			}
			page = append(page, entry{bytes.Clone(key), bytes.Clone(value)})
			size += len(key) + len(value)
			return true, nil
		})
		if err != nil {
			return fmt.Errorf("read %s: %w: %w", prefix, store.ErrGet, err)
		}
		for _, e := range page {
			going, err := visit(e.key, e.value)
			if err != nil || !going {
				return err
			}
		}
		if !more {
			return nil
		}
		after = page[len(page)-1].key
	}
}
