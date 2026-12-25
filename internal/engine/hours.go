package engine

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/store"
)

const hourVersion = 1

// hourCounts are the counters of a pipeline for an hour of event time.
type hourCounts struct {
	// Events are the events the pipeline took and applied.
	Events int64
	// None, Flag and Act are the decisions by their level.
	None, Flag, Act int64
	// RawFlag and RawAct are the decisions by their level before the mode
	// capped it.
	RawFlag, RawAct int64
}

// hourValue is the value of the storage. Every field is written, and the
// pointers let the reader tell a field that is not there from a zero.
type hourValue struct {
	Version int    `json:"v"`
	Events  *int64 `json:"events"`
	None    *int64 `json:"none"`
	Flag    *int64 `json:"flag"`
	Act     *int64 `json:"act"`
	RawFlag *int64 `json:"raw_flag"`
	RawAct  *int64 `json:"raw_act"`
}

// hourKey is the key of the counters of the hour a moment is in, by UTC.
func hourKey(pipeline string, at time.Time) []byte {
	return store.Key(store.PrefixHours, pipeline, at.UTC().Format("2006010215"))
}

func encodeHour(c hourCounts) ([]byte, error) {
	return store.EncodeJSON(hourValue{
		Version: hourVersion, Events: &c.Events, None: &c.None, Flag: &c.Flag, Act: &c.Act, RawFlag: &c.RawFlag, RawAct: &c.RawAct,
	})
}

func decodeHour(encoded []byte) (hourCounts, error) {
	var value hourValue
	if err := store.DecodeVersionedJSON(encoded, hourVersion, &value); err != nil {
		return hourCounts{}, err
	}
	var c hourCounts
	for _, field := range []struct {
		from *int64
		to   *int64
	}{
		{value.Events, &c.Events},
		{value.None, &c.None}, {value.Flag, &c.Flag}, {value.Act, &c.Act},
		{value.RawFlag, &c.RawFlag}, {value.RawAct, &c.RawAct},
	} {
		if field.from == nil {
			return hourCounts{}, errors.New("the value has a field missing")
		}
		if *field.from < 0 {
			return hourCounts{}, errors.New("the value has a counter below zero")
		}
		*field.to = *field.from
	}
	return c, nil
}

// add counts an event that is applied.
func (c *hourCounts) add(j *job) {
	c.Events++
	if !j.decided {
		return
	}
	switch j.verdict.level {
	case event.LevelNone:
		c.None++
	case event.LevelFlag:
		c.Flag++
	case event.LevelAct:
		c.Act++
	}
	switch j.verdict.rawLevel {
	case event.LevelFlag:
		c.RawFlag++
	case event.LevelAct:
		c.RawAct++
	}
}

// hours are the counters that a batch has touched and that may not be in the
// storage yet. Only the loop counts here: with the counters at the workers a
// part of a batch would hold what the records after it gave.
type hours struct {
	store store.Store
	byKey map[hourID]*hour
	// changed are the hours whose counters changed since the last take.
	changed []*hour
}

type hourID struct {
	pipeline string
	// start is the beginning of the hour in UTC.
	start time.Time
}

type hour struct {
	key     []byte
	counts  hourCounts
	changed bool
}

func newHours(from store.Store) *hours {
	return &hours{store: from, byKey: make(map[hourID]*hour)}
}

// add counts an event of a pipeline. The first event of an hour takes the
// counters from the storage and a place for them in writes, so that the size of
// writes is right.
func (h *hours) add(ctx context.Context, writes *store.Batch, pipeline string, j *job) error {
	id := hourID{pipeline: pipeline, start: j.event.Time.UTC().Truncate(time.Hour)}
	counted, ok := h.byKey[id]
	if !ok {
		counted = &hour{key: hourKey(pipeline, id.start)}
		encoded, found, err := h.store.Get(ctx, counted.key)
		if err == nil && found {
			counted.counts, err = decodeHour(encoded)
		}
		if err != nil {
			return fmt.Errorf("read %s: %w", counted.key, err)
		}
		h.byKey[id] = counted
	}
	counted.counts.add(j)
	if counted.changed {
		return nil
	}
	counted.changed = true
	h.changed = append(h.changed, counted)
	return counted.put(writes)
}

func (h *hour) put(writes *store.Batch) error {
	encoded, err := encodeHour(h.counts)
	if err != nil {
		return fmt.Errorf("encode %s: %w", h.key, err)
	}
	writes.Put(h.key, encoded)
	return nil
}

// put writes the counters as they are now into writes, for every hour that
// changed since the last call.
func (h *hours) put(writes *store.Batch) error {
	for _, counted := range h.changed {
		if err := counted.put(writes); err != nil {
			return err
		}
		counted.changed = false
	}
	h.changed = h.changed[:0]
	return nil
}

// committed forgets the counters: the storage has them all.
func (h *hours) committed() {
	clear(h.byKey)
}
