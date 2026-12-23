package state

import (
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/feature"
)

const (
	// maxAttrs is the most attributes of an event the history keeps.
	maxAttrs = 16
	// maxAttrText is the longest string attribute of the history, in bytes.
	maxAttrText = 64
)

// State is everything a pipeline remembers about a key.
type State struct {
	// Count is the number of the applied events. FirstSeen and LastSeen are
	// the earliest and the latest of their times; without events they are
	// zero.
	Count     uint64
	FirstSeen time.Time
	LastSeen  time.Time
	// Features are the states of the features, in the order of
	// feature.Set.States.
	Features []feature.State
	// History are the last events and Dedup the hashes of the last events,
	// both in the order they were applied, the new one last.
	History []Entry
	Dedup   []uint64
}

// Entry is an event in the history of a key: only what the review shows.
type Entry struct {
	Time  time.Time
	Type  string
	Attrs []Attr
}

// Attr is an attribute of an event of the history. The value is an int64, a
// float64, a string or a bool.
type Attr struct {
	Name  string
	Value any
}

// push appends an item and keeps the last limit items.
func push[T any](items []T, item T, limit int) []T {
	if limit == 0 {
		return items[:0]
	}
	if len(items) >= limit {
		items = slices.Delete(items, 0, len(items)-limit+1)
	}
	return append(items, item)
}

// newEntry makes the record of an event for the history: the first maxAttrs
// scalars by name, with long strings cut.
func newEntry(ev *event.Event, at time.Time) Entry {
	attrs := make([]Attr, 0, min(len(ev.Attrs), maxAttrs))
	for name, value := range ev.Attrs {
		scalar, ok := compact(value)
		if !ok {
			continue
		}
		place, _ := slices.BinarySearchFunc(attrs, name, func(attr Attr, name string) int {
			return strings.Compare(attr.Name, name)
		})
		if place == maxAttrs {
			continue
		}
		if len(attrs) == maxAttrs {
			attrs = attrs[:maxAttrs-1]
		}
		attrs = slices.Insert(attrs, place, Attr{Name: name, Value: scalar})
	}
	if len(attrs) == 0 {
		attrs = nil
	}
	return Entry{Time: at, Type: ev.Type, Attrs: attrs}
}

// compact brings a value of an attribute to one of the types of the history,
// and gives false for a value that is not a scalar.
func compact(value any) (any, bool) {
	switch v := value.(type) {
	case string:
		return cutText(v), true
	case bool, int64, float64:
		return v, true
	case int:
		return int64(v), true
	}
	return nil, false
}

// cutText shortens a string to maxAttrText bytes without breaking a
// character.
func cutText(text string) string {
	if len(text) <= maxAttrText {
		return text
	}
	end := maxAttrText
	// A character has at most utf8.UTFMax bytes; text that is not UTF-8 is
	// cut at the limit.
	for back := 0; back < utf8.UTFMax; back++ {
		if utf8.RuneStart(text[maxAttrText-back]) {
			end = maxAttrText - back
			break
		}
	}
	// The copy lets go of the long string.
	return strings.Clone(text[:end])
}
