package rule

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/store"
)

// Rule is a rule of a pipeline, of the file or of an overlay. A field left out
// of an overlay has the default of the config.
type Rule struct {
	Name string `json:"name"`
	// When is an expression over an event, the features and the score.
	When  string      `json:"when"`
	Level event.Level `json:"level,omitempty"`
	// Score is nil when the level of the rule gives its score.
	Score    *float64 `json:"score,omitempty"`
	Action   string   `json:"action,omitempty"`
	Reason   string   `json:"reason,omitempty"`
	Disabled bool     `json:"disabled,omitempty"`
}

// Overlay is what an administrator changes in the rules of a pipeline without
// the file. The zero Overlay changes nothing.
type Overlay struct {
	// Added are rules beside the ones of the file.
	Added []Rule
	// Disabled are the names of the rules of the file that are off.
	Disabled []string
	// By is who wrote the overlay; it may be empty.
	By string
	// Time is when it was written, by the clock of the server.
	Time time.Time
}

// CheckDisabled checks that every name in Disabled is of a rule of the file. It
// is for a new overlay only: an overlay that is in force stays right when the
// rule goes from the file.
func (o Overlay) CheckDisabled(file []config.Rule) error {
	names := make(map[string]bool, len(file))
	for i := range file {
		names[file[i].Name] = true
	}
	for _, name := range o.Disabled {
		if !names[name] {
			return fmt.Errorf("disabled: the file has no rule %q", name)
		}
	}
	return nil
}

const overlayVersion = 1

// overlayValue is the value of the storage. Every field is written, and the
// pointers let the reader tell a field that is not there from an empty one.
type overlayValue struct {
	Version      int      `json:"v"`
	RulesVersion *int64   `json:"rules_version"`
	Added        []Rule   `json:"added"`
	Disabled     []string `json:"disabled"`
	By           *string  `json:"by"`
	Time         *string  `json:"time"`
}

// Put adds to a batch of the storage a version of the overlay of a pipeline:
// it is the one in force now, and the history keeps it. version counts from 1.
func Put(b *store.Batch, pipeline string, version int64, o Overlay) error {
	at := o.Time.UTC().Format(event.TimeLayout)
	value := overlayValue{Version: overlayVersion, RulesVersion: &version, Added: o.Added, Disabled: o.Disabled, By: &o.By, Time: &at}
	// An empty list is written as [], and a nil slice would give null.
	if value.Added == nil {
		value.Added = []Rule{}
	}
	if value.Disabled == nil {
		value.Disabled = []string{}
	}
	encoded, err := store.EncodeJSON(value)
	if err != nil {
		return fmt.Errorf("encode the overlay of rules of pipeline %s: %w", pipeline, err)
	}
	b.Put(overlayKey(pipeline), encoded)
	b.Put(historyKey(pipeline, version), encoded)
	return nil
}

func overlayKey(pipeline string) []byte {
	return store.Key(store.PrefixOverlay, pipeline)
}

// historyKey is the key a version of the overlay of a pipeline stays under. The
// zeros in front of the number make a walk go in the order of versions.
func historyKey(pipeline string, version int64) []byte {
	return store.Key(store.PrefixOverlayHistory, pipeline, fmt.Sprintf("%020d", version))
}

// Read returns the overlay of a pipeline that is in force and its version. A
// pipeline that never had an overlay has the zero one and the version 0. A
// value that does not read is an error: taken for no overlay, it would drop the
// rules of the administrator without a word. An error of the storage itself is
// store.ErrGet.
func Read(ctx context.Context, s store.Store, pipeline string) (Overlay, int64, error) {
	key := overlayKey(pipeline)
	value, found, err := s.Get(ctx, key)
	if err != nil {
		return Overlay{}, 0, fmt.Errorf("read %s: %w: %w", key, store.ErrGet, err)
	}
	if !found {
		return Overlay{}, 0, nil
	}
	overlay, version, err := decode(value)
	if err != nil {
		return Overlay{}, 0, fmt.Errorf("read %s: %w", key, err)
	}
	return overlay, version, nil
}

func decode(data []byte) (Overlay, int64, error) {
	var value overlayValue
	if err := store.DecodeVersionedJSON(data, overlayVersion, &value); err != nil {
		return Overlay{}, 0, err
	}
	if value.RulesVersion == nil || value.Added == nil || value.Disabled == nil || value.By == nil || value.Time == nil {
		return Overlay{}, 0, errors.New("the value has a field missing")
	}
	if *value.RulesVersion < 1 {
		return Overlay{}, 0, errors.New("the field rules_version is out of range")
	}
	at, err := time.Parse(event.TimeLayout, *value.Time)
	if err != nil {
		return Overlay{}, 0, errors.New("the field time is not a time")
	}
	return Overlay{Added: value.Added, Disabled: value.Disabled, By: *value.By, Time: at.UTC()}, *value.RulesVersion, nil
}
