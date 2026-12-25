package config

import (
	"log/slog"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/store"
)

// Every field that holds a string takes strings; the ones that hold an ID
// take numbers too; the ones an event or a label cannot do without take
// neither nil nor an empty string.
func TestTextField_Read(t *testing.T) {
	type field struct {
		name     string
		field    TextField
		required bool
		numbers  bool
	}
	fields := []field{
		{"id of an event", FieldEventID, false, true},
		{"type of an event", FieldEventType, true, false},
		{"type of an entity", FieldEntityType, true, false},
		{"id of an entity", FieldEntityID, true, true},
		{"link", FieldLink, false, true},
		{"name of a label", FieldLabelName, true, false},
		{"reason", FieldReason, false, false},
	}
	const (
		always = iota
		neverRequired
		numbersOnly
		never
	)
	cases := []struct {
		name  string
		value any
		// when tells which fields take the value.
		when int
		want string
	}{
		{"string", "user", always, "user"},
		{"nil", nil, neverRequired, ""},
		{"empty string", "", neverRequired, ""},
		{"whole number", int64(9007199254740993), numbersOnly, "9007199254740993"},
		{"int of the language", 1042, numbersOnly, "1042"},
		{"fraction", 129.9, numbersOnly, "129.9"},
		{"large float", 1e21, numbersOnly, "1000000000000000000000"},
		{"not a number", math.NaN(), never, ""},
		{"infinity", math.Inf(-1), never, ""},
		{"boolean", true, never, ""},
		{"list", []any{"a"}, never, ""},
		{"object", map[string]any{"a": 1}, never, ""},
		{"time", time.Unix(0, 0), never, ""},
		{"method that is not called", time.Unix(0, 0).Unix, never, ""},
	}
	for _, f := range fields {
		for _, tc := range cases {
			t.Run(f.name+"/"+tc.name, func(t *testing.T) {
				takes := tc.when == always || tc.when == neverRequired && !f.required || tc.when == numbersOnly && f.numbers
				got, err := f.field.Read(tc.value)
				if takes != (err == nil) {
					t.Fatalf("Read(%v) = %q, error %v; want an error: %v", tc.value, got, err, !takes)
				}
				if got != map[bool]string{true: tc.want}[takes] {
					t.Errorf("Read(%v) = %q, want %q", tc.value, got, tc.want)
				}
			})
		}
	}
}

// A value that goes into a key of the storage has a limit, counted as the
// value stands in the key. The error names the length and the limit, not the
// value.
func TestTextField_Read_limit(t *testing.T) {
	cases := []struct {
		name  string
		field TextField
		limit string
		size  int
	}{
		{"type of an entity", FieldEntityType, "255", 255},
		{"name of a label", FieldLabelName, "255", 255},
		{"id of an entity", FieldEntityID, "64000", 64_000},
		{"link", FieldLink, "64000", 64_000},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// Slashes take three bytes each in a key.
			slashes := strings.Repeat("/", tc.size/3) + strings.Repeat("x", tc.size%3)
			for _, value := range []string{strings.Repeat("x", tc.size), slashes} {
				if _, err := tc.field.Read(value); err != nil {
					t.Errorf("Read of %d bytes at the limit: %v", len(value), err)
				}
				_, err := tc.field.Read(value + "x")
				if err == nil {
					t.Errorf("Read of %d bytes over the limit gave no error", len(value)+1)
					continue
				}
				if !containsAll(err.Error(), "too long", tc.limit) || strings.Contains(err.Error(), "xx") || strings.Contains(err.Error(), "//") {
					t.Errorf("the error is %q, want it to name the limit %s and not the value", err, tc.limit)
				}
			}
		})
	}
	long := strings.Repeat("x", 100_000)
	for _, field := range []TextField{FieldEventID, FieldEventType, FieldReason} {
		if _, err := field.Read(long); err != nil {
			t.Errorf("a field that goes into no key turned down a long value: %v", err)
		}
	}
}

// A key of a record and a header may be any bytes, and an expression can cut a character
// in two. What goes into a key of the storage must be text: the messages and the samples
// have it in JSON, which would have other bytes there.
func TestTextField_Read_notText(t *testing.T) {
	for _, value := range []string{"\xff", "user-\xc3", "\xa1\x02\x00\x10"} {
		for name, field := range map[string]TextField{
			"type of an entity": FieldEntityType, "id of an entity": FieldEntityID, "link": FieldLink, "name of a label": FieldLabelName,
		} {
			if got, err := field.Read(value); err == nil || !strings.Contains(err.Error(), "not UTF-8") || strings.Contains(err.Error(), value) {
				t.Errorf("%s: Read(%q) = %q, error %v; want an error without the value", name, value, got, err)
			}
		}
		for name, field := range map[string]TextField{"id of an event": FieldEventID, "type of an event": FieldEventType, "reason": FieldReason} {
			if got, err := field.Read(value); err != nil || got != value {
				t.Errorf("%s: Read(%q) = %q, error %v; it goes into no key", name, value, got, err)
			}
		}
	}
	if got, err := FieldEntityID.Read("\uFFFD é"); err != nil || got != "\uFFFD é" {
		t.Errorf("a character that stands for wrong bytes is a character: %q, error %v", got, err)
	}
}

// Badger takes the longest key of a state the limits allow: the name of a
// pipeline of 63 characters, a key by a link with the longest name and the
// longest value.
func TestLimits_longestKeyOfState(t *testing.T) {
	name := "p" + strings.Repeat("x", 62)
	link := strings.Repeat("/", MaxNameSize/3)
	value := strings.Repeat("%", MaxIDSize/3) + "x"
	text := "pipelines:\n  - {name: " + name + ", key: 'links." + link + "'}\n"
	config, _, problems := read([]byte(text), lookup(nil))
	if len(problems) > 0 {
		t.Fatalf("read: %+v", problems)
	}
	if _, err := FieldLink.Read(value); err != nil {
		t.Fatalf("Read of a value at the limit: %v", err)
	}

	s, err := store.OpenBadger(store.BadgerOptions{Path: t.TempDir(), MemtableMB: 1, BlockCacheMB: 1, Log: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatalf("OpenBadger: %v", err)
	}
	defer func() { _ = s.Close() }()
	key := store.Key(store.PrefixState, config.Pipelines[0].Name, config.Pipelines[0].Key, value)
	if want := 2 + 63 + 1 + len(pipelineKeyLinks) + MaxNameSize + 1 + MaxIDSize; len(key) != want {
		t.Fatalf("the key has %d bytes, want %d", len(key), want)
	}
	batch := store.NewBatch()
	batch.Put(key, []byte("state"))
	if err := s.Apply(t.Context(), batch); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	got, found, err := s.Get(t.Context(), key)
	if err != nil || !found || string(got) != "state" {
		t.Errorf("Get = %q, found %v, error %v", got, found, err)
	}
}

func TestReadTime(t *testing.T) {
	moment := time.Date(2026, 3, 3, 9, 15, 0, 0, time.UTC)
	cases := []struct {
		name  string
		value any
		// want is the time; zero means there is no value.
		want time.Time
		// reason is a piece of the error; empty means there is none.
		reason string
	}{
		{"nil", nil, time.Time{}, ""},
		{"empty string", "", time.Time{}, ""},
		{"string", "2026-03-03T12:15:00+03:00", moment, ""},
		{"seconds", int64(1772529300), moment, ""},
		{"milliseconds", 1772529300000.0, moment, ""},
		{"text", "yesterday", time.Time{}, "not in a known time form"},
		{"boolean", true, time.Time{}, "is not a time"},
		{"list", []any{1}, time.Time{}, "is not a time"},
		{"time of the language", moment, time.Time{}, ".UnixMilli()"},
		{"length of time", time.Hour, time.Time{}, "is not a time"},
		{"method that is not called", moment.Unix, time.Time{}, "is not a time"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, set, err := ReadTime(tc.value)
			if tc.reason != "" {
				if err == nil || !strings.Contains(err.Error(), tc.reason) {
					t.Fatalf("ReadTime = %v, %v, %v; want an error with %q", got, set, err, tc.reason)
				}
				return
			}
			if err != nil || set == tc.want.IsZero() || !got.Equal(tc.want) {
				t.Errorf("ReadTime = %v, %v, %v; want %v", got, set, err, tc.want)
			}
		})
	}
}

func TestReadLabelValue(t *testing.T) {
	cases := []struct {
		name  string
		value any
		want  int
		fails bool
	}{
		{"one", int64(1), 1, false},
		{"zero", int64(0), 0, false},
		{"int of the language", 1, 1, false},
		{"float", 1.0, 1, false},
		{"another number", int64(2), 0, true},
		{"fraction", 0.5, 0, true},
		{"not a number", math.NaN(), 0, true},
		{"string", "1", 0, true},
		{"boolean", true, 0, true},
		{"method that is not called", time.Unix(0, 0).Unix, 0, true},
		{"nil", nil, 0, true},
		{"empty string", "", 0, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ReadLabelValue(tc.value)
			if tc.fails != (err != nil) || got != tc.want {
				t.Errorf("ReadLabelValue = %d, %v; want %d, an error: %v", got, err, tc.want, tc.fails)
			}
		})
	}
}
