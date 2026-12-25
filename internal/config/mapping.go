package config

import (
	"errors"
	"fmt"
	"math"
	"time"
	"unicode/utf8"

	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/exprx"
	"github.com/MoloF/unifraud/internal/store"
)

// The longest values that go into the keys of the storage, in bytes, counted
// as they stand in a key: escaped, see store.PartSize. The longest key made
// of such parts is within store.MaxKeyLen.
const (
	// MaxNameSize is the limit of a type of entity, of the name of a label
	// and of the name of a link that keys a pipeline.
	MaxNameSize = 255
	// MaxIDSize is the limit of the ID of an entity and of the value of a
	// link.
	MaxIDSize = 64_000
)

var errRequired = errors.New("is required")

var errNotText = errors.New("the bytes are not UTF-8; an expression such as hash(...) makes a text of them")

// The three readers below say which values a field of a mapping takes. The
// check of a config reads the literals with them, and a route reads the
// results of the expressions, so a literal the check lets through is never
// turned down on a record. A value is a scalar of YAML or what an expression
// gave. No error quotes it: it may come from the data.

// TextField is a field of a mapping that holds a string.
type TextField int

// The fields of the mapping of an event and of a label that hold a string.
// Both mappings have an entity.
const (
	FieldEventID TextField = iota + 1
	FieldEventType
	FieldEntityType
	FieldEntityID
	// FieldLink is the value of a link.
	FieldLink
	FieldLabelName
	FieldReason
)

// textRule is what a TextField takes.
type textRule struct {
	required bool
	// numbers tells that a number becomes its string.
	numbers bool
	// limit is the longest value in a key of the storage; 0 means the value
	// goes into no key.
	limit int
}

func (f TextField) rule() textRule {
	switch f {
	case FieldEventID:
		return textRule{numbers: true}
	case FieldEventType:
		return textRule{required: true}
	case FieldEntityType, FieldLabelName:
		return textRule{required: true, limit: MaxNameSize}
	case FieldEntityID:
		return textRule{required: true, numbers: true, limit: MaxIDSize}
	case FieldLink:
		return textRule{numbers: true, limit: MaxIDSize}
	}
	return textRule{}
}

// Read brings a value to the string of the field. nil and an empty string
// mean the field has no value: that is an error for a field every event or
// label must have, and an empty string for the others.
func (f TextField) Read(value any) (string, error) {
	rule := f.rule()
	text, err := rule.text(value)
	if err != nil {
		return "", err
	}
	if text == "" && rule.required {
		return "", errRequired
	}
	if rule.limit > 0 {
		// A text in a key of the storage goes into JSON too, and there other bytes turn
		// into one and the same character: the engine would look for another entity.
		if !utf8.ValidString(text) {
			return "", errNotText
		}
		if err := checkSize(text, rule.limit); err != nil {
			return "", err
		}
	}
	return text, nil
}

func (r textRule) text(value any) (string, error) {
	switch v := value.(type) {
	case nil:
		return "", nil
	case string:
		return v, nil
	}
	if !r.numbers {
		return "", fmt.Errorf("expected a string, here is a value of type %T", value)
	}
	number, ok := exprx.ToFloat(value)
	if !ok {
		return "", fmt.Errorf("expected a string or a number, here is a value of type %T", value)
	}
	if math.IsNaN(number) || math.IsInf(number, 0) {
		return "", errors.New("expected a finite number")
	}
	text, _ := exprx.ScalarText(value)
	return text, nil
}

// checkSize compares a value that goes into a key of the storage with its
// limit.
func checkSize(text string, limit int) error {
	if size := store.PartSize(text); size > limit {
		return fmt.Errorf(`too long: it takes %d bytes in a key of the storage, where "%%" and "/" take three, the limit is %d`, size, limit)
	}
	return nil
}

// ReadTime brings a value to the time of an event or a label, in UTC, and
// returns false when there is no value: nil or an empty string.
func ReadTime(value any) (t time.Time, set bool, err error) {
	switch value.(type) {
	case nil:
		return time.Time{}, false, nil
	case time.Time:
		// An expression has such a value after date(...). It is not a value
		// of JSON, and no other field takes it either.
		return time.Time{}, false, errors.New("expected a string or a number, here is a time of the language of expressions: give it as a number, for example with .UnixMilli()")
	}
	if value == "" {
		return time.Time{}, false, nil
	}
	t, err = event.ParseTime(value)
	if err != nil {
		return time.Time{}, false, err
	}
	return t, true, nil
}

// ReadLabelValue brings a value to the value of a label: 1 or 0.
func ReadLabelValue(value any) (int, error) {
	if value == nil || value == "" {
		return 0, errRequired
	}
	switch number, ok := exprx.ToFloat(value); {
	case ok && number == 1:
		return 1, nil
	case ok && number == 0:
		return 0, nil
	}
	return 0, errors.New("the value of a label is the number 1 or 0")
}
