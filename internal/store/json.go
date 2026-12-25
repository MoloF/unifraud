package store

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
)

// EncodeJSON writes a value of the storage as one line of JSON. The signs <, >
// and & stay as they are: the expressions of rules are full of them. The value
// has a form in JSON, or the caller has a mistake: that is the only error.
func EncodeJSON(value any) ([]byte, error) {
	var line bytes.Buffer
	encoder := json.NewEncoder(&line)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(line.Bytes(), []byte("\n")), nil
}

// DecodeJSON reads a value of the storage, one object of JSON, into target.
// The engine reads here what it wrote itself, so everything unexpected is an
// error: a field target does not have, a value of another type or null, anything
// after the object. The error does not cite the value.
//
// target is a struct whose fields all have their names in the tag json.
func DecodeJSON(value []byte, target any) error {
	// Without this check null would read as an object without fields.
	if !bytes.HasPrefix(value, []byte("{")) {
		return errors.New("the value is not an object of JSON")
	}
	decoder := json.NewDecoder(bytes.NewReader(value))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return withoutValue(err)
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return errors.New("the value has something after its object")
	}
	var read any
	if err := json.Unmarshal(value, &read); err != nil {
		return withoutValue(err)
	}
	return checkExact(read, reflect.TypeOf(target))
}

// checkExact finds what the strict decoder still passes over without a word: the
// name of a field in another case, and null, which leaves a field as if it was
// not in the value. read is a value of JSON that has been decoded into a value of
// the type into, so the shapes of the two are the same.
func checkExact(read any, into reflect.Type) error {
	for into.Kind() == reflect.Pointer {
		into = into.Elem()
	}
	switch read := read.(type) {
	case nil:
		return errors.New("the value has null in the place of a value")
	case []any:
		for _, item := range read {
			if err := checkExact(item, into.Elem()); err != nil {
				return err
			}
		}
	case map[string]any:
		for name, item := range read {
			inside, known := fieldOf(into, name)
			if !known {
				return errUnknownField
			}
			if err := checkExact(item, inside); err != nil {
				return err
			}
		}
	}
	return nil
}

// fieldOf returns the type of what lies under a name of an object of JSON: in a
// map, whose names are data, or in a struct, where a field has the name.
func fieldOf(of reflect.Type, name string) (reflect.Type, bool) {
	if of.Kind() == reflect.Map {
		return of.Elem(), true
	}
	for i := range of.NumField() {
		if tag, _, _ := strings.Cut(of.Field(i).Tag.Get("json"), ","); tag == name {
			return of.Field(i).Type, true
		}
	}
	return nil, false
}

var errUnknownField = errors.New("the value has an unknown field")

// DecodeVersionedJSON is DecodeJSON for a value with its version in the field
// "v". The version is read first: the fields of another one may be of other
// types.
func DecodeVersionedJSON(value []byte, version int, target any) error {
	var head struct {
		Version *int `json:"v"`
	}
	if err := json.Unmarshal(value, &head); err != nil {
		return withoutValue(err)
	}
	if head.Version == nil {
		return errors.New("the value has no version")
	}
	if *head.Version != version {
		return fmt.Errorf("the value has version %d, not %d", *head.Version, version)
	}
	return DecodeJSON(value, target)
}

// withoutValue tells what is wrong with a value of JSON. The errors of
// encoding/json cite pieces of the value.
func withoutValue(err error) error {
	var syntax *json.SyntaxError
	var kind *json.UnmarshalTypeError
	switch {
	case errors.As(err, &syntax):
		return fmt.Errorf("the value is not JSON from byte %d on", syntax.Offset)
	case errors.As(err, &kind):
		return fmt.Errorf("the field %s has a value of a wrong type", kind.Field)
	case errors.Is(err, io.ErrUnexpectedEOF):
		return errors.New("the value is cut off")
	}
	// What is left is a field that target does not have.
	return errUnknownField
}
