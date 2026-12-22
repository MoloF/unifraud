package exprx

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// DecodeJSON reads the body of a record the way expressions see it: one JSON
// document, where a whole number that fits into int64 is an int64 and every
// other number is a float64. The standard decoding into float64 alone would
// change an ID like 9007199254740993.
func DecodeJSON(data []byte) (any, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var document any
	if err := decoder.Decode(&document); err != nil {
		return nil, fmt.Errorf("decode json: %w", err)
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("decode json: the body holds more than one document")
	}
	return withNumbers(document)
}

// withNumbers replaces every json.Number of a decoded document with an int64
// or a float64, in place.
func withNumbers(value any) (any, error) {
	switch v := value.(type) {
	case json.Number:
		return number(v.String())
	case map[string]any:
		for key, item := range v {
			converted, err := withNumbers(item)
			if err != nil {
				return nil, err
			}
			v[key] = converted
		}
	case []any:
		for i, item := range v {
			converted, err := withNumbers(item)
			if err != nil {
				return nil, err
			}
			v[i] = converted
		}
	}
	return value, nil
}

func number(text string) (any, error) {
	if !strings.ContainsAny(text, ".eE") {
		// A whole number outside int64 falls through to float64 and loses
		// precision there.
		if n, err := strconv.ParseInt(text, 10, 64); err == nil {
			return n, nil
		}
	}
	f, err := strconv.ParseFloat(text, 64)
	if err != nil {
		return nil, errors.New("decode json: a number is out of range")
	}
	return f, nil
}
