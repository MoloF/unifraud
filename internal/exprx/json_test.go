package exprx

import (
	"reflect"
	"testing"
)

func TestDecodeJSON(t *testing.T) {
	cases := []struct {
		name string
		data string
		want any
	}{
		{"whole number", `1042`, int64(1042)},
		{"negative whole number", `-7`, int64(-7)},
		{"whole number above 2^53", `9007199254740993`, int64(9007199254740993)},
		{"largest int64", `9223372036854775807`, int64(9223372036854775807)},
		{"whole number outside int64", `9223372036854775808`, 9223372036854775808.0},
		{"fraction", `129.9`, 129.9},
		{"fraction of zero", `1042.0`, 1042.0},
		{"exponent", `1e3`, 1000.0},
		{"string", `"129.90"`, "129.90"},
		{"boolean", `true`, true},
		{"null", `null`, nil},
		{"object", `{"id": 7, "items": ["a", 2, 2.5, null], "inner": {"n": 1}}`, map[string]any{
			"id":    int64(7),
			"items": []any{"a", int64(2), 2.5, nil},
			"inner": map[string]any{"n": int64(1)},
		}},
		{"list", `[1, 1.5]`, []any{int64(1), 1.5}},
		{"spaces around", " \n{\"a\": 1}\n ", map[string]any{"a": int64(1)}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := DecodeJSON([]byte(tc.data))
			if err != nil {
				t.Fatalf("DecodeJSON(%s): %v", tc.data, err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("DecodeJSON(%s) = %#v, want %#v", tc.data, got, tc.want)
			}
		})
	}
}

func TestDecodeJSON_error(t *testing.T) {
	cases := []struct {
		name string
		data string
	}{
		{"empty", ``},
		{"spaces only", `  `},
		{"not json", `order created`},
		{"cut short", `{"a": 1`},
		{"two documents", `{"a": 1} {"b": 2}`},
		{"text after the document", `{"a": 1} x`},
		{"number out of range", `{"a": 1e999}`},
		{"number out of range in a list", `[1e999]`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := DecodeJSON([]byte(tc.data))
			if err == nil {
				t.Fatalf("DecodeJSON(%s) = %#v, want an error", tc.data, got)
			}
		})
	}
}
