package store

import (
	"strings"
	"testing"
)

type sample struct {
	Version int                `json:"v"`
	Name    string             `json:"name"`
	Count   int64              `json:"count"`
	Items   []nested           `json:"items"`
	Limit   *float64           `json:"limit,omitempty"`
	Numbers map[string]float64 `json:"numbers,omitempty"`
	Hidden  string             `json:"-"`
}

type nested struct {
	When string `json:"when"`
}

func TestEncodeJSON(t *testing.T) {
	value, err := EncodeJSON(sample{Version: 1, Name: "a", Items: []nested{{When: "e.a < 1 && e.b > 2"}}})
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"v":1,"name":"a","count":0,"items":[{"when":"e.a < 1 && e.b > 2"}]}`; string(value) != want {
		t.Errorf("EncodeJSON = %s, want %s", value, want)
	}
	var back sample
	if err := DecodeVersionedJSON(value, 1, &back); err != nil {
		t.Fatalf("DecodeVersionedJSON: %v", err)
	}
	if back.Name != "a" || len(back.Items) != 1 || back.Items[0].When != "e.a < 1 && e.b > 2" {
		t.Errorf("the value came back as %+v", back)
	}
	if _, err := EncodeJSON(make(chan int)); err == nil {
		t.Error("EncodeJSON took a value without a form in JSON")
	}
}

// The names in a map are data, and so are the empty values.
func TestDecodeJSON_taken(t *testing.T) {
	for _, value := range []string{
		`{}`,
		`{"v":1,"name":"","items":[],"numbers":{}}`,
		`{"v":1,"items":[{},{"when":"null"}],"limit":0.5,"numbers":{"":1,"a":2,"A":3,"Name":4}}`,
		`{ "count" : 9223372036854775807 }`,
	} {
		var target sample
		if err := DecodeJSON([]byte(value), &target); err != nil {
			t.Errorf("DecodeJSON(%s): %v", value, err)
		}
	}
}

func TestDecodeVersionedJSON_damaged(t *testing.T) {
	cases := []struct {
		name  string
		value string
		want  string
	}{
		{"empty", ``, "not JSON"},
		{"not JSON", `secret`, "not JSON"},
		{"cut off", `{"v":1,"name":"secret`, "not JSON"},
		{"another object after it", `{"v":1}{"v":1}`, "not JSON"},
		{"null", `null`, "no version"},
		{"array", `[1]`, "wrong type"},
		{"no version", `{"name":"secret"}`, "no version"},
		{"another version", `{"v":2,"name":7}`, "version 2, not 1"},
		{"version of a wrong type", `{"v":"secret"}`, "field v has a value of a wrong type"},
		{"unknown field", `{"v":1,"secret":1}`, "unknown field"},
		{"unknown field inside", `{"v":1,"items":[{"when":"a","secret":1}]}`, "unknown field"},
		{"value of a wrong type", `{"v":1,"count":"secret"}`, "field count has a value of a wrong type"},
		{"name in another case", `{"v":1,"Name":"secret"}`, "unknown field"},
		{"name in two cases", `{"v":1,"name":"a","NAME":"secret"}`, "unknown field"},
		{"name in another case inside", `{"v":1,"items":[{"when":"a"},{"When":"secret"}]}`, "unknown field"},
		{"version in another case", `{"V":1}`, "unknown field"},
		{"name of a field without one in JSON", `{"v":1,"Hidden":"secret"}`, "unknown field"},
		{"dash for a name", `{"v":1,"-":"secret"}`, "unknown field"},
		{"null for a string", `{"v":1,"name":null}`, "null"},
		{"null for a pointer", `{"v":1,"limit":null}`, "null"},
		{"null for a list", `{"v":1,"items":null}`, "null"},
		{"null in a list", `{"v":1,"items":[{"when":"a"},null]}`, "null"},
		{"null inside", `{"v":1,"items":[{"when":null}]}`, "null"},
		{"null for a map", `{"v":1,"numbers":null}`, "null"},
		{"null in a map", `{"v":1,"numbers":{"a":1,"secret":null}}`, "null"},
		{"number out of its type", `{"v":1,"count":17.75}`, "field count has a value of a wrong type"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var target sample
			err := DecodeVersionedJSON([]byte(tc.value), 1, &target)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %v, want %q", err, tc.want)
			}
			for _, piece := range []string{"secret", "17.75"} {
				if strings.Contains(err.Error(), piece) {
					t.Errorf("the error %q cites the value", err)
				}
			}
		})
	}
}

func TestDecodeJSON_damaged(t *testing.T) {
	for value, want := range map[string]string{
		``:                     "not an object",
		`null`:                 "not an object",
		`[]`:                   "not an object",
		`{"name":"a"`:          "cut off",
		`{"name":"a"} x`:       "something after",
		`{"name":"a"}{}`:       "something after",
		`{"name":"a","b":"c"}`: "unknown field",
		`{"name":7}`:           "wrong type",
	} {
		var target sample
		if err := DecodeJSON([]byte(value), &target); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("DecodeJSON(%s): %v, want %q", value, err, want)
		}
	}
}
