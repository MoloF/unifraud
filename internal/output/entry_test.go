package output

import (
	"strings"
	"testing"
	"time"
)

// TestEntry_layout has the bytes that lie in the storage: another version of the
// engine reads them.
func TestEntry_layout(t *testing.T) {
	at := time.Date(2026, 3, 14, 12, 26, 53, 204_900_000, time.FixedZone("", 3*3600))
	const id, body = "019cebab87c0-71542ad64863b1a070bac175e844134d", "{\"id\":\"019c\",\"text\":\"<&\u2028\"}"
	key, value := entryKey("results", 42), mustEncode(t, id, "a/<1>", at, body)
	if want := "x/results/00000000000000000042"; string(key) != want {
		t.Errorf("key %s, want %s", key, want)
	}
	if want := `{"v":1,"id":"` + id + `","entity":"a/<1>","at":"2026-03-14T09:26:53.204Z"}` + "\n" + body; string(value) != want {
		t.Errorf("value\n%s\nwant\n%s", value, want)
	}
	m, err := decodeEntry(key, value)
	if err != nil {
		t.Fatal(err)
	}
	if m.Number != 42 || m.ID != id || m.Entity != "a/<1>" || !m.At.Equal(at.Truncate(time.Millisecond)) || string(m.Body) != body {
		t.Errorf("the value reads as %+v", m)
	}
	// The key and the value of a walk are valid during the visit only.
	clear(value)
	if string(m.Body) != body || m.ID != id {
		t.Error("the message shares its bytes with the storage")
	}
}

func mustEncode(t *testing.T, id, entity string, at time.Time, body string) []byte {
	t.Helper()
	value, err := encodeEntry(id, entity, at, []byte(body))
	if err != nil {
		t.Fatal(err)
	}
	return value
}

// TestEntry_broken reads values the engine has never written. The error names the
// key and cites nothing of the value.
func TestEntry_broken(t *testing.T) {
	const right = `{"v":1,"id":"secret-id","entity":"secret-entity","at":"2026-03-14T09:26:53.204Z"}`
	const body = "\n{\"secret\":1}"
	key := entryKey("results", 7)
	if _, err := decodeEntry(key, []byte(right+body)); err != nil {
		t.Fatalf("the value that is right: %v", err)
	}
	for name, value := range map[string]string{
		"empty":                 "",
		"no end of a header":    right,
		"no body":               right + "\n",
		"no version":            strings.Replace(right, `"v":1,`, "", 1) + body,
		"another version":       strings.Replace(right, `"v":1`, `"v":2`, 1) + body,
		"version is null":       strings.Replace(right, `"v":1`, `"v":null`, 1) + body,
		"version is a string":   strings.Replace(right, `"v":1`, `"v":"1"`, 1) + body,
		"no id":                 strings.Replace(right, `"id":"secret-id",`, "", 1) + body,
		"no entity":             strings.Replace(right, `"entity":"secret-entity",`, "", 1) + body,
		"no time":               strings.Replace(right, `,"at":"2026-03-14T09:26:53.204Z"`, "", 1) + body,
		"id is null":            strings.Replace(right, `"secret-id"`, "null", 1) + body,
		"entity is null":        strings.Replace(right, `"secret-entity"`, "null", 1) + body,
		"time is null":          strings.Replace(right, `"2026-03-14T09:26:53.204Z"`, "null", 1) + body,
		"id is a number":        strings.Replace(right, `"secret-id"`, "17", 1) + body,
		"time is a number":      strings.Replace(right, `"2026-03-14T09:26:53.204Z"`, "17", 1) + body,
		"time of another form":  strings.Replace(right, "53.204Z", "53Z", 1) + body,
		"unknown field":         strings.Replace(right, `"v":1`, `"v":1,"secret":1`, 1) + body,
		"field of another case": strings.Replace(right, `"id"`, `"ID"`, 1) + body,
		"something after it":    right + "{}" + body,
		"not an object":         "[1]" + body,
		"not JSON":              "secret" + body,
		"binary":                "\x01\x02secret\n" + body,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := decodeEntry(key, []byte(value))
			if err == nil {
				t.Fatal("no error")
			}
			if !strings.Contains(err.Error(), string(key)) {
				t.Errorf("the error does not name the key: %v", err)
			}
			if strings.Contains(err.Error(), "secret") || strings.Contains(err.Error(), "2026") {
				t.Errorf("the error cites the value: %v", err)
			}
		})
	}
}

func TestEntry_brokenKey(t *testing.T) {
	for _, key := range []string{
		"x/", "x/results", "x/results/", "x/results/42", "x/results/0000000000000000042", "x/results/000000000000000000042",
		"x/results/0000000000000000004a", "x/results/-0000000000000000042", "x/results/+0000000000000000042",
		"x/results/99999999999999999999", "x/results/00000000000000000042/1", "q/results/00000000000000000042",
		// Before this one there is no number to begin from.
		"x/results/00000000000000000000",
	} {
		if _, _, err := decodeKey([]byte(key)); err == nil || !strings.Contains(err.Error(), key) {
			t.Errorf("the key %s gives the error %v", key, err)
		}
	}
	// The largest number there is.
	if name, number, err := decodeKey([]byte("x/a-b_1/18446744073709551615")); err != nil || name != "a-b_1" || number != 1<<64-1 {
		t.Errorf("the largest number reads as %s %d, error %v", name, number, err)
	}
}
