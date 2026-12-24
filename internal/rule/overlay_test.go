package rule

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/store"
)

func newMemory(t *testing.T) *store.Memory {
	t.Helper()
	return store.NewMemory(store.Budget{}, time.Now)
}

func apply(t *testing.T, s store.Store, b *store.Batch) {
	t.Helper()
	if err := s.Apply(context.Background(), b); err != nil {
		t.Fatalf("apply: %v", err)
	}
}

func get(t *testing.T, s store.Store, key string) string {
	t.Helper()
	value, found, err := s.Get(context.Background(), []byte(key))
	if err != nil || !found {
		t.Fatalf("get %s: found = %t, err = %v", key, found, err)
	}
	return string(value)
}

func TestOverlay_roundTrip(t *testing.T) {
	at := time.Date(2026, 3, 14, 10, 2, 11, 0, time.UTC)
	cases := []struct {
		name    string
		version int64
		overlay Overlay
		value   string
		history string
	}{
		{
			name:    "only what is set",
			version: 7,
			overlay: Overlay{
				Added:    []Rule{{Name: "night-burst", When: "hour < 6 && f.orders_1h >= 10", Level: event.LevelFlag, Reason: "10 or more orders in an hour at night"}},
				Disabled: []string{"many-orders"},
				By:       "maria",
				Time:     at,
			},
			value:   `{"v":1,"rules_version":7,"added":[{"name":"night-burst","when":"hour < 6 && f.orders_1h >= 10","level":"flag","reason":"10 or more orders in an hour at night"}],"disabled":["many-orders"],"by":"maria","time":"2026-03-14T10:02:11.000Z"}`,
			history: "rh/user-orders/00000000000000000007",
		},
		{
			name:    "every field",
			version: 12,
			overlay: Overlay{
				Added:    []Rule{{Name: "a", When: "true", Level: event.LevelAct, Score: number(0), Action: "hold", Reason: "always", Disabled: true}},
				Disabled: []string{},
				Time:     at.Add(20 * time.Millisecond),
			},
			value:   `{"v":1,"rules_version":12,"added":[{"name":"a","when":"true","level":"act","score":0,"action":"hold","reason":"always","disabled":true}],"disabled":[],"by":"","time":"2026-03-14T10:02:11.020Z"}`,
			history: "rh/user-orders/00000000000000000012",
		},
		{
			name:    "empty",
			version: 1,
			overlay: Overlay{Added: []Rule{}, Disabled: []string{}, Time: at},
			value:   `{"v":1,"rules_version":1,"added":[],"disabled":[],"by":"","time":"2026-03-14T10:02:11.000Z"}`,
			history: "rh/user-orders/00000000000000000001",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newMemory(t)
			batch := store.NewBatch()
			if err := Put(batch, "user-orders", tc.version, tc.overlay); err != nil {
				t.Fatal(err)
			}
			if batch.Len() != 2 {
				t.Errorf("%d operations, want 2", batch.Len())
			}
			apply(t, s, batch)
			if got := get(t, s, "r/user-orders"); got != tc.value {
				t.Errorf("r/ holds\n%s\nwant\n%s", got, tc.value)
			}
			if got := get(t, s, tc.history); got != tc.value {
				t.Errorf("rh/ holds\n%s\nwant\n%s", got, tc.value)
			}
			overlay, version, err := Read(context.Background(), s, "user-orders")
			if err != nil {
				t.Fatal(err)
			}
			if version != tc.version || !reflect.DeepEqual(overlay, tc.overlay) {
				t.Errorf("read version %d, %+v; want %d, %+v", version, overlay, tc.version, tc.overlay)
			}
		})
	}
}

func TestRead_noOverlay(t *testing.T) {
	overlay, version, err := Read(context.Background(), newMemory(t), "user-orders")
	if err != nil || version != 0 || !reflect.DeepEqual(overlay, Overlay{}) {
		t.Errorf("read version %d, %+v, error %v; want nothing", version, overlay, err)
	}
}

// A value that does not read is an error with its key and without the value: as
// "there is no key" it would drop the rules of the administrator.
func TestRead_damaged(t *testing.T) {
	const right = `{"v":1,"rules_version":7,"added":[{"name":"secret","when":"true"}],"disabled":["secret"],"by":"secret","time":"2026-03-14T10:02:11.000Z"}`
	cases := []struct {
		name  string
		value string
	}{
		{"empty", ""},
		{"cut off", right[:len(right)-20]},
		{"something after the object", right + right},
		{"another version", strings.Replace(right, `"v":1`, `"v":2`, 1)},
		{"no version", strings.Replace(right, `"v":1,`, ``, 1)},
		{"unknown field", strings.Replace(right, `"by"`, `"author"`, 1)},
		{"unknown field of a rule", strings.Replace(right, `"when"`, `"where"`, 1)},
		{"name in another case", strings.Replace(right, `"disabled"`, `"Disabled"`, 1)},
		{"name of a rule in another case", strings.Replace(right, `"when"`, `"When"`, 1)},
		{"null", strings.Replace(right, `"by":"secret"`, `"by":null`, 1)},
		{"null for a rule", strings.Replace(right, `{"name":"secret","when":"true"}`, `null`, 1)},
		{"null beside a rule", strings.Replace(right, `"added":[`, `"added":[null,`, 1)},
		{"null in a rule", strings.Replace(right, `"when":"true"`, `"when":"true","score":null`, 1)},
		{"null for a name", strings.Replace(right, `["secret"]`, `[null]`, 1)},
		{"wrong type", strings.Replace(right, `"rules_version":7`, `"rules_version":"secret"`, 1)},
		{"version of rules below 1", strings.Replace(right, `"rules_version":7`, `"rules_version":0`, 1)},
		{"no rules_version", strings.Replace(right, `"rules_version":7,`, ``, 1)},
		{"no added", strings.Replace(right, `"added":[{"name":"secret","when":"true"}],`, ``, 1)},
		{"no disabled", strings.Replace(right, `"disabled":["secret"],`, ``, 1)},
		{"no by", strings.Replace(right, `"by":"secret",`, ``, 1)},
		{"no time", strings.Replace(right, `,"time":"2026-03-14T10:02:11.000Z"`, ``, 1)},
		{"time that is not a time", strings.Replace(right, `2026-03-14T10:02:11.000Z`, `secret`, 1)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newMemory(t)
			batch := store.NewBatch()
			batch.Put([]byte("r/user-orders"), []byte(tc.value))
			apply(t, s, batch)
			overlay, version, err := Read(context.Background(), s, "user-orders")
			if err == nil {
				t.Fatalf("read version %d, %+v; want an error", version, overlay)
			}
			if !strings.Contains(err.Error(), "r/user-orders") || strings.Contains(err.Error(), "secret") {
				t.Errorf("error %q, want one that names the key and does not cite the value", err)
			}
		})
	}
}
