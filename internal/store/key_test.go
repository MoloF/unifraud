package store

import (
	"strings"
	"testing"
)

// PartSize tells the length a part takes in a key without building the key.
func TestPartSize(t *testing.T) {
	cases := []struct {
		name string
		part string
		want int
	}{
		{"empty", "", 0},
		{"plain", "user-1042", 9},
		{"slashes", "a/b/c", 9},
		{"percent signs", "%%", 6},
		{"an escape in the data", "%2F", 5},
		{"other bytes stay", "\x00é \xff", 5},
		{"slashes only", strings.Repeat("/", 1000), 3000},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := PartSize(tc.part); got != tc.want {
				t.Errorf("PartSize = %d, want %d", got, tc.want)
			}
			if inKey := len(Key("", tc.part)) - len("/"); inKey != tc.want {
				t.Errorf("the part takes %d bytes in a key, want %d", inKey, tc.want)
			}
		})
	}
}

// The kinds of data do not share the beginning of a key, so a walk over one
// never meets another.
func TestKey_prefixesOfKinds(t *testing.T) {
	want := map[string]string{
		string(Key(PrefixState, "user-orders", "entity", "1042")):   "s/user-orders/entity/1042",
		string(Key(PrefixOffset, "main", "shop/orders", "3")):       "o/main/shop%2Forders/3",
		string(Key(PrefixDLQ, "17", "main", "orders", "3", "120")):  "q/17/main/orders/3/120",
		string(Key(PrefixDecision, "user-orders", "id-1")):          "d/user-orders/id-1",
		string(Key(PrefixDecisionIndex, "user-orders", "a/b", "1")): "de/user-orders/a%2Fb/1",
		string(Key(PrefixHours, "user-orders", "2026031409")):       "n/user-orders/2026031409",
		string(Key(PrefixOverlay, "user-orders")):                   "r/user-orders",
		string(Key(PrefixOverlayHistory, "user-orders", "7")):       "rh/user-orders/7",
		string(Key(PrefixPolicy, "user-orders")):                    "p/user-orders",
		string(Key(PrefixOutbox, "results", "42")):                  "x/results/42",
		string(Key(PrefixSamples, "user-orders", "r", "1")):         "v/user-orders/r/1",
		string(Key(PrefixSampleCounts, "user-orders")):              "vn/user-orders",
		string(Key(PrefixBundle, "user-orders", "1.0")):             "mb/user-orders/1.0",
		string(Key(PrefixRegistry, "user-orders")):                  "mr/user-orders",
		string(Key(PrefixLabel, "marked", "user", "a/b")):           "lc/marked/user/a%2Fb",
	}
	for got, key := range want {
		if got != key {
			t.Errorf("Key = %q, want %q", got, key)
		}
	}
}
