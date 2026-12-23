package config

import (
	"slices"
	"testing"
)

func TestMatchGlob(t *testing.T) {
	cases := []struct {
		pattern, text string
		want          bool
	}{
		{"orders.created", "orders.created", true},
		{"orders.created", "orders.create", false},
		{"orders", "orders.created", false},
		{"orders.*", "orders.created", true},
		{"orders.*", "orders.eu.paid", true},
		{"orders.*", "orders.", true},
		{"orders.*", "orders", false},
		{"orders.*", "Orders.created", false},
		{"*", "", true},
		{"", "", true},
		{"", "a", false},
		{"*.created", "orders.created", true},
		{"*.created", "orders.created.late", false},
		{"o*s.*d", "orders.created", true},
		{"a*b*c", "a1b2b3c", true},
		{"a*b*c", "a1c2b", false},
		{"**", "a", true},
		{"a*ab", "aab", true},
		{"orders.c?eated", "orders.created", false},
		{"orders.[a-z]*", "orders.created", false},
	}
	for _, tc := range cases {
		if got := MatchGlob(tc.pattern, tc.text); got != tc.want {
			t.Errorf("MatchGlob(%q, %q) = %t, want %t", tc.pattern, tc.text, got, tc.want)
		}
	}
}

// A source reads its own topics, or the topics of the routes that take its
// records: of the routes without a source and of the ones that name it.
func TestSubscription(t *testing.T) {
	routes := []Route{
		{Name: "any", Topics: []string{"orders.created", "users.*"}},
		{Name: "main", Source: "main", Topics: []string{"orders.paid", "orders.created"}},
		{Name: "other", Source: "other", Topics: []string{"visits"}},
		{Name: "intake", Source: "http", Topics: []string{"manual"}},
	}
	cases := []struct {
		name   string
		source Source
		routes []Route
		want   []string
	}{
		{"topics of its own", Source{Name: "main", Topics: []string{"b", "a.*"}}, routes, []string{"b", "a.*"}},
		{"topics of the routes", Source{Name: "main"}, routes, []string{"orders.created", "users.*", "orders.paid"}},
		{"topics of the routes of another source", Source{Name: "other"}, routes, []string{"orders.created", "users.*", "visits"}},
		{"source no route names", Source{Name: "third"}, routes, []string{"orders.created", "users.*"}},
		{"no route takes its records", Source{Name: "third"}, routes[1:], nil},
		{"no routes", Source{Name: "main"}, nil, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := Subscription(&tc.source, tc.routes); !slices.Equal(got, tc.want) {
				t.Errorf("Subscription = %q, want %q", got, tc.want)
			}
		})
	}
}
