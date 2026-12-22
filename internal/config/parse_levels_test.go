package config

import (
	"errors"
	"testing"
)

// An unknown field is an error at every level of the file, not only at the
// top: each mapping the parse reads gets a key that the list of keys of the
// spec does not hold. The attributes and the links of an event are left out:
// their names are chosen by the file.
func TestParse_unknownFieldAtEveryLevel(t *testing.T) {
	cases := []struct {
		// path is the path to the unknown key; the problem names it.
		path string
		text string
		line int
	}{
		{"nope", "nope: 1\n", 1},
		{"server.nope", "server:\n  nope: 1\n", 2},
		{"storage.nope", "storage:\n  nope: 1\n", 2},
		{"engine.nope", "engine:\n  nope: 1\n", 2},

		{"sources[0].nope", "sources:\n  - name: main\n    nope: 1\n", 3},
		{"sources[0].sasl.nope", "sources:\n  - name: main\n    sasl:\n      nope: 1\n", 4},
		{"sources[0].tls.nope", "sources:\n  - name: main\n    tls:\n      nope: 1\n", 4},

		{"routes[0].nope", "routes:\n  - name: orders\n    nope: 1\n", 3},
		{"routes[0].event.nope", "routes:\n  - name: orders\n    event:\n      nope: 1\n", 4},
		{"routes[0].event.entity.nope", "routes:\n  - name: orders\n    event:\n      entity:\n        nope: 1\n", 5},
		{"routes[0].label.nope", "routes:\n  - name: orders\n    label:\n      nope: 1\n", 4},
		{"routes[0].label.entity.nope", "routes:\n  - name: orders\n    label:\n      entity:\n        nope: 1\n", 5},

		{"pipelines[0].nope", "pipelines:\n  - name: user-orders\n    nope: 1\n", 3},
		{"pipelines[0].features[0].nope", "pipelines:\n  - name: user-orders\n    features:\n      - name: orders_1h\n        nope: 1\n", 5},
		{"pipelines[0].rules[0].nope", "pipelines:\n  - name: user-orders\n    rules:\n      - name: many-orders\n        nope: 1\n", 5},
		{"pipelines[0].model.nope", "pipelines:\n  - name: user-orders\n    model:\n      nope: 1\n", 4},
		{"pipelines[0].model.remote.nope", "pipelines:\n  - name: user-orders\n    model:\n      remote:\n        nope: 1\n", 5},
		{"pipelines[0].model.train.nope", "pipelines:\n  - name: user-orders\n    model:\n      train:\n        nope: 1\n", 5},
		{"pipelines[0].model.iforest.nope", "pipelines:\n  - name: user-orders\n    model:\n      iforest:\n        nope: 1\n", 5},
		{"pipelines[0].model.gbdt.nope", "pipelines:\n  - name: user-orders\n    model:\n      gbdt:\n        nope: 1\n", 5},
		{"pipelines[0].policy.nope", "pipelines:\n  - name: user-orders\n    policy:\n      nope: 1\n", 4},
		{"pipelines[0].sweep.nope", "pipelines:\n  - name: user-orders\n    sweep:\n      nope: 1\n", 4},
		{"pipelines[0].suggestions.nope", "pipelines:\n  - name: user-orders\n    suggestions:\n      nope: 1\n", 4},

		{"outputs[0].nope", "outputs:\n  - name: results\n    nope: 1\n", 3},
		{"outputs[0].sasl.nope", "outputs:\n  - name: results\n    sasl:\n      nope: 1\n", 4},
		{"outputs[0].tls.nope", "outputs:\n  - name: results\n    tls:\n      nope: 1\n", 4},
		{"outputs[0].retry.nope", "outputs:\n  - name: results\n    retry:\n      nope: 1\n", 4},
	}
	for _, tc := range cases {
		t.Run(tc.path, func(t *testing.T) {
			_, err := parse([]byte(tc.text))
			var located *lineError
			if !errors.As(err, &located) {
				t.Fatalf("parse error = %v, want *lineError", err)
			}
			if want := "unknown field " + tc.path; located.line != tc.line || located.reason != want {
				t.Errorf("parse error = line %d, %q; want line %d, %q", located.line, located.reason, tc.line, want)
			}
		})
	}
}
