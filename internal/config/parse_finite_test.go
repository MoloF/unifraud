package config

import (
	"errors"
	"fmt"
	"strings"
	"testing"
)

// YAML writes a number that is not finite in twelve ways: in three cases of
// letters, with and without a sign. Every key that takes a number and every
// field of a mapping turns each of them down on its own line.
func TestParse_notFiniteNumber(t *testing.T) {
	spellings := []string{
		".nan", ".NaN", ".NAN",
		".inf", ".Inf", ".INF",
		"+.inf", "+.Inf", "+.INF",
		"-.inf", "-.Inf", "-.INF",
	}
	// in puts a key with the value %s under the lines of its parents; the
	// key stands on the last line.
	in := func(lines ...string) string {
		return strings.Join(lines, "\n") + ": %s\n"
	}
	pipeline := []string{"pipelines:", "  - name: user-orders"}
	route := []string{"routes:", "  - name: orders"}
	under := func(parents []string, lines ...string) string {
		return in(append(append([]string{}, parents...), lines...)...)
	}
	places := []struct {
		key  string
		text string
	}{
		{"pipelines[0].features[0].default", under(pipeline, "    features:", "      - name: orders_1h", "        default")},
		{"pipelines[0].rules[0].score", under(pipeline, "    rules:", "      - name: many-orders", "        score")},
		{"pipelines[0].model.train.holdout", under(pipeline, "    model:", "      train:", "        holdout")},
		{"pipelines[0].model.gbdt.learning_rate", under(pipeline, "    model:", "      gbdt:", "        learning_rate")},
		{"pipelines[0].model.gbdt.lambda", under(pipeline, "    model:", "      gbdt:", "        lambda")},
		{"pipelines[0].model.gbdt.subsample", under(pipeline, "    model:", "      gbdt:", "        subsample")},
		{"pipelines[0].model.gbdt.colsample", under(pipeline, "    model:", "      gbdt:", "        colsample")},
		{"pipelines[0].model.gbdt.max_pos_weight", under(pipeline, "    model:", "      gbdt:", "        max_pos_weight")},
		{"pipelines[0].policy.flag_at", under(pipeline, "    policy:", "      flag_at")},
		{"pipelines[0].policy.act_at", under(pipeline, "    policy:", "      act_at")},
		{"pipelines[0].suggestions.min_precision", under(pipeline, "    suggestions:", "      min_precision")},
		{"pipelines[0].suggestions.overload_ratio", under(pipeline, "    suggestions:", "      overload_ratio")},
		{"outputs[0].retry.jitter", in("outputs:", "  - name: results", "    retry:", "      jitter")},

		{"routes[0].event.id", under(route, "    event:", "      id")},
		{"routes[0].event.time", under(route, "    event:", "      time")},
		{"routes[0].event.type", under(route, "    event:", "      type")},
		{"routes[0].event.entity.type", under(route, "    event:", "      entity:", "        type")},
		{"routes[0].event.entity.id", under(route, "    event:", "      entity:", "        id")},
		{"routes[0].event.attrs.weight", under(route, "    event:", "      attrs:", "        weight")},
		{"routes[0].event.links.device", under(route, "    event:", "      links:", "        device")},
		{"routes[0].label.name", under(route, "    label:", "      name")},
		{"routes[0].label.entity.type", under(route, "    label:", "      entity:", "        type")},
		{"routes[0].label.entity.id", under(route, "    label:", "      entity:", "        id")},
		{"routes[0].label.value", under(route, "    label:", "      value")},
		{"routes[0].label.reason", under(route, "    label:", "      reason")},
		{"routes[0].label.time", under(route, "    label:", "      time")},
	}
	for _, place := range places {
		for _, spelling := range spellings {
			t.Run(place.key+" "+spelling, func(t *testing.T) {
				text := fmt.Sprintf(place.text, spelling)
				_, err := parse([]byte(text))
				var located *lineError
				if !errors.As(err, &located) {
					t.Fatalf("parse error = %v, want *lineError", err)
				}
				if want := strings.Count(text, "\n"); located.line != want {
					t.Errorf("parse error line = %d, want %d, the line of the key (%s)", located.line, want, located.reason)
				}
				if want := place.key + ": expected a finite number"; !strings.Contains(located.reason, want) {
					t.Errorf("parse error reason = %q, want it to contain %q", located.reason, want)
				}
			})
		}
	}
}
