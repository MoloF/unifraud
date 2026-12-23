package config

import (
	"strings"
	"testing"
)

// Every key of the config that holds an expression is compiled, and in its
// own scope. Each config below is valid but for one expression, which reads
// a name of another scope: the features in a route, the record in a pipeline
// and in a rule, the event in a derived feature. The check reports the key of
// that expression and nothing else.
func TestRead_expressionAtEveryPlace(t *testing.T) {
	// block puts the lines of a block under its head, one level deeper.
	block := func(head string, indent string, lines ...string) string {
		var text strings.Builder
		text.WriteString(head)
		for _, line := range lines {
			text.WriteString(indent + line + "\n")
		}
		return text.String()
	}
	route := func(lines ...string) string {
		return block("routes:\n  - name: orders\n    topics: [orders.created]\n", "    ", lines...)
	}
	event := func(lines ...string) string {
		return block(route("event:"), "      ", lines...)
	}
	label := func(lines ...string) string {
		return block(route("label:"), "      ", lines...)
	}
	pipeline := func(lines ...string) string {
		return block("pipelines:\n  - name: user-orders\n    entity_type: user\n", "    ", lines...)
	}
	const (
		eventType   = "type: orders.created"
		eventEntity = "entity: {type: user, id: =body.user_id}"
		labelName   = "name: marked"
		labelEntity = "entity: {type: user, id: =body.user_id}"
		labelValue  = "value: 1"
		validEvent  = "event: {" + eventType + ", " + eventEntity + "}"
	)

	cases := []struct {
		key    string
		text   string
		reason string
	}{
		// A route: the scope of a record has no features.
		{"routes[0].when", route("when: f.n > 1", validEvent), "unknown name f"},
		{"routes[0].foreach", route("foreach: f.n", validEvent), "unknown name f"},
		{"routes[0].event.id", event("id: =f.n", eventType, eventEntity), "unknown name f"},
		{"routes[0].event.time", event("time: =f.n", eventType, eventEntity), "unknown name f"},
		{"routes[0].event.type", event("type: =f.n", eventEntity), "unknown name f"},
		{"routes[0].event.entity.type", event(eventType, "entity: {type: =f.n, id: =body.user_id}"), "unknown name f"},
		{"routes[0].event.entity.id", event(eventType, "entity: {type: user, id: =f.n}"), "unknown name f"},
		{"routes[0].event.attrs.amount", event(eventType, eventEntity, "attrs: {amount: =f.n}"), "unknown name f"},
		{"routes[0].event.links.device", event(eventType, eventEntity, "links: {device: =f.n}"), "unknown name f"},
		{"routes[0].label.name", label("name: =f.n", labelEntity, labelValue), "unknown name f"},
		{"routes[0].label.entity.type", label(labelName, "entity: {type: =f.n, id: =body.user_id}", labelValue), "unknown name f"},
		{"routes[0].label.entity.id", label(labelName, "entity: {type: user, id: =f.n}", labelValue), "unknown name f"},
		{"routes[0].label.value", label(labelName, labelEntity, "value: =f.n"), "unknown name f"},
		{"routes[0].label.reason", label(labelName, labelEntity, labelValue, "reason: =f.n"), "unknown name f"},
		{"routes[0].label.time", label(labelName, labelEntity, labelValue, "time: =f.n"), "unknown name f"},

		// A pipeline and its features: the scope of an event has no record.
		{"pipelines[0].when", pipeline("when: body.n > 1"), "unknown name body"},
		{"pipelines[0].features[0].when", pipeline("features:", "  - {name: orders_1h, agg: count, window: 1h, when: body.n > 1}"), "unknown name body"},
		{"pipelines[0].features[0].value", pipeline("features:", "  - {name: amount_sum_1h, agg: sum, window: 1h, value: body.n}"), "unknown name body"},
		// A derived feature sees the features only.
		{"pipelines[0].features[0].expr", pipeline("features:", "  - {name: doubled, expr: e.n * 2}"), "unknown name e"},
		// A rule sees the event, the features and the score, not the record.
		{"pipelines[0].rules[0].when", pipeline("rules:", "  - {name: many-orders, when: body.n > 1}"), "unknown name body"},
	}
	for _, tc := range cases {
		t.Run(tc.key, func(t *testing.T) {
			_, _, problems := read([]byte(tc.text), lookup(nil))
			if len(problems) != 1 {
				t.Fatalf("read gave %d problems, want 1: %+v\n%s", len(problems), problems, tc.text)
			}
			problem := problems[0]
			if problem.Key != tc.key || problem.Line != 0 {
				t.Errorf("place = line %d, key %q; want key %q (%s)", problem.Line, problem.Key, tc.key, problem.Reason)
			}
			if !strings.Contains(problem.Reason, tc.reason) {
				t.Errorf("reason = %q, want it to contain %q", problem.Reason, tc.reason)
			}
		})
	}
}
