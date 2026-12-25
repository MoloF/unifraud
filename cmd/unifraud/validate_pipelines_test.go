package main

import "testing"

// TestRunValidate_pipelines gives the command configs with one thing wrong with
// the rules, the policy or the selection of the second pipeline, or with a
// number the loop needs: the code is 2, and the message names the key with its
// pipeline.
func TestRunValidate_pipelines(t *testing.T) {
	const second = "pipelines:\n  - {name: first, entity_type: user}\n  - name: second\n    entity_type: user\n"
	rule := func(text string) string {
		return second + "    rules:\n      - {name: many, when: score > 0.5}\n      - " + text + "\n"
	}
	tests := []struct {
		name, text, key string
	}{
		{"name of a rule off the pattern", rule("{name: Many, when: 'true'}"), "pipelines[1].rules[1].name"},
		{"repeated name of a rule", rule("{name: many, when: 'true'}"), "pipelines[1].rules[1].name"},
		{"score of a rule above 1", rule("{name: more, when: 'true', score: 1.5}"), "pipelines[1].rules[1].score"},
		{"score of a rule below 0", rule("{name: more, when: 'true', score: -1}"), "pipelines[1].rules[1].score"},
		{"flag_at of zero", second + "    policy: {flag_at: 0}\n", "pipelines[1].policy.flag_at"},
		{"flag_at above act_at", second + "    policy: {flag_at: 0.9, act_at: 0.5}\n", "pipelines[1].policy.flag_at"},
		{"act_at above 1", second + "    policy: {act_at: 1.5}\n", "pipelines[1].policy.act_at"},
		{"when of a pipeline reads a feature", second + "    features: [{name: orders_1h, agg: count, window: 1h}]\n    when: f.orders_1h > 1\n", "pipelines[1].when"},
		{"decision_ttl below a minute", "storage: {decision_ttl: 59s}\n", "storage.decision_ttl"},
		{"negative number of workers", "engine: {workers: -1}\n", "engine.workers"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { checkRejected(t, tt.text, tt.key) })
	}
}
