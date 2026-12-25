package config

import (
	"fmt"
	"strings"
	"testing"
)

// modelProblems has one wrong number or name in the block model for every key
// that is checked: the block, the path of the key in it and what the problem says.
var modelProblems = []struct{ name, block, key, reason string }{
	{"unknown algo", "{algo: forest}", "algo", "expected one of auto, iforest, gbdt, remote, none"},
	{"negative max_challengers", "{max_challengers: -1}", "max_challengers", "expected 0 or more"},
	{"negative max_archived", "{max_archived: -1}", "max_archived", "expected 0 or more"},
	{"timeout of zero", "{remote: {timeout: 0}}", "remote.timeout", "expected more than 0"},
	{"negative min_samples", "{train: {min_samples: -1}}", "train.min_samples", "expected 0 or more"},
	{"negative min_positives", "{train: {min_positives: -1}}", "train.min_positives", "expected 0 or more"},
	{"holdout of zero", "{train: {holdout: 0}}", "train.holdout", "expected more than 0 and less than 1"},
	{"holdout of one", "{train: {holdout: 1}}", "train.holdout", "expected more than 0 and less than 1"},
	{"negative holdout", "{train: {holdout: -0.2}}", "train.holdout", "expected more than 0 and less than 1"},
	{"top_k of zero", "{train: {top_k: 0}}", "train.top_k", "expected 1 or more"},
	{"negative reservoir", "{train: {reservoir: -1}}", "train.reservoir", "expected 0 or more"},
	{"negative max_labeled", "{train: {max_labeled: -1}}", "train.max_labeled", "expected 0 or more"},
	{"one calibration point", "{train: {calibration_points: 1}}", "train.calibration_points", "expected 2 or more"},
	{"no selfcheck vectors", "{train: {selfcheck_vectors: 0}}", "train.selfcheck_vectors", "expected 1 or more"},
	{"iforest without trees", "{iforest: {trees: 0}}", "iforest.trees", "expected 1 or more"},
	{"sample of one row", "{iforest: {sample: 1}}", "iforest.sample", "expected 2 or more"},
	{"negative sample", "{iforest: {sample: -5}}", "iforest.sample", "expected 2 or more"},
	{"gbdt without trees", "{gbdt: {trees: 0}}", "gbdt.trees", "expected 1 or more"},
	{"depth of zero", "{gbdt: {depth: 0}}", "gbdt.depth", "expected 1 or more"},
	{"learning_rate of zero", "{gbdt: {learning_rate: 0}}", "gbdt.learning_rate", "expected more than 0"},
	{"negative learning_rate", "{gbdt: {learning_rate: -0.1}}", "gbdt.learning_rate", "expected more than 0"},
	{"min_leaf of zero", "{gbdt: {min_leaf: 0}}", "gbdt.min_leaf", "expected 1 or more"},
	{"negative lambda", "{gbdt: {lambda: -0.5}}", "gbdt.lambda", "expected 0 or more"},
	{"subsample of zero", "{gbdt: {subsample: 0}}", "gbdt.subsample", "expected more than 0 and no more than 1"},
	{"subsample above one", "{gbdt: {subsample: 1.1}}", "gbdt.subsample", "expected more than 0 and no more than 1"},
	{"colsample of zero", "{gbdt: {colsample: 0}}", "gbdt.colsample", "expected more than 0 and no more than 1"},
	{"negative colsample", "{gbdt: {colsample: -0.8}}", "gbdt.colsample", "expected more than 0 and no more than 1"},
	{"one bin", "{gbdt: {bins: 1}}", "gbdt.bins", "expected 2 or more"},
	{"negative bins", "{gbdt: {bins: -64}}", "gbdt.bins", "expected 2 or more"},
	{"max_pos_weight of zero", "{gbdt: {max_pos_weight: 0}}", "gbdt.max_pos_weight", "expected more than 0"},
	{"early_stop of zero", "{gbdt: {early_stop: 0}}", "gbdt.early_stop", "expected 1 or more"},
}

const twoPipelines = "pipelines:\n  - {name: first, entity_type: user}\n  - name: second\n    entity_type: user\n    model: %s\n"

func TestValidate_models(t *testing.T) {
	for _, tc := range modelProblems {
		t.Run(tc.name, func(t *testing.T) {
			_, _, problems := read(fmt.Appendf(nil, twoPipelines, tc.block), lookup(nil))
			if len(problems) != 1 {
				t.Fatalf("read gave %d problems, want 1: %+v", len(problems), problems)
			}
			if key := "pipelines[1].model." + tc.key; problems[0].Key != key || !strings.Contains(problems[0].Reason, tc.reason) {
				t.Errorf("problem %q: %q, want %q: %q", problems[0].Key, problems[0].Reason, key, tc.reason)
			}
		})
	}
}

// The numbers at the edge of what the check allows are allowed, and there is no
// edge above.
func TestValidate_modelsAtTheLimits(t *testing.T) {
	cases := []struct{ name, block string }{
		{"defaults", "{}"},
		{"zeros", "{max_challengers: 0, max_archived: 0, train: {every: 0, min_samples: 0, min_positives: 0, reservoir: 0, max_labeled: 0, seed: 0}, gbdt: {lambda: 0}}"},
		{"smallest", "{remote: {timeout: 1ns}, train: {holdout: 1e-300, top_k: 1, calibration_points: 2, selfcheck_vectors: 1}, iforest: {trees: 1, sample: 2}, " +
			"gbdt: {trees: 1, depth: 1, learning_rate: 1e-300, min_leaf: 1, subsample: 1e-300, colsample: 1e-300, bins: 2, max_pos_weight: 1e-300, early_stop: 1}}"},
		{"whole shares", "{train: {holdout: 0.999}, gbdt: {subsample: 1, colsample: 1}}"},
		{"no limit above", "{max_archived: 1000000000, train: {reservoir: 1000000000, calibration_points: 1000000000, selfcheck_vectors: 1000000000}, iforest: {trees: 1000000000, sample: 1000000000}, gbdt: {depth: 1000000000, bins: 1000000000}}"},
		{"negative seed", "{train: {seed: -7}}"},
	}
	for _, algo := range algorithms {
		cases = append(cases, struct{ name, block string }{"algo " + algo, "{algo: " + algo + "}"})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, problems := read(fmt.Appendf(nil, twoPipelines, tc.block), lookup(nil)); len(problems) > 0 {
				t.Errorf("read: %+v", problems)
			}
		})
	}
}

// A timeout that does not read is one problem and not two.
func TestValidate_modelsUnreadTimeout(t *testing.T) {
	_, _, problems := read(fmt.Appendf(nil, twoPipelines, "{remote: {timeout: 100}}"), lookup(nil))
	if len(problems) != 1 || !strings.Contains(problems[0].Reason, "without a unit") {
		t.Errorf("problems %+v, want one", problems)
	}
}

func TestPipelineKeyType(t *testing.T) {
	cases := []struct {
		name     string
		pipeline Pipeline
		want     string
	}{
		{"entity", Pipeline{EntityType: "user", Key: "entity"}, "user"},
		{"link", Pipeline{EntityType: "user", Key: "links.device"}, "device"},
		{"link without a type", Pipeline{Key: "links.ip/24"}, "ip/24"},
	}
	for _, tc := range cases {
		if got := tc.pipeline.KeyType(); got != tc.want {
			t.Errorf("%s: %q, want %q", tc.name, got, tc.want)
		}
	}
}
