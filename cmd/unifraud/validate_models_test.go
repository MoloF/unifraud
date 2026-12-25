package main

import (
	"fmt"
	"testing"
)

// TestRunValidate_models gives the command configs with one number or name in the
// block model that a training has no meaning with: the code is 2, and the message
// names the key with its pipeline.
func TestRunValidate_models(t *testing.T) {
	const text = "pipelines:\n  - {name: first, entity_type: user}\n  - name: second\n    entity_type: user\n    model: %s\n"
	tests := []struct{ name, block, key string }{
		{"unknown algo", "{algo: forest}", "algo"},
		{"holdout of zero", "{train: {holdout: 0}}", "train.holdout"},
		{"holdout of one", "{train: {holdout: 1}}", "train.holdout"},
		{"subsample of zero", "{gbdt: {subsample: 0}}", "gbdt.subsample"},
		{"subsample above one", "{gbdt: {subsample: 1.5}}", "gbdt.subsample"},
		{"colsample of zero", "{gbdt: {colsample: 0}}", "gbdt.colsample"},
		{"colsample above one", "{gbdt: {colsample: 1.5}}", "gbdt.colsample"},
		{"iforest without trees", "{iforest: {trees: 0}}", "iforest.trees"},
		{"gbdt without trees", "{gbdt: {trees: 0}}", "gbdt.trees"},
		{"depth of zero", "{gbdt: {depth: 0}}", "gbdt.depth"},
		{"no selfcheck vectors", "{train: {selfcheck_vectors: 0}}", "train.selfcheck_vectors"},
		{"sample of one row", "{iforest: {sample: 1}}", "iforest.sample"},
		{"one bin", "{gbdt: {bins: 1}}", "gbdt.bins"},
		{"one calibration point", "{train: {calibration_points: 1}}", "train.calibration_points"},
		{"timeout of zero", "{remote: {timeout: 0}}", "remote.timeout"},

		{"top_k of zero", "{train: {top_k: 0}}", "train.top_k"},
		{"min_leaf of zero", "{gbdt: {min_leaf: 0}}", "gbdt.min_leaf"},
		{"early_stop of zero", "{gbdt: {early_stop: 0}}", "gbdt.early_stop"},
		{"learning_rate of zero", "{gbdt: {learning_rate: 0}}", "gbdt.learning_rate"},
		{"max_pos_weight of zero", "{gbdt: {max_pos_weight: 0}}", "gbdt.max_pos_weight"},
		{"negative lambda", "{gbdt: {lambda: -1}}", "gbdt.lambda"},
		{"negative max_challengers", "{max_challengers: -1}", "max_challengers"},
		{"negative max_archived", "{max_archived: -1}", "max_archived"},
		{"negative reservoir", "{train: {reservoir: -1}}", "train.reservoir"},
		{"negative max_labeled", "{train: {max_labeled: -1}}", "train.max_labeled"},
		{"negative min_samples", "{train: {min_samples: -1}}", "train.min_samples"},
		{"negative min_positives", "{train: {min_positives: -1}}", "train.min_positives"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			checkRejected(t, fmt.Sprintf(text, tt.block), "pipelines[1].model."+tt.key)
		})
	}

	for _, sound := range []struct{ name, block string }{
		{"defaults", "{}"},
		{"zeros that mean something", "{max_challengers: 0, max_archived: 0, train: {min_samples: 0, min_positives: 0, reservoir: 0, max_labeled: 0}, gbdt: {lambda: 0}}"},
	} {
		t.Run(sound.name, func(t *testing.T) {
			path := writeConfig(t, fmt.Sprintf(text, sound.block))
			if code, _, stderr := execute([]string{"validate", "-c", path}, noEnv); code != 0 {
				t.Errorf("exit code = %d, want 0\nstderr: %s", code, stderr)
			}
		})
	}
}
