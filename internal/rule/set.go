package rule

import (
	"fmt"
	"slices"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/exprx"
)

// Set is the rules of a pipeline in force, compiled. It does not change and is
// safe for concurrent use.
type Set struct {
	// rules are the rules that are on, in the order of execution.
	rules []compiled
}

type compiled struct {
	rule Rule
	when *exprx.Program
}

// Compile checks and compiles the rules of a file together with an overlay:
// the rules of the file in its order, then the added ones. features are the
// names of the features of the pipeline.
//
// A rule that is off compiles like the others and does not work: turning it on
// cannot break the set. A name in Disabled that no rule of the file has does
// nothing here, see CheckDisabled.
func Compile(file []config.Rule, overlay Overlay, features []string) (*Set, error) {
	rules := make([]Rule, 0, len(file)+len(overlay.Added))
	for i := range file {
		rule := ofFile(&file[i])
		rule.Disabled = rule.Disabled || slices.Contains(overlay.Disabled, rule.Name)
		rules = append(rules, rule)
	}
	rules = append(rules, overlay.Added...)

	set := &Set{}
	names := make(map[string]bool, len(rules))
	for i := range rules {
		rule := rules[i]
		if rule.Level == "" {
			rule.Level = config.DefaultRuleLevel
		}
		if err := check(&rule); err != nil {
			return nil, err
		}
		if names[rule.Name] {
			return nil, fmt.Errorf("rule %s: the name is taken by another rule of the pipeline", rule.Name)
		}
		names[rule.Name] = true
		when, err := exprx.Compile(rule.When, exprx.ScopeRule, features)
		if err != nil {
			return nil, fmt.Errorf("rule %s: when: %w", rule.Name, err)
		}
		if !rule.Disabled {
			set.rules = append(set.rules, compiled{rule: rule, when: when})
		}
	}
	return set, nil
}

// ofFile takes a rule out of the config.
func ofFile(source *config.Rule) Rule {
	return Rule{
		Name:     source.Name,
		When:     source.When,
		Level:    source.Level,
		Score:    source.Score,
		Action:   source.Action,
		Reason:   source.Reason,
		Disabled: source.Disabled,
	}
}

// check checks the fields of a rule. The config has checked the rules of the
// file; an overlay comes here first.
func check(rule *Rule) error {
	if !config.ValidName(rule.Name) {
		return fmt.Errorf("rule %q: the name does not match %s", rule.Name, config.NamePattern)
	}
	if rule.Level != event.LevelFlag && rule.Level != event.LevelAct {
		return fmt.Errorf("rule %s: level: unknown value %q: expected %s or %s", rule.Name, rule.Level, event.LevelFlag, event.LevelAct)
	}
	// Written so that a score that is not a number does not pass.
	if rule.Score != nil && !(*rule.Score >= 0 && *rule.Score <= 1) {
		return fmt.Errorf("rule %s: score: out of range: expected from 0 to 1", rule.Name)
	}
	return nil
}

// Len is the number of the rules that work.
func (s *Set) Len() int {
	return len(s.rules)
}

// Fire executes every rule and adds to fired the ones that fired, in the order
// of execution, and to failed the ones whose condition did not evaluate: such a
// rule does not fire. The lists belong to the caller, the rules in them to the
// set.
func (s *Set) Fire(vars *exprx.RuleVars, fired, failed []*Rule) (firedNow, failedNow []*Rule) {
	for i := range s.rules {
		rule := &s.rules[i].rule
		ok, err := s.rules[i].when.EvalBool(vars)
		switch {
		case err != nil:
			// The text of the error may cite the event, and nobody but the
			// counter of the rule hears of it.
			failed = append(failed, rule)
		case ok:
			fired = append(fired, rule)
		}
	}
	return fired, failed
}
