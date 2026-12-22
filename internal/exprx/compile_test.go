package exprx

import (
	"errors"
	"strings"
	"testing"
)

func TestCompile(t *testing.T) {
	features := []string{"orders_1h", "amount_sum_24h"}
	cases := []struct {
		name   string
		scope  Scope
		source string
	}{
		{"record: every variable", ScopeRecord, `body.kind == "created" && headers["x-id"] != key && topic != "" && ts > 0 && item == nil`},
		{"event: every variable", ScopeEvent, `type == "orders.created" && entity != "" && entity_type == "user" && e.amount > 0 && links.device != nil && route != "" && t > 0 && hour < 24 && weekday < 7`},
		{"derived: features only", ScopeDerived, `div(f.amount_sum_24h, f.orders_1h)`},
		{"rule: event, features and score", ScopeRule, `type == "orders.created" && f.orders_1h >= 10 && score > 0.9 && hour < 6`},
		{"rule: feature by a constant key", ScopeRule, `f["orders_1h"] > 1`},
		{"rule: feature that may be missing", ScopeRule, `(f?.orders_1h ?? 0) > 1`},
		{"rule: features in both branches", ScopeRule, `hour < 6 ? f.orders_1h > 1 : f.amount_sum_24h > 100`},
		{"every function", ScopeRecord, `coalesce(num(body.a), str(body.b), unix(body.c), hash(body.d), div(1, 2), log1p(3), sqrt(4)) != nil`},
		{"builtins of the language", ScopeEvent, `len(filter(e.items, # > 1)) > 0 && lower(type) startsWith "orders" && max(1, 2) == 2`},
		{"leading equals sign", ScopeEvent, `=e.amount > 100`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Compile(tc.source, tc.scope, features); err != nil {
				t.Fatalf("Compile(%q): %v", tc.source, err)
			}
		})
	}
}

func TestCompile_error(t *testing.T) {
	features := []string{"orders_1h"}
	cases := []struct {
		name   string
		scope  Scope
		source string
		reason string
		line   int
		column int
	}{
		{"f in a route", ScopeRecord, `f.orders_1h > 1`, "unknown name f", 1, 1},
		{"body in a feature", ScopeEvent, `body.amount > 1`, "unknown name body", 1, 1},
		{"score in a feature", ScopeEvent, `e.amount > 1 && score > 0.5`, "unknown name score", 1, 17},
		{"e in a derived feature", ScopeDerived, `f.orders_1h + e.amount`, "unknown name e", 1, 15},
		{"score in a derived feature", ScopeDerived, `f.orders_1h * score`, "unknown name score", 1, 15},
		{"unknown function", ScopeEvent, `e.amount > nosuch(1)`, "unknown name nosuch", 1, 12},
		{"now in a route", ScopeRecord, `now()`, "unknown name now", 1, 1},
		{"now in a pipeline", ScopeEvent, `t < now().Unix()`, "unknown name now", 1, 5},
		{"now in a derived feature", ScopeDerived, `f.orders_1h + now().Unix()`, "unknown name now", 1, 15},
		{"now in a rule", ScopeRule, `score > 0.5 && now() != nil`, "unknown name now", 1, 16},
		{"types known in advance", ScopeRecord, `topic + 1`, "mismatched types string and int", 1, 7},
		{"empty", ScopeEvent, ``, "empty expression", 1, 1},
		{"spaces only", ScopeEvent, `   `, "empty expression", 1, 1},
		{"equals sign only", ScopeRecord, `=`, "empty expression", 1, 1},
		{"type() in an event", ScopeEvent, `type(e.amount) == "float"`, "string is not callable", 1, 1},
		{"type() in a rule", ScopeRule, `score > 0 && type(e.amount) == "float"`, "string is not callable", 1, 14},
		{"function that is not called", ScopeRule, "score > 0.5 &&\n  len != nil", "len is a function, not a variable", 2, 3},
		{"function under another name", ScopeRecord, `let n = num; n(body.amount) > 1`, "num is a function, not a variable", 1, 9},
		{"syntax", ScopeEvent, `e.amount >`, "unexpected token EOF", 1, 10},
		{"unknown feature in a rule", ScopeRule, `score > 0.5 && f.orders_7d > 20`, "unknown feature orders_7d", 1, 16},
		{"unknown feature in a derived feature", ScopeDerived, `f.orders_7d / 7`, "unknown feature orders_7d", 1, 1},
		{"unknown feature by a constant key", ScopeRule, `f["orders_7d"] > 20`, "unknown feature orders_7d", 1, 1},
		{"feature by a computed key", ScopeRule, `f[e.name] > 20`, "constant name", 1, 1},
		{"unknown feature in a branch that is never taken", ScopeRule, `false && f.orders_7d > 20`, "unknown feature orders_7d", 1, 10},
		{"unknown feature after a condition that always holds", ScopeRule, `true || f.orders_7d > 20`, "unknown feature orders_7d", 1, 9},
		{"feature through get", ScopeRule, `get(f, "nope") > 0`, "constant name", 1, 5},
		{"feature through a pipe", ScopeRule, `(f | get("nope")) > 0`, "constant name", 1, 2},
		{"features under another name", ScopeRule, `let g = f; g.nope > 0`, "constant name", 1, 9},
		{"features as a whole", ScopeDerived, `len(f)`, "constant name", 1, 5},
		{"features inside a list", ScopeRule, `[f][0].nope > 0`, "constant name", 1, 2},
		{"features through the variables as a whole", ScopeRule, `$env.f.nope > 1`, "unknown name $env", 1, 1},
		{"features through the variables by a key", ScopeRule, `$env["f"]["nope"] > 1`, "unknown name $env", 1, 1},
		{"variables as a whole in a route", ScopeRecord, `$env.body.amount > 1`, "unknown name $env", 1, 1},
		{"variables as a whole in a pipeline", ScopeEvent, `$env.e.amount > 1`, "unknown name $env", 1, 1},
		{"variables as a whole in a derived feature", ScopeDerived, `$env.f.orders_1h + 1`, "unknown name $env", 1, 1},
		{"variables as a whole as an argument", ScopeRecord, `get($env, "f") != nil`, "unknown name $env", 1, 5},
		{"name of the Go type of the variables of an event", ScopeRule, `EventVars.hour > 1`, "unknown name EventVars", 1, 1},
		{"name of a Go field of the variables", ScopeRule, `Score > 0.5`, "unknown name Score", 1, 1},
		{"second line", ScopeEvent, "e.amount > 1 &&\n  nope", "unknown name nope", 2, 3},
		{"place counts after the equals sign", ScopeEvent, `=nope`, "unknown name nope", 1, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Compile(tc.source, tc.scope, features)
			if err == nil {
				t.Fatalf("Compile(%q) compiled, want an error", tc.source)
			}
			var compileErr *CompileError
			if !errors.As(err, &compileErr) {
				t.Fatalf("Compile(%q) error is %T, want *CompileError: %v", tc.source, err, err)
			}
			if !strings.Contains(compileErr.Reason, tc.reason) {
				t.Errorf("Compile(%q) reason = %q, want it to contain %q", tc.source, compileErr.Reason, tc.reason)
			}
			if compileErr.Line != tc.line || compileErr.Column != tc.column {
				t.Errorf("Compile(%q) place = %d:%d, want %d:%d", tc.source, compileErr.Line, compileErr.Column, tc.line, tc.column)
			}
			if strings.Contains(err.Error(), "\n") {
				t.Errorf("Compile(%q) error takes more than one line: %q", tc.source, err.Error())
			}
		})
	}
}

func TestCompile_unknownScope(t *testing.T) {
	if _, err := Compile(`1 + 1`, Scope(0), nil); err == nil {
		t.Fatal("Compile in scope 0 compiled, want an error")
	}
}

func TestCompileValue(t *testing.T) {
	vars := RecordVars{Body: map[string]any{"kind": "created", "amount": int64(7)}}
	cases := []struct {
		name    string
		raw     any
		literal bool
		want    any
	}{
		{"string literal", "orders.created", true, "orders.created"},
		{"integer literal", int64(1), true, int64(1)},
		{"float literal", 0.5, true, 0.5},
		{"boolean literal", true, true, true},
		{"equals sign inside a literal", "a=b", true, "a=b"},
		{"empty literal", "", true, ""},
		{"expression", "=body.kind", false, "created"},
		{"expression of a number", "=body.amount + 1", false, 8},
		{"literal that starts with the equals sign", `="=promo"`, false, "=promo"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			value, err := CompileValue(tc.raw)
			if err != nil {
				t.Fatalf("CompileValue(%#v): %v", tc.raw, err)
			}
			literal, isLiteral := value.Literal()
			if isLiteral != tc.literal {
				t.Fatalf("CompileValue(%#v) literal = %v, want %v", tc.raw, isLiteral, tc.literal)
			}
			if isLiteral && literal != tc.want {
				t.Errorf("CompileValue(%#v).Literal() = %#v, want %#v", tc.raw, literal, tc.want)
			}
			got, err := value.Eval(vars)
			if err != nil {
				t.Fatalf("CompileValue(%#v).Eval: %v", tc.raw, err)
			}
			if !sameValue(got, tc.want) {
				t.Errorf("CompileValue(%#v).Eval = %#v, want %#v", tc.raw, got, tc.want)
			}
		})
	}
}

func TestCompileValue_error(t *testing.T) {
	cases := []struct {
		name string
		raw  string
	}{
		{"empty expression", "="},
		{"syntax", "=body."},
		{"name outside the scope", "=f.orders_1h"},
		{"variables as a whole", "=$env.body"},
		{"now", "=now()"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := CompileValue(tc.raw)
			var compileErr *CompileError
			if !errors.As(err, &compileErr) {
				t.Fatalf("CompileValue(%q) error = %v, want *CompileError", tc.raw, err)
			}
		})
	}
}

// In a field that is always an expression the leading equals sign is allowed
// and changes nothing.
func TestCompile_leadingEqualsSign(t *testing.T) {
	vars := EventVars{E: map[string]any{"amount": 129.9}}
	for _, source := range []string{`e.amount > 100`, `=e.amount > 100`} {
		program, err := Compile(source, ScopeEvent, nil)
		if err != nil {
			t.Fatalf("Compile(%q): %v", source, err)
		}
		got, err := program.EvalBool(vars)
		if err != nil {
			t.Fatalf("EvalBool(%q): %v", source, err)
		}
		if !got {
			t.Errorf("EvalBool(%q) = false, want true", source)
		}
	}
}
