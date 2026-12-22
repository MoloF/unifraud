package exprx

import "strings"

// Value is one field of the mapping of a route after compilation: a literal
// or an expression of ScopeRecord.
type Value struct {
	literal any
	program *Program
}

// CompileValue reads a field of a mapping the way a formula is read in a
// spreadsheet: a string that starts with "=" is an expression, everything
// after the sign, and any other value is a literal as YAML read it. A literal
// that itself starts with "=" is written as an expression that gives a
// string: ="=text".
func CompileValue(raw any) (*Value, error) {
	text, ok := raw.(string)
	if !ok || !strings.HasPrefix(text, "=") {
		return &Value{literal: raw}, nil
	}
	program, err := Compile(text, ScopeRecord, nil)
	if err != nil {
		return nil, err
	}
	return &Value{program: program}, nil
}

// Literal returns the literal of the field and true, or false when the field
// is an expression.
func (v *Value) Literal() (any, bool) {
	if v.program != nil {
		return nil, false
	}
	return v.literal, true
}

// Eval returns the literal, or the result of the expression on the variables
// of a record.
func (v *Value) Eval(vars any) (any, error) {
	if v.program == nil {
		return v.literal, nil
	}
	return v.program.Eval(vars)
}
