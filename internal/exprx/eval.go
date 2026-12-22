package exprx

import (
	"errors"
	"fmt"

	"github.com/expr-lang/expr"
	"github.com/expr-lang/expr/file"
)

// Eval evaluates the program on the variables of its scope, given by value or
// by pointer, and returns the result as it is.
//
// An error means the expression did not evaluate on this data: a field of
// nil, a string compared with a number. It concerns one record or event and
// never stops the processing; what follows from it depends on the place of
// the expression.
func (p *Program) Eval(vars any) (any, error) {
	if !p.scope.accepts(vars) {
		return nil, fmt.Errorf("evaluate: variables of type %T do not belong to the scope of the expression", vars)
	}
	result, err := expr.Run(p.program, vars)
	if err != nil {
		return nil, runtimeError(err)
	}
	return result, nil
}

// EvalBool evaluates a condition. nil counts as false: a field the data does
// not have is not an error. A result of any other type than a boolean is an
// error.
func (p *Program) EvalBool(vars any) (bool, error) {
	result, err := p.Eval(vars)
	if err != nil {
		return false, err
	}
	switch v := result.(type) {
	case nil:
		return false, nil
	case bool:
		return v, nil
	}
	return false, fmt.Errorf("evaluate: a condition gave a value of type %T, not a boolean", result)
}

// runtimeError keeps the reason and the place of an error of expr-lang and
// drops the copy of the expression its own text carries on two more lines.
func runtimeError(err error) error {
	var located *file.Error
	if errors.As(err, &located) {
		return fmt.Errorf("evaluate: %s (%d:%d)", located.Message, located.Line, located.Column+1)
	}
	return fmt.Errorf("evaluate: %w", err)
}
