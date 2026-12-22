package exprx

import (
	"errors"
	"fmt"
	"reflect"
	"strings"

	"github.com/expr-lang/expr/ast"
	"github.com/expr-lang/expr/compiler"
	"github.com/expr-lang/expr/conf"
	"github.com/expr-lang/expr/file"
	"github.com/expr-lang/expr/optimizer"
	"github.com/expr-lang/expr/parser"
	"github.com/expr-lang/expr/vm"
)

// Program is a compiled expression. It keeps no state between evaluations
// and is safe for concurrent use.
type Program struct {
	scope   Scope
	program *vm.Program
}

// CompileError is an expression that does not compile, with the place of the
// problem in it.
type CompileError struct {
	// Line and Column count from 1; Column counts characters.
	Line   int
	Column int
	// Reason says what is wrong.
	Reason string
}

// Error returns the reason followed by the place as (line:column).
func (e *CompileError) Error() string {
	return fmt.Sprintf("%s (%d:%d)", e.Reason, e.Line, e.Column)
}

// Compile compiles an expression in a scope. One leading "=" is dropped: it
// marks an expression in a mapping and changes nothing elsewhere. The places
// of errors count from the first character after it.
//
// features are the names an expression of ScopeDerived or ScopeRule may read
// as f.<name>; a read of any other name does not compile, and neither does
// any other use of f. The fields of a record and of an event are not checked:
// the data is arbitrary.
//
// A name that is not a variable of the scope does not compile, wherever it
// stands in the expression, and that holds for the name of a function too: a
// function is only called.
//
// The steps are the steps of expr.Compile, made here one by one, with the
// checks of this package between them. expr.Compile takes a check of its
// caller only as a visitor of the tree. For every visitor it checks the types
// once more and drops the error of that pass, and its last pass takes a call
// whose type is known by then for checked: it does not look under the call,
// so an error in the arguments of div or of a method would be lost.
func Compile(source string, scope Scope, features []string) (*Program, error) {
	text := strings.TrimPrefix(source, "=")
	if strings.TrimSpace(text) == "" {
		return nil, &CompileError{Line: 1, Column: 1, Reason: "empty expression"}
	}
	config, err := scope.config()
	if err != nil {
		return nil, err
	}
	tree, err := parser.ParseWithConfig(text, config)
	if err != nil {
		return nil, compileError(text, err)
	}
	// The type check compiles every constant pattern, so their price is
	// looked at before it.
	patterns := newPatternCheck(text)
	if err := patterns.check(tree); err != nil {
		return nil, err
	}
	if err := checkTypes(text, tree, config); err != nil {
		return nil, err
	}
	// The checks below read the tree as the parser made it, with the types
	// the type check gave its nodes: the optimizer drops a branch it can
	// decide in advance, such as the right side of "false && ...", and a
	// problem in that branch would go unseen.
	if err := checkCalledValues(text, tree, config); err != nil {
		return nil, err
	}
	if err := checkFunctionNames(text, tree); err != nil {
		return nil, err
	}
	if scope.hasFeatures() {
		if err := checkFeatures(text, tree, features); err != nil {
			return nil, err
		}
	}
	if err := checkBounds(text, tree, config); err != nil {
		return nil, err
	}
	if err := optimizer.Optimize(&tree.Node, config); err != nil {
		return nil, compileError(text, err)
	}
	// The optimizer joins constant strings, and a pattern written in pieces
	// becomes a constant only here.
	if err := patterns.check(tree); err != nil {
		return nil, err
	}
	program, err := compiler.Compile(tree, config)
	if err != nil {
		return nil, compileError(text, err)
	}
	return &Program{scope: scope, program: program}, nil
}

// compileError turns an error of expr-lang into a CompileError. Its own text
// repeats the expression on two more lines, which a one-line report of a
// config cannot hold.
func compileError(text string, err error) error {
	var located *file.Error
	if errors.As(err, &located) {
		line, column := position(text, located.From)
		return &CompileError{Line: line, Column: column, Reason: located.Message}
	}
	return &CompileError{Line: 1, Column: 1, Reason: err.Error()}
}

// errorAt is a compile error at a node of the tree of an expression.
func errorAt(text string, node ast.Node, reason string) *CompileError {
	line, column := position(text, node.Location().From)
	return &CompileError{Line: line, Column: column, Reason: reason}
}

// callCheck finds the calls of a value whose type expr-lang does not know: a
// field of a record or of an event, as in body.format(1). expr-lang lets such
// a call through and does not look at its arguments, so a name that no scope
// has would pass there. The call itself cannot be evaluated: the data holds
// no functions, and a method belongs to a value of a known type, such as the
// time that date gives.
type callCheck struct {
	config *conf.Config
	// first is the call of such a value that stands first in the text.
	first *ast.CallNode
}

// checkCalledValues returns the problem of the first call of a value of an
// unknown type, or nil.
func checkCalledValues(text string, tree *parser.Tree, config *conf.Config) error {
	check := &callCheck{config: config}
	ast.Walk(&tree.Node, check)
	if check.first == nil {
		return nil
	}
	return errorAt(text, check.first, fmt.Sprintf("cannot call %s: the data holds no functions, and the type of this value is not known", calleeName(check.first)))
}

// Visit notes a call of a value of an unknown type. The arguments of such a
// call were not checked, so a call among them looks the same; the call that
// holds them stands before them in the text.
func (c *callCheck) Visit(node *ast.Node) {
	call, ok := (*node).(*ast.CallNode)
	if !ok || !call.Callee.Nature().IsUnknown(&c.config.NtCache) {
		return
	}
	if c.first == nil || call.Location().From < c.first.Location().From {
		c.first = call
	}
}

// calleeName is the name a call is written with: the name before the
// parenthesis.
func calleeName(call *ast.CallNode) string {
	switch callee := call.Callee.(type) {
	case *ast.IdentifierNode:
		return callee.Value
	case *ast.MemberNode:
		if name, ok := callee.Property.(*ast.StringNode); ok {
			return name.Value
		}
	}
	return "a value"
}

// functionCheck finds the names of functions that an expression reads as
// values: the names that no call follows. expr-lang lets such a name through.
// Its type check takes a name that no variable has and a function has for
// that function, and the program then looks for a variable of that name,
// which no scope has: the read fails on every record and every event.
//
// It walks the tree after the type check, so every name has its type. No
// variable of a scope is a function, and a field of the data is not a name of
// the tree, so a name with the type of a function is the name of a function.
type functionCheck struct {
	text string
	// names are the names of the expression that have the type of a
	// function, in the order of the walk.
	names []*ast.IdentifierNode
	// called holds the names that a call follows.
	called map[*ast.IdentifierNode]bool
}

// checkFunctionNames returns the problem of the first name of a function
// that the expression does not call, or nil.
func checkFunctionNames(text string, tree *parser.Tree) error {
	check := &functionCheck{text: text, called: make(map[*ast.IdentifierNode]bool)}
	ast.Walk(&tree.Node, check)
	return check.problem()
}

// Visit notes every name of a function and every call. Which of the two the
// walk meets first does not matter: problem compares them when the walk is
// over.
func (c *functionCheck) Visit(node *ast.Node) {
	switch n := (*node).(type) {
	case *ast.IdentifierNode:
		if n.Type().Kind() == reflect.Func {
			c.names = append(c.names, n)
		}
	case *ast.CallNode:
		if callee, ok := n.Callee.(*ast.IdentifierNode); ok {
			c.called[callee] = true
		}
	}
}

// problem returns the first name of a function that the expression does not
// call, or nil.
func (c *functionCheck) problem() error {
	for _, name := range c.names {
		if c.called[name] {
			continue
		}
		line, column := position(c.text, name.Location().From)
		return &CompileError{Line: line, Column: column, Reason: fmt.Sprintf("%s is a function, not a variable: a function can only be called", name.Value)}
	}
	return nil
}

// featuresVariable is the name of the variable that holds the features of a
// pipeline.
const featuresVariable = "f"

// featureCheck finds the reads of f that are not a read of one feature of the
// pipeline by its name. expr-lang cannot do it: to its type check f is a map,
// and a map has any key.
type featureCheck struct {
	text  string
	known map[string]bool
	// reads are the places where the expression names f, in the order of
	// the text.
	reads []*ast.IdentifierNode
	// names gives the name of the feature for a read written as f.<name> or
	// f["name"].
	names map[*ast.IdentifierNode]string
}

// checkFeatures returns the problem of the first f of the expression that
// does not read a feature of the pipeline, or nil. features are the names of
// the features of the pipeline.
func checkFeatures(text string, tree *parser.Tree, features []string) error {
	check := &featureCheck{
		text:  text,
		known: make(map[string]bool, len(features)),
		names: make(map[*ast.IdentifierNode]string),
	}
	for _, name := range features {
		check.known[name] = true
	}
	ast.Walk(&tree.Node, check)
	return check.problem()
}

// Visit notes every f of the expression and every read of a feature from an
// f by a constant name. Which of the two the walk meets first does not
// matter: problem compares them when the walk is over.
func (c *featureCheck) Visit(node *ast.Node) {
	switch n := (*node).(type) {
	case *ast.IdentifierNode:
		if n.Value == featuresVariable {
			c.reads = append(c.reads, n)
		}
	case *ast.MemberNode:
		owner, ok := n.Node.(*ast.IdentifierNode)
		if !ok || owner.Value != featuresVariable {
			return
		}
		if name, ok := n.Property.(*ast.StringNode); ok {
			c.names[owner] = name.Value
		}
	}
}

// problem returns the first f of the expression that does not read a feature
// of the pipeline, or nil. Any use of f but f.<name> and f["name"] with a
// constant name is one: handed to a function, put under another name or read
// by a computed name, f would give a feature the list cannot be checked for,
// and a name that is not in the map would read as 0.
func (c *featureCheck) problem() error {
	for _, read := range c.reads {
		line, column := position(c.text, read.Location().From)
		name, named := c.names[read]
		switch {
		case !named:
			return &CompileError{Line: line, Column: column, Reason: "a feature is read by a constant name: f.<name>"}
		case !c.known[name]:
			return &CompileError{Line: line, Column: column, Reason: fmt.Sprintf("unknown feature %s", name)}
		}
	}
	return nil
}

// position turns the number of a character of the text, from 0, into its line
// and column, both from 1.
func position(text string, offset int) (line int, column int) {
	line, column = 1, 1
	count := 0
	for _, r := range text {
		if count == offset {
			break
		}
		if r == '\n' {
			line++
			column = 1
		} else {
			column++
		}
		count++
	}
	return line, column
}
