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
	scope    Scope
	program  *vm.Program
	features FeatureReads
}

// Features returns the features the expression reads through f. An expression
// of a scope without features reads none.
func (p *Program) Features() FeatureReads {
	return p.features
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

// Compile compiles an expression in a scope and checks the features it reads.
//
// features are the names an expression of ScopeDerived or ScopeRule may read
// as f.<name>; a read of any other name does not compile.
func Compile(source string, scope Scope, features []string) (*Program, error) {
	program, err := CompileUnbound(source, scope)
	if err != nil {
		return nil, err
	}
	known := make(map[string]bool, len(features))
	for _, name := range features {
		known[name] = true
	}
	err = program.features.Check(func(name string) string {
		if known[name] {
			return ""
		}
		return UnknownFeature(name)
	})
	if err != nil {
		return nil, err
	}
	return program, nil
}

// CompileUnbound compiles an expression in a scope and leaves the names of the
// features it reads to the caller, who checks them with Features. A text that
// stands in many places of a config is so compiled once, whatever features
// the pipeline of each place has.
//
// One leading "=" is dropped: it marks an expression in a mapping and changes
// nothing elsewhere. The places of errors count from the first character after
// it.
//
// f is read as f.<name> only, and any other use of it does not compile. The
// fields of a record and of an event are not checked: the data is arbitrary.
//
// A name that is not a variable of the scope does not compile, wherever it
// stands in the expression, and that holds for the name of a function and for
// a method too: a function is only called.
//
// The steps are the steps of expr.Compile, made here one by one, with the
// checks of this package between them. expr.Compile takes a check of its
// caller only as a visitor of the tree. For every visitor it checks the types
// once more and drops the error of that pass, and its last pass takes a call
// whose type is known by then for checked: it does not look under the call,
// so an error in the arguments of div or of a method would be lost.
func CompileUnbound(source string, scope Scope) (*Program, error) {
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
	if err := checkFunctionValues(text, tree); err != nil {
		return nil, err
	}
	var features FeatureReads
	if scope.hasFeatures() {
		if features, err = featureReads(text, tree); err != nil {
			return nil, err
		}
	}
	if err := checkBounds(text, tree, config); err != nil {
		return nil, err
	}
	if err := checkServerZone(text, tree); err != nil {
		return nil, err
	}
	guardStrings(tree)
	if err := optimizer.Optimize(&tree.Node, config); err != nil {
		return nil, compileError(text, err)
	}
	// The optimizer joins constant strings, and a pattern or the name of a
	// time zone written in pieces becomes a constant only here.
	if err := patterns.check(tree); err != nil {
		return nil, err
	}
	if err := checkServerZone(text, tree); err != nil {
		return nil, err
	}
	program, err := compiler.Compile(tree, config)
	if err != nil {
		return nil, compileError(text, err)
	}
	return &Program{scope: scope, program: program, features: features}, nil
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
		return memberName(callee)
	}
	return unnamed
}

// unnamed stands in an error for a value the expression gives no name to.
const unnamed = "a value"

// memberName is the name a member is written with.
func memberName(member *ast.MemberNode) string {
	if name, ok := member.Property.(*ast.StringNode); ok {
		return name.Value
	}
	return unnamed
}

// functionCheck finds the functions that an expression reads as values: the
// names of functions and the methods of times and time zones that no call
// follows.
//
// expr-lang lets both through. Its type check takes a name that no variable
// has and a function has for that function, and the program then looks for a
// variable of that name, which no scope has: the read fails on every record
// and every event. A method, as in date(body.at).Unix, it does read, and
// string turns the function into its address in the memory of the process,
// which is another one after every start.
//
// It walks the tree after the type check, so every node has its type. No
// variable of a scope is a function, and a field of the data has no known
// type, so a name and a member with the type of a function are functions.
type functionCheck struct {
	text string
	// functions are the names and the members of the expression that have
	// the type of a function, in the order of the walk.
	functions []ast.Node
	// called holds the nodes that a call follows.
	called map[ast.Node]bool
}

// checkFunctionValues returns the problem of the first function that the
// expression does not call, or nil.
func checkFunctionValues(text string, tree *parser.Tree) error {
	check := &functionCheck{text: text, called: make(map[ast.Node]bool)}
	ast.Walk(&tree.Node, check)
	return check.problem()
}

// Visit notes every function and every call. Which of the two the walk meets
// first does not matter: problem compares them when the walk is over.
func (c *functionCheck) Visit(node *ast.Node) {
	switch n := (*node).(type) {
	case *ast.IdentifierNode, *ast.MemberNode:
		if n.Type().Kind() == reflect.Func {
			c.functions = append(c.functions, n)
		}
	case *ast.CallNode:
		c.called[n.Callee] = true
	}
}

// problem returns the first function that the expression does not call, or
// nil.
func (c *functionCheck) problem() error {
	for _, function := range c.functions {
		if c.called[function] {
			continue
		}
		switch n := function.(type) {
		case *ast.IdentifierNode:
			return errorAt(c.text, n, fmt.Sprintf("%s is a function, not a variable: a function can only be called", n.Value))
		case *ast.MemberNode:
			// The type of a member is known only when its name is written
			// in the expression.
			return errorAt(c.text, n.Property, fmt.Sprintf("%s is a method, not a field: a method can only be called", memberName(n)))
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
