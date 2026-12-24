package exprx

import (
	"errors"
	"math"
	"reflect"
	"time"

	"github.com/expr-lang/expr/ast"
	"github.com/expr-lang/expr/parser"
)

// printableName is the name of printable in a compiled expression. It has a
// space in it: no expression can call the function itself.
const printableName = "printable value"

var errNotPrintable = errors.New("string: the value is or holds what has no string form: a method that is not called, a time zone, or a map with a time, a time zone or NaN for a key")

// stringGuard puts a call of printable around the argument of every call of
// string. string is the only function that prints a value of any kind, and
// some values print in another way at every start or at every call.
type stringGuard struct{}

// guardStrings puts the guards into the tree of an expression. The checks
// that read the tree as it was written stand before it.
func guardStrings(tree *parser.Tree) {
	ast.Walk(&tree.Node, stringGuard{})
}

// Visit guards one call of string.
func (stringGuard) Visit(node *ast.Node) {
	call, ok := (*node).(*ast.BuiltinNode)
	if !ok || call.Name != "string" {
		return
	}
	argument := &call.Arguments[0]
	ast.Patch(argument, &ast.CallNode{
		Callee:    &ast.IdentifierNode{Value: printableName},
		Arguments: []ast.Node{*argument},
	})
}

// printable returns its argument, the value string is called on, and the name
// of the zone when it is a time zone: string itself follows the pointer to
// the zone and prints its tables, the part of them that is in force now and
// an address in the memory of the process. A value that has no string form of
// its own is an error.
func printable(args ...any) (any, error) {
	switch v := args[0].(type) {
	case *time.Location:
		return v.String(), nil
	case time.Location:
		return v.String(), nil
	}
	if !hasStringForm(reflect.ValueOf(args[0])) {
		return nil, errNotPrintable
	}
	return args[0], nil
}

// hasStringForm reports whether a value prints the same way every time: it
// does not when at any depth it holds
//
//   - a method that is not called, as in coalesce(date(body.at)).Unix, which
//     prints as an address. Where the type of the value is known, functionCheck
//     turns the method down before;
//   - a time zone that ?? or reduce has put into a list or a map: they follow
//     the pointer to it, the way string does. Behind its pointer a zone prints
//     as its name;
//   - a map whose keys have no order, see hasOrderedKeys.
func hasStringForm(value reflect.Value) bool {
	switch value.Kind() {
	case reflect.Func:
		return false
	case reflect.Interface:
		return hasStringForm(value.Elem())
	case reflect.Struct:
		return value.Type() != reflect.TypeFor[time.Location]()
	case reflect.Slice:
		for i := range value.Len() {
			if !hasStringForm(value.Index(i)) {
				return false
			}
		}
	case reflect.Map:
		if !hasOrderedKeys(value) {
			return false
		}
		for entries := value.MapRange(); entries.Next(); {
			if !hasStringForm(entries.Value()) {
				return false
			}
		}
	}
	return true
}

// hasOrderedKeys reports whether fmt puts the entries of a map in one order.
// It sorts them by their keys, and equal ones stay in the random order of the
// map. groupBy and fromPairs make a key of any value: every NaN is a key of
// its own and is equal to the others, and a time or a time zone is compared
// by the address of the zone.
//
// Keys of different types, such as 1, 1.5 and "a", are let through: fmt puts
// one type before another by the address of its description in the binary, so
// their order is the same within one build and may be another in a build with
// another version of Go.
func hasOrderedKeys(value reflect.Value) bool {
	// The objects of JSON and the variables have strings for keys.
	if value.Type().Key().Kind() != reflect.Interface {
		return true
	}
	for entries := value.MapRange(); entries.Next(); {
		switch key := entries.Key().Elem(); key.Kind() {
		case reflect.Struct, reflect.Pointer:
			return false
		case reflect.Float64:
			if math.IsNaN(key.Float()) {
				return false
			}
		}
	}
	return true
}
