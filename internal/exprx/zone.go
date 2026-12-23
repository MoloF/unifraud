package exprx

import (
	"errors"
	"fmt"
	"path"
	"reflect"
	"time"
	// The zones of timezone and date come with the binary: the image it runs
	// in has no database of zones.
	_ "time/tzdata"

	"github.com/expr-lang/expr/ast"
	"github.com/expr-lang/expr/parser"
)

// localZone is the name Go knows the time zone of the server by, both as the
// name of a zone and as the method of a time.
const localZone = "Local"

// dateLayouts are the forms date reads a string in when the expression names
// none, tried in order. They are the forms of the date of expr-lang.
var dateLayouts = []string{
	"2006-01-02",
	"15:04:05",
	"2006-01-02 15:04:05",
	time.RFC3339,
	time.RFC822,
	time.RFC850,
	time.RFC1123,
}

// date returns the time a string holds: in one of dateLayouts, in the layout
// of the second argument, in the zone the third one names.
//
// It stands in the place of the date of expr-lang, which reads a string
// without a named zone with time.Parse. That gives the time the zone of the
// server whenever the string has an offset or an abbreviation the zone of
// the server uses too, so the same record would read in another way on
// another server. Here such a string is read in UTC, an offset is kept as it
// is written, and an abbreviation other than UTC gives no offset.
func date(args ...any) (any, error) {
	texts := make([]string, len(args))
	for i, arg := range args {
		text, ok := arg.(string)
		if !ok {
			return nil, fmt.Errorf("date: a value of type %T is not a string", arg)
		}
		texts[i] = text
	}
	zone := time.UTC
	if len(texts) == 3 {
		var err error
		if zone, err = loadZone(texts[2]); err != nil {
			return nil, fmt.Errorf("date: %w", err)
		}
	}
	if len(texts) > 1 {
		t, err := time.ParseInLocation(texts[1], texts[0], zone)
		if err != nil {
			return nil, errors.New("date: the string does not fit the layout")
		}
		return t, nil
	}
	for _, layout := range dateLayouts {
		if t, err := time.ParseInLocation(layout, texts[0], zone); err == nil {
			return t, nil
		}
	}
	return nil, errors.New("date: the string is not in a known form of a date")
}

// timezone returns the time zone of a name. It stands in the place of the
// timezone of expr-lang, which also gives the zone of the server.
func timezone(args ...any) (any, error) {
	name, ok := args[0].(string)
	if !ok {
		return nil, fmt.Errorf("timezone: a value of type %T is not a string", args[0])
	}
	zone, err := loadZone(name)
	if err != nil {
		return nil, fmt.Errorf("timezone: %w", err)
	}
	return zone, nil
}

// loadZone finds a zone by its name. The errors do not quote the name: it may
// come from the data.
func loadZone(name string) (*time.Location, error) {
	if isServerZone(name) {
		return nil, errors.New("the time zone of the server is not available")
	}
	zone, err := time.LoadLocation(name)
	if err != nil {
		return nil, errors.New("the name is not the name of a time zone")
	}
	return zone, nil
}

// isServerZone reports whether a name stands for the time zone of the server.
// Besides the name Go gives it, some systems keep it in their database of
// zones as the file localtime, and Go looks into that database before its
// own.
func isServerZone(name string) bool {
	return name == localZone || path.Base(name) == "localtime"
}

// zoneCheck finds the places where an expression asks for the time zone of
// the server: the method Local of a time and the name of that zone in
// timezone and in date. A field of the data named Local is not such a place:
// the type of the value it is read from is not known to be a time.
type zoneCheck struct {
	text string
	// problem is the first problem of the walk.
	problem error
}

// checkServerZone returns the problem of the first place of an expression
// that asks for the time zone of the server, or nil. A name that comes from
// the data is checked when the expression is evaluated.
func checkServerZone(text string, tree *parser.Tree) error {
	check := &zoneCheck{text: text}
	ast.Walk(&tree.Node, check)
	return check.problem
}

// Visit looks at a read of a member of a time and at the name of the zone in
// a call of timezone and of date.
func (c *zoneCheck) Visit(node *ast.Node) {
	if c.problem != nil {
		return
	}
	switch n := (*node).(type) {
	case *ast.MemberNode:
		if n.Node.Type() != reflect.TypeFor[time.Time]() {
			return
		}
		if name, ok := n.Property.(*ast.StringNode); ok && name.Value == localZone {
			c.report(name)
		}
	case *ast.CallNode:
		if name, ok := zoneArgument(n).(*ast.StringNode); ok && isServerZone(name.Value) {
			c.report(name)
		}
	}
}

// zoneArgument returns the argument of a call that names a time zone, or nil.
func zoneArgument(call *ast.CallNode) ast.Node {
	callee, ok := call.Callee.(*ast.IdentifierNode)
	switch {
	case ok && callee.Value == "timezone" && len(call.Arguments) == 1:
		return call.Arguments[0]
	case ok && callee.Value == "date" && len(call.Arguments) == 3:
		return call.Arguments[2]
	}
	return nil
}

func (c *zoneCheck) report(name *ast.StringNode) {
	c.problem = errorAt(c.text, name, fmt.Sprintf("%s is the time zone of the server: the result would depend on where the expression is evaluated", name.Value))
}
