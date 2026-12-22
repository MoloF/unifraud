package exprx

import (
	"fmt"

	"github.com/expr-lang/expr/ast"
	"github.com/expr-lang/expr/checker"
	"github.com/expr-lang/expr/conf"
	"github.com/expr-lang/expr/parser"
)

// checkTypes runs the type check of expr-lang over the tree of an expression:
// it finds the names no scope has, the functions the language does not have
// and the types that are known not to fit.
//
// expr-lang does not look at the bounds of a slice of a value whose type it
// does not know, and a field of a record or of an event is such a value: a
// name that no scope has would pass in body.items[limit:]. For the time of
// the check the parts of every slice stand in front of it as variables,
// x[a:b] as
//
//	let value = x; let from = a; let to = b; value[from:to]
//
// The value of a variable is always checked, and in the same place of the
// expression: the variables and the elements of the predicates around the
// slice are the same there. The sliced value is a variable too, so that the
// check reads the parts in the order of the text and reports the first
// problem of the expression. The tree is put back before anything else reads
// it.
func checkTypes(text string, tree *parser.Tree, config *conf.Config) error {
	slices := &sliceParts{}
	ast.Walk(&tree.Node, slices)
	_, err := new(checker.Checker).PatchAndCheck(tree, config)
	slices.putBack()
	if err != nil {
		return compileError(text, err)
	}
	return nil
}

// sliceParts moves the parts of the slices of an expression into variables
// and puts them back.
type sliceParts struct {
	// moved are the slices in the order of the walk: a slice inside another
	// one comes before it.
	moved []movedSlice
	// variables counts the variables, to give each a name of its own.
	variables int
}

// movedSlice is a slice whose parts stand in variables.
type movedSlice struct {
	// place is where the slice stands in the tree.
	place *ast.Node
	slice *ast.SliceNode
	// value, from and to are the parts as they were written; nil is a bound
	// the slice does not have.
	value ast.Node
	from  ast.Node
	to    ast.Node
}

// Visit moves the parts of a slice. The variable that is declared last
// stands first, so the declarations go from the upper bound back to the
// value.
func (s *sliceParts) Visit(node *ast.Node) {
	slice, ok := (*node).(*ast.SliceNode)
	if !ok {
		return
	}
	s.moved = append(s.moved, movedSlice{place: node, slice: slice, value: slice.Node, from: slice.From, to: slice.To})
	if slice.To != nil {
		*node = s.declare(&slice.To, *node)
	}
	if slice.From != nil {
		*node = s.declare(&slice.From, *node)
	}
	*node = s.declare(&slice.Node, *node)
}

// declare returns rest with a variable declared in front of it that holds a
// part of a slice, and leaves a read of the variable in the place of the
// part. The name of the variable has a space in it: no name of an expression
// can repeat it.
func (s *sliceParts) declare(part *ast.Node, rest ast.Node) ast.Node {
	s.variables++
	name := fmt.Sprintf("part %d", s.variables)
	value := *part

	read := &ast.IdentifierNode{Value: name}
	read.SetLocation(value.Location())
	*part = read

	declaration := &ast.VariableDeclaratorNode{Name: name, Value: value, Expr: rest}
	declaration.SetLocation(value.Location())
	return declaration
}

// putBack undoes the moves, the last one first: the place of a slice inside
// a part of another one is that part, and it is there again only after the
// outer slice has its parts back.
func (s *sliceParts) putBack() {
	for i := len(s.moved) - 1; i >= 0; i-- {
		moved := s.moved[i]
		moved.slice.Node = moved.value
		moved.slice.From = moved.from
		moved.slice.To = moved.to
		*moved.place = moved.slice
	}
}

// boundCheck finds the bounds that can be the bound of no slice. expr-lang
// compares the type of a bound with the slice only where it knows the type of
// the value that is sliced. Under a field of the data a bound of a known type
// that is not a number, a string for one, would pass, and the slice then
// fails on every record and every event. A number of any kind is a bound
// there: the evaluation cuts a fraction off.
type boundCheck struct {
	text   string
	config *conf.Config
	// problem is the first problem of the walk.
	problem error
}

// checkBounds returns the problem of the first bound of a slice of a value
// of an unknown type that has a known type and is not a number, or nil.
func checkBounds(text string, tree *parser.Tree, config *conf.Config) error {
	check := &boundCheck{text: text, config: config}
	ast.Walk(&tree.Node, check)
	return check.problem
}

// Visit looks at the bounds of a slice of a value of an unknown type.
func (c *boundCheck) Visit(node *ast.Node) {
	slice, ok := (*node).(*ast.SliceNode)
	if !ok || c.problem != nil || !slice.Node.Nature().IsUnknown(&c.config.NtCache) {
		return
	}
	for _, bound := range []ast.Node{slice.From, slice.To} {
		if bound == nil {
			continue
		}
		nature := bound.Nature().Deref(&c.config.NtCache)
		if nature.IsNumber() || nature.IsUnknown(&c.config.NtCache) {
			continue
		}
		name := nature.String()
		if nature.Nil {
			name = "nil"
		}
		c.problem = errorAt(c.text, bound, "non-integer slice index "+name)
		return
	}
}
