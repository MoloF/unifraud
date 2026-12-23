package exprx

import (
	"fmt"

	"github.com/expr-lang/expr/ast"
	"github.com/expr-lang/expr/parser"
)

// featuresVariable is the name of the variable that holds the features of a
// pipeline.
const featuresVariable = "f"

// FeatureReads are the features an expression reads through f.
type FeatureReads struct {
	text string
	// reads stand in the order of the text.
	reads []featureRead
}

type featureRead struct {
	name string
	// offset is the place of the read in the text, in characters.
	offset int
}

// Check asks problem about the name of every read and returns the first
// problem as a *CompileError at the place of the read. problem returns "" for
// a feature the expression may read.
func (r FeatureReads) Check(problem func(name string) string) error {
	for _, read := range r.reads {
		if reason := problem(read.name); reason != "" {
			line, column := position(r.text, read.offset)
			return &CompileError{Line: line, Column: column, Reason: reason}
		}
	}
	return nil
}

// UnknownFeature is the reason for a name the pipeline has no feature of.
func UnknownFeature(name string) string {
	return "unknown feature " + name
}

// featureCheck finds the reads of f. expr-lang cannot check them: to its type
// check f is a map, and a map has any key.
type featureCheck struct {
	// reads are the places where the expression names f, in the order of
	// the text.
	reads []*ast.IdentifierNode
	// names gives the name of the feature for a read written as f.<name> or
	// f["name"].
	names map[*ast.IdentifierNode]string
}

// featureReads returns the features an expression reads, or the problem of
// the first f that is not a read of a feature by a constant name. Handed to a
// function, put under another name or read by a computed name, f would give a
// feature the list cannot be checked for, and a name that is not in the map
// would read as 0.
func featureReads(text string, tree *parser.Tree) (FeatureReads, error) {
	check := &featureCheck{names: make(map[*ast.IdentifierNode]string)}
	ast.Walk(&tree.Node, check)
	features := FeatureReads{text: text}
	for _, read := range check.reads {
		name, named := check.names[read]
		if !named {
			return FeatureReads{}, errorAt(text, read, fmt.Sprintf("a feature is read by a constant name: %s.<name>", featuresVariable))
		}
		features.reads = append(features.reads, featureRead{name: name, offset: read.Location().From})
	}
	return features, nil
}

// Visit notes every f of the expression and every read of a feature from an
// f by a constant name. Which of the two the walk meets first does not
// matter: featureReads compares them when the walk is over.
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
