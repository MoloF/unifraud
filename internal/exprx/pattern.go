package exprx

import (
	"fmt"
	"regexp/syntax"

	"github.com/expr-lang/expr/ast"
	"github.com/expr-lang/expr/parser"
)

// maxPatternRepeats is the most instructions the repeats of one constant
// pattern of matches may compile to.
//
// A repeat x{n} compiles to n copies of x, so the program of a pattern can be
// a thousand times its text: a list of words of 3 kilobytes repeated 1000
// times is 3 million instructions and takes hundreds of megabytes to compile.
// Without a limit the time and the memory of reading a config do not follow
// the size of the file.
//
// regexp takes a count of at most 1000, and one character or class repeated
// from 0 to 1000 times compiles to 2000 instructions. So the limit turns down
// no single repeat of one character or class: it is reached by repeats of
// groups, by repeats inside repeats and by many long repeats in one pattern.
// A pattern at the limit compiles in a fraction of a millisecond.
const maxPatternRepeats = 2000

// maxPatternLength is the longest constant pattern of matches, in bytes. A
// class such as \pL compiles to hundreds of ranges out of three bytes of
// text, so without a limit one pattern of a hundred kilobytes takes hundreds
// of megabytes to compile.
const maxPatternLength = 10_000

// patternCheck looks at the constant patterns of the matches of an
// expression before expr-lang compiles them: a pattern that is not a regular
// expression, a pattern longer than maxPatternLength and a pattern whose
// repeats cost more than maxPatternRepeats do not compile. A pattern that is
// computed is compiled on every evaluation and is not looked at here.
type patternCheck struct {
	text string
	// seen holds the patterns the check has looked at: the pass after the
	// optimizer looks only at the patterns the optimizer has made.
	seen map[*ast.StringNode]bool
	// problem is the first problem of the pass.
	problem error
}

func newPatternCheck(text string) *patternCheck {
	return &patternCheck{text: text, seen: make(map[*ast.StringNode]bool)}
}

// check returns the problem of the first constant pattern of the tree that
// has one, or nil.
func (c *patternCheck) check(tree *parser.Tree) error {
	ast.Walk(&tree.Node, c)
	return c.problem
}

// Visit looks at the pattern of a matches when it is a constant.
func (c *patternCheck) Visit(node *ast.Node) {
	matches, ok := (*node).(*ast.BinaryNode)
	if !ok || matches.Operator != "matches" {
		return
	}
	pattern, ok := matches.Right.(*ast.StringNode)
	if !ok || c.seen[pattern] {
		return
	}
	c.seen[pattern] = true
	if c.problem != nil {
		return
	}
	if reason := patternProblem(pattern.Value); reason != "" {
		c.problem = errorAt(c.text, matches, reason)
	}
}

// patternProblem says why a pattern does not compile, or returns "". The
// parse it makes is the first step of regexp.Compile and costs a small part
// of it: a repeat is still one node of the parsed pattern, and its copies are
// made later.
func patternProblem(pattern string) string {
	if len(pattern) > maxPatternLength {
		return fmt.Sprintf("pattern too long: it has %d bytes, the limit is %d", len(pattern), maxPatternLength)
	}
	parsed, err := syntax.Parse(pattern, syntax.Perl)
	if err != nil {
		return err.Error()
	}
	if size := repeatSize(parsed); size > maxPatternRepeats {
		return fmt.Sprintf("pattern too large: its repeats {n} expand to %d instructions, the limit is %d", size, maxPatternRepeats)
	}
	return ""
}

// repeatSize adds up the sizes of the programs of the repeats of a pattern. A
// repeat inside another one is counted with it. What stands outside of any
// repeat costs as much as its own text and is not counted.
func repeatSize(pattern *syntax.Regexp) int64 {
	if pattern.Op == syntax.OpRepeat {
		return programSize(pattern)
	}
	var size int64
	for _, part := range pattern.Sub {
		size += repeatSize(part)
	}
	return size
}

// programSize is the number of instructions regexp compiles a pattern to,
// counted the way regexp/syntax counts it for its own limit of the size of a
// program. The numbers stay small: regexp/syntax takes a repeat count of at
// most 1000, the counts of repeats inside one another multiplied.
func programSize(pattern *syntax.Regexp) int64 {
	var size int64
	switch pattern.Op {
	case syntax.OpLiteral:
		size = int64(len(pattern.Rune))
	case syntax.OpCapture, syntax.OpStar:
		size = 2 + programSize(pattern.Sub[0])
	case syntax.OpPlus, syntax.OpQuest:
		size = 1 + programSize(pattern.Sub[0])
	case syntax.OpConcat:
		for _, part := range pattern.Sub {
			size += programSize(part)
		}
	case syntax.OpAlternate:
		for _, part := range pattern.Sub {
			size += programSize(part)
		}
		size += int64(len(pattern.Sub)) - 1
	case syntax.OpRepeat:
		part := programSize(pattern.Sub[0])
		switch {
		case pattern.Max >= 0:
			// x{2,5} is xx(x(x(x)?)?)?
			size = int64(pattern.Max)*part + int64(pattern.Max-pattern.Min)
		case pattern.Min == 0:
			// x{0,} is x*
			size = 2 + part
		default:
			// x{3,} is xxx+
			size = 1 + int64(pattern.Min)*part
		}
	}
	return max(size, 1)
}
