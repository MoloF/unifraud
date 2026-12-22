package config

import (
	"errors"
	"fmt"
	"strings"
	"testing"
)

// aliasLimitError returns the error of the limit of the aliases, or nil when
// the text was accepted or turned down for another reason.
func aliasLimitError(err error) *lineError {
	var located *lineError
	if errors.As(err, &located) && strings.Contains(located.reason, "aliases") {
		return located
	}
	return nil
}

// The limit is kept to the node. An alias of a scalar repeats one node, so a
// list of such aliases is as long as the limit and not one item longer.
func TestParse_aliasLimitToTheNode(t *testing.T) {
	// The list stands on line 4: a type of events with an anchor, then its
	// aliases.
	const listLine = 4
	text := func(aliases int) string {
		return "pipelines:\n  - name: user-orders\n    entity_type: user\n    on: [&type orders.created" + strings.Repeat(", *type", aliases) + "]\n"
	}

	t.Run("as many nodes as the limit", func(t *testing.T) {
		doc, err := parse([]byte(text(maxAliasedNodes)))
		if err != nil {
			t.Fatalf("parse: %v", err)
		}
		if got := len(doc.config.Pipelines[0].On); got != maxAliasedNodes+1 {
			t.Errorf("the list has %d items, want %d", got, maxAliasedNodes+1)
		}
	})

	t.Run("one node over the limit", func(t *testing.T) {
		_, err := parse([]byte(text(maxAliasedNodes + 1)))
		located := aliasLimitError(err)
		if located == nil {
			t.Fatalf("parse error = %v, want the error of the limit of the aliases", err)
		}
		if located.line != listLine {
			t.Errorf("parse error line = %d, want %d, the line of the aliases", located.line, listLine)
		}
	})
}

// An alias inside a block that aliases repeat is followed again for every
// alias of the block, the way the reading follows it: what stands under it is
// read once for each. Here 200 aliases of a pipeline lead to 200 aliases of a
// feature each, and the reading would take more than 4 million nodes. A count
// that took the inner alias for one node would see 85 000 of them and let the
// file through.
func TestParse_aliasInsideAliasedBlock(t *testing.T) {
	if maxAliasedNodes != 100_000 {
		t.Fatalf("the sizes of the test are chosen for a limit of 100000 nodes, the limit is %d", maxAliasedNodes)
	}
	const pipelines, features, types = 200, 200, 100
	var text strings.Builder
	text.WriteString("pipelines:\n  - &pipeline\n    name: user-orders\n    entity_type: user\n    features:\n")
	text.WriteString("      - &feature\n        name: orders_1h\n        agg: count\n        window: 1h\n")
	text.WriteString("        on: [orders.created" + strings.Repeat(", orders.created", types-1) + "]\n")
	text.WriteString(strings.Repeat("      - *feature\n", features))
	// The first alias of the pipeline stands on the line after these.
	firstLine := strings.Count(text.String(), "\n") + 1
	text.WriteString(strings.Repeat("  - *pipeline\n", pipelines))

	_, err := parse([]byte(text.String()))
	located := aliasLimitError(err)
	if located == nil {
		t.Fatalf("parse error = %v, want the error of the limit of the aliases", err)
	}
	if located.line < firstLine || located.line >= firstLine+pipelines {
		t.Errorf("parse error line = %d, want the line of an alias of the pipeline, from %d to %d", located.line, firstLine, firstLine+pipelines-1)
	}
}

// A long value under many aliases is not quoted in full once for every alias.
// An alias costs a few bytes of the file and one node of the limit whatever
// the length of the scalar it repeats, and a problem quotes the value it turns
// down: counted in nodes alone, the files below would give megabytes of
// problems for kilobytes of text. Their aliases repeat 6 megabytes of text,
// three times maxAliasedBytes, so each file is turned down by that limit
// before any value is quoted, and what comes back is one line.
//
// The test does not hold the output of every file in proportion to the file.
// Within the two limits a file gives what it would give with every alias
// written out, and written out it is larger by up to maxAliasedNodes nodes
// and maxAliasedBytes bytes of text, whatever its own size. That price is
// fixed, not a share of the file: a file of a few kilobytes at the limits
// gives megabytes of problems, hundreds of bytes for a byte of the file and
// more.
func TestRead_aliasOfLongValue(t *testing.T) {
	const length, aliases = 12000, 500
	// budget is how many bytes of problems a byte of these files may give.
	// A file without aliases gives a few tens at most: one line for an item
	// of a few bytes. The files of the test stay far under it only because
	// the limit of the text turns them down.
	const budget = 100

	long := strings.Repeat("x", length)
	// items writes one line for each alias and puts the number of the line
	// into it, for a name that differs from line to line.
	items := func(line string) string {
		var text strings.Builder
		for i := 0; i < aliases; i++ {
			text.WriteString(fmt.Sprintf(line, i))
		}
		return text.String()
	}
	cases := []struct {
		name string
		text string
	}{
		{
			name: "reference to a pipeline",
			text: "pipelines:\n  - {name: user-orders, entity_type: user}\noutputs:\n  - name: results\n    type: stdout\n" +
				"    pipelines: [&long " + long + strings.Repeat(", *long", aliases) + "]\n",
		},
		{
			name: "name of an item",
			text: "sources:\n  - {name: &long " + long + "}\n" +
				strings.Repeat("  - {name: *long}\n", aliases),
		},
		{
			name: "value of a closed set",
			text: "pipelines:\n  - name: user-orders\n    entity_type: user\n    features:\n      - {name: first, agg: &long " + long + "}\n" +
				items("      - {name: n%d, agg: *long}\n"),
		},
		{
			name: "name in an expression",
			text: "pipelines:\n  - name: user-orders\n    entity_type: user\n    when: &long " + long + "\n    features:\n" +
				items("      - {name: n%d, when: *long}\n"),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, problems := read([]byte(tc.text), lookup(nil))
			if len(problems) == 0 {
				t.Fatal("read accepted the text, want problems")
			}
			size := 0
			for _, line := range (&Error{Path: "config.yaml", Problems: problems}).Lines() {
				size += len(line) + 1
			}
			if limit := budget * len(tc.text); size > limit {
				t.Errorf("a file of %d bytes gives %d problems of %d bytes in all, %d for a byte of the file; want no more than %d for a byte",
					len(tc.text), len(problems), size, size/len(tc.text), budget)
			}
		})
	}
}
