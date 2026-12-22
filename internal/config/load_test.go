package config

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestLoad(t *testing.T) {
	config, warnings, err := Load("testdata/full.yaml", lookup(nil))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(warnings) > 0 {
		t.Errorf("Load warns: %q", warnings)
	}
	if config.Server.Listen != ":9090" || len(config.Pipelines) != 1 {
		t.Errorf("Load gave listen %q and %d pipelines", config.Server.Listen, len(config.Pipelines))
	}
}

func TestLoad_fileThatCannotBeRead(t *testing.T) {
	directory := t.TempDir()
	cases := []struct {
		name string
		path string
	}{
		{"file that does not exist", filepath.Join(directory, "nope.yaml")},
		{"directory", directory},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := Load(tc.path, lookup(nil))
			var rejected *Error
			if !errors.As(err, &rejected) {
				t.Fatalf("Load error = %v, want *Error", err)
			}
			lines := rejected.Lines()
			if len(lines) != 1 || !strings.HasPrefix(lines[0], tc.path+": cannot read the file: ") {
				t.Errorf("lines = %q, want one line that starts with the path and the reason", lines)
			}
			// The path stands once: the error of the file system repeats
			// it, and that copy is dropped.
			if strings.Count(lines[0], tc.path) != 1 {
				t.Errorf("the line names the path more than once: %q", lines[0])
			}
		})
	}
}

// Load opens nothing but the file: the data directory of the config is not
// created.
func TestLoad_dataDirectoryIsNotCreated(t *testing.T) {
	directory := t.TempDir()
	data := filepath.Join(directory, "data")
	path := filepath.Join(directory, "config.yaml")
	if err := os.WriteFile(path, []byte("storage:\n  path: "+data+"\n"), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	config, _, err := Load(path, lookup(nil))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if config.Storage.Path != data {
		t.Errorf("storage.path = %q, want %q", config.Storage.Path, data)
	}
	if _, err := os.Stat(data); !os.IsNotExist(err) {
		t.Errorf("the data directory exists after Load (err = %v)", err)
	}
}

func TestError_Lines(t *testing.T) {
	rejected := &Error{
		Path: "configs/main.yaml",
		Problems: []Problem{
			{Line: 12, Reason: "unknown field server.listn"},
			{Key: "pipelines[1].features[0].window", Reason: "out of range"},
			{Reason: "cannot read the file: permission denied"},
		},
	}
	want := []string{
		"configs/main.yaml:12: unknown field server.listn",
		"configs/main.yaml: pipelines[1].features[0].window: out of range",
		"configs/main.yaml: cannot read the file: permission denied",
	}
	if got := rejected.Lines(); !reflect.DeepEqual(got, want) {
		t.Errorf("Lines() = %q, want %q", got, want)
	}
	if got := rejected.Error(); got != strings.Join(want, "\n") {
		t.Errorf("Error() = %q, want the lines joined", got)
	}
}

// A problem is one line whatever it quotes. A key of the file and a piece of
// an expression may hold a line break or another character that a terminal
// obeys; the line shows it as an escape.
func TestError_Lines_controlCharacters(t *testing.T) {
	cases := []struct {
		name    string
		problem Problem
		want    string
	}{
		{"line break in a reason", Problem{Line: 2, Reason: "unknown field listn\nx"}, "c.yaml:2: unknown field listn\\nx"},
		{"carriage return in a reason", Problem{Line: 2, Reason: "unknown field listn\rx"}, "c.yaml:2: unknown field listn\\rx"},
		{"line break in a key", Problem{Key: "routes[0].event.attrs.amount\nx", Reason: "unknown name f (1:1)"}, "c.yaml: routes[0].event.attrs.amount\\nx: unknown name f (1:1)"},
		{"tab and escape in a reason", Problem{Key: "pipelines[0].when", Reason: "unexpected token\t\x1b[2J"}, "c.yaml: pipelines[0].when: unexpected token\\t\\x1b[2J"},
		{"line separator of Unicode", Problem{Reason: "a\u2028b\u0085c"}, "c.yaml: a\\u2028b\\u0085c"},
		{"text of every day stays", Problem{Key: "pipelines[0].name", Reason: "\"Заказы\" does not match [a-z][a-z0-9_-]{0,62} \\ 100%"}, "c.yaml: pipelines[0].name: \"Заказы\" does not match [a-z][a-z0-9_-]{0,62} \\ 100%"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rejected := &Error{Path: "c.yaml", Problems: []Problem{tc.problem}}
			got := rejected.Lines()
			if len(got) != 1 || got[0] != tc.want {
				t.Errorf("Lines() = %q, want one line %q", got, tc.want)
			}
		})
	}
}
