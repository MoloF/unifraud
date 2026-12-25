package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// The boundaries of imports and the allowed dependencies of the repository
// are checked here, in the package of the entry point: it depends on the
// whole engine. The check itself is a function over a graph, so that every
// rule is shown to fire on a graph that breaks it, whether or not the
// repository has the packages of the rule yet.

const modulePath = "github.com/MoloF/unifraud"

// goPackage is a package of the import graph as "go list -deps -json" prints
// it.
type goPackage struct {
	ImportPath string
	Imports    []string
	// Standard tells a package of the standard library.
	Standard bool
}

// goModule is a module that go.mod names: the module of the repository
// itself or a module it requires.
type goModule struct {
	Path     string
	Main     bool
	Indirect bool
}

// goModFile is go.mod as "go mod edit -json" prints it.
type goModFile struct {
	Module struct {
		Path string
	}
	Require []struct {
		Path     string
		Indirect bool
	}
}

// The algorithms can be read, checked and moved apart from the engine.
var algorithmPackages = []string{"internal/ml/iforest", "internal/ml/gbdt", "internal/ml/metrics"}

// The core does not know the demo and the API: the API calls the core.
var (
	corePackages  = []string{"internal/engine", "internal/feature", "internal/state", "internal/rule", "internal/model"}
	outerPackages = []string{"internal/gen", "internal/api"}
)

// A module that stands behind one package of the project: the rest of the
// code sees it through the types of that package.
var wrappedModules = []struct {
	module  string
	wrapper string
}{
	{"github.com/dgraph-io/badger", "internal/store"},
	{"github.com/expr-lang/expr", "internal/exprx"},
}

// The modules go.mod may require directly. A module joins the list by a
// decision of the owner, before it joins go.mod.
var allowedModules = []string{
	"github.com/twmb/franz-go",
	"github.com/dgraph-io/badger/v4",
	"github.com/expr-lang/expr",
	"gopkg.in/yaml.v3",
	"github.com/prometheus/client_golang",
}

// franz-go is one repository of several modules, and all of them are
// allowed.
const manyModulesRepository = "github.com/twmb/franz-go"

// checkBoundaries checks an import graph against the rules of the
// repository and returns an error for every import that breaks one. A
// package the graph does not have breaks nothing.
func checkBoundaries(graph map[string]goPackage) []error {
	var violations []error

	for _, name := range algorithmPackages {
		pkg, ok := graph[project(name)]
		if !ok {
			continue
		}
		for _, imported := range pkg.Imports {
			if !graph[imported].Standard {
				violations = append(violations, fmt.Errorf("%s imports %s: an algorithm imports the standard library only", name, imported))
			}
		}
	}

	if pkg, ok := graph[project("internal/event")]; ok {
		for _, imported := range pkg.Imports {
			if inProject(imported) {
				violations = append(violations, fmt.Errorf("internal/event imports %s: event imports nothing from the project", imported))
			}
		}
	}

	for _, name := range corePackages {
		if _, ok := graph[project(name)]; !ok {
			continue
		}
		for _, outer := range outerPackages {
			if chain := dependencyChain(graph, project(name), project(outer)); chain != nil {
				violations = append(violations, fmt.Errorf("%s depends on %s (%s): the core knows neither the demo nor the API", name, outer, strings.Join(chain, " imports ")))
			}
		}
	}

	for path, pkg := range graph {
		if !inProject(path) {
			continue
		}
		for _, imported := range pkg.Imports {
			for _, wrapped := range wrappedModules {
				if inModule(imported, wrapped.module) && path != project(wrapped.wrapper) {
					violations = append(violations, fmt.Errorf("%s imports %s: only %s imports this module", strings.TrimPrefix(path, modulePath+"/"), imported, wrapped.wrapper))
				}
			}
		}
	}

	return violations
}

// checkDependencies checks that every module the main module requires
// directly is an allowed one.
func checkDependencies(modules []goModule) []error {
	var violations []error
	for _, module := range modules {
		if module.Main || module.Indirect {
			continue
		}
		if !isAllowedModule(module.Path) {
			violations = append(violations, fmt.Errorf("go.mod requires %s: the module is not in the table of dependencies", module.Path))
		}
	}
	return violations
}

func isAllowedModule(path string) bool {
	for _, allowed := range allowedModules {
		if path == allowed {
			return true
		}
	}
	return strings.HasPrefix(path, manyModulesRepository+"/")
}

func project(name string) string {
	return modulePath + "/" + name
}

func inProject(path string) bool {
	return path == modulePath || strings.HasPrefix(path, modulePath+"/")
}

// inModule tells whether a package belongs to a module, in any of its major
// versions.
func inModule(path string, module string) bool {
	return path == module || strings.HasPrefix(path, module+"/")
}

// dependencyChain returns the packages that lead from one package to another
// by imports, both included, or nil when the first does not depend on the
// second.
func dependencyChain(graph map[string]goPackage, from string, to string) []string {
	visited := make(map[string]bool)
	var walk func(path string) []string
	walk = func(path string) []string {
		if path == to {
			return []string{strings.TrimPrefix(path, modulePath+"/")}
		}
		if visited[path] {
			return nil
		}
		visited[path] = true
		for _, imported := range graph[path].Imports {
			if chain := walk(imported); chain != nil {
				return append([]string{strings.TrimPrefix(path, modulePath+"/")}, chain...)
			}
		}
		return nil
	}
	return walk(from)
}

// moduleRoot is the root of the module seen from the directory of this
// package, where the test runs.
var moduleRoot = filepath.Join("..", "..")

// touchSources reads the listing of every directory with Go code and the
// state of go.mod and go.sum. "go test" keeps the result of a passed test
// and runs the test again only when something the test itself read has
// changed; what "go list" reads in another process does not count. Without
// this walk a new import in another package could leave a stale "ok".
func touchSources(t *testing.T) {
	t.Helper()
	for _, name := range []string{"go.mod", "go.sum"} {
		if _, err := os.Stat(filepath.Join(moduleRoot, name)); err != nil {
			t.Fatalf("stat %s: %v", name, err)
		}
	}
	for _, name := range []string{"cmd", "internal"} {
		err := filepath.WalkDir(filepath.Join(moduleRoot, name), func(_ string, _ fs.DirEntry, err error) error {
			return err
		})
		if err != nil {
			t.Fatalf("walk %s: %v", name, err)
		}
	}
}

// runGo runs the go command at the root of the module and returns what it
// printed.
func runGo(t *testing.T, args ...string) []byte {
	t.Helper()
	touchSources(t)
	command := exec.Command("go", args...)
	command.Dir = moduleRoot
	var stderr bytes.Buffer
	command.Stderr = &stderr
	output, err := command.Output()
	if err != nil {
		t.Fatalf("go %s: %v\n%s", strings.Join(args, " "), err, stderr.String())
	}
	return output
}

// goList runs "go list" at the root of the module and decodes the stream of
// JSON objects it prints.
func goList[T any](t *testing.T, args ...string) []T {
	t.Helper()
	output := runGo(t, append([]string{"list"}, args...)...)
	var items []T
	decoder := json.NewDecoder(bytes.NewReader(output))
	for {
		var item T
		err := decoder.Decode(&item)
		if errors.Is(err, io.EOF) {
			return items
		}
		if err != nil {
			t.Fatalf("decode the output of go list: %v", err)
		}
		items = append(items, item)
	}
}

func TestCheckBoundaries_repository(t *testing.T) {
	packages := goList[goPackage](t, "-deps", "-json=ImportPath,Imports,Standard", "./...")
	graph := make(map[string]goPackage, len(packages))
	for _, pkg := range packages {
		graph[pkg.ImportPath] = pkg
	}
	// The graph must hold the project itself, or the check checks nothing.
	for _, name := range []string{"cmd/unifraud", "internal/event", "internal/exprx", "internal/config", "internal/store", "internal/feature", "internal/state", "internal/route", "internal/source", "internal/rule", "internal/output", "internal/ml/iforest", "internal/ml/gbdt", "internal/ml/metrics", "internal/model", "internal/engine"} {
		if _, ok := graph[project(name)]; !ok {
			t.Errorf("the graph of go list has no package %s", name)
		}
	}
	for _, violation := range checkBoundaries(graph) {
		t.Error(violation)
	}
}

func TestCheckDependencies_repository(t *testing.T) {
	// "go mod edit" reads go.mod and nothing else. "go list -m all" loads
	// the whole graph of modules, and for the modules that no package of the
	// build needs it goes to the network.
	var file goModFile
	if err := json.Unmarshal(runGo(t, "mod", "edit", "-json"), &file); err != nil {
		t.Fatalf("decode the output of go mod edit: %v", err)
	}
	if file.Module.Path != modulePath {
		t.Errorf("go.mod is of the module %q, want %q", file.Module.Path, modulePath)
	}
	modules := []goModule{{Path: file.Module.Path, Main: true}}
	for _, required := range file.Require {
		modules = append(modules, goModule{Path: required.Path, Indirect: required.Indirect})
	}
	direct := 0
	for _, module := range modules {
		if !module.Main && !module.Indirect {
			direct++
		}
	}
	if direct == 0 {
		t.Error("go.mod names no direct dependency of the module")
	}
	for _, violation := range checkDependencies(modules) {
		t.Error(violation)
	}
}

// graphOf builds a graph out of a list of imports for each package. A name
// that starts with "internal/" or "cmd/" is a package of the project, a name
// with a dot in it is a package of another module, any other name is a
// package of the standard library.
func graphOf(imports map[string][]string) map[string]goPackage {
	full := func(name string) string {
		if strings.HasPrefix(name, "internal/") || strings.HasPrefix(name, "cmd/") {
			return project(name)
		}
		return name
	}
	graph := make(map[string]goPackage)
	add := func(path string) {
		if _, ok := graph[path]; !ok {
			graph[path] = goPackage{ImportPath: path, Standard: !strings.Contains(path, ".")}
		}
	}
	for name, list := range imports {
		path := full(name)
		add(path)
		pkg := graph[path]
		for _, imported := range list {
			add(full(imported))
			pkg.Imports = append(pkg.Imports, full(imported))
		}
		graph[path] = pkg
	}
	return graph
}

func TestCheckBoundaries_violation(t *testing.T) {
	cases := []struct {
		name    string
		imports map[string][]string
		// want are the package and the import the error must name.
		want []string
	}{
		{
			name:    "algorithm imports a package of the project",
			imports: map[string][]string{"internal/ml/iforest": {"math", "internal/event"}},
			want:    []string{"internal/ml/iforest", modulePath + "/internal/event", "standard library"},
		},
		{
			name:    "algorithm imports another algorithm",
			imports: map[string][]string{"internal/ml/gbdt": {"sort", "internal/ml/metrics"}, "internal/ml/metrics": {"math"}},
			want:    []string{"internal/ml/gbdt", modulePath + "/internal/ml/metrics", "standard library"},
		},
		{
			name:    "metrics import a module",
			imports: map[string][]string{"internal/ml/metrics": {"gopkg.in/yaml.v3"}},
			want:    []string{"internal/ml/metrics", "gopkg.in/yaml.v3", "standard library"},
		},
		{
			name:    "event imports a package of the project",
			imports: map[string][]string{"internal/event": {"time", "internal/config"}},
			want:    []string{"internal/event", modulePath + "/internal/config", "nothing from the project"},
		},
		{
			name:    "core imports the API",
			imports: map[string][]string{"internal/engine": {"internal/api"}},
			want:    []string{"internal/engine", "internal/api", "neither the demo nor the API"},
		},
		{
			name:    "core imports the demo",
			imports: map[string][]string{"internal/model": {"internal/gen"}},
			want:    []string{"internal/model", "internal/gen", "neither the demo nor the API"},
		},
		{
			name: "core reaches the API through another package",
			imports: map[string][]string{
				"internal/rule":   {"internal/review"},
				"internal/review": {"internal/api"},
			},
			want: []string{"internal/rule", "internal/api", "internal/rule imports internal/review imports internal/api"},
		},
		{
			name: "feature reaches the demo through two packages",
			imports: map[string][]string{
				"internal/feature": {"internal/state"},
				"internal/state":   {"internal/soak"},
				"internal/soak":    {"internal/gen"},
			},
			want: []string{"internal/feature", "internal/gen", "internal/feature imports internal/state imports internal/soak imports internal/gen"},
		},
		{
			name:    "storage module outside its package",
			imports: map[string][]string{"internal/engine": {"github.com/dgraph-io/badger/v4"}},
			want:    []string{"internal/engine", "github.com/dgraph-io/badger/v4", "only internal/store"},
		},
		{
			name:    "expressions module outside its package",
			imports: map[string][]string{"internal/config": {"github.com/expr-lang/expr"}},
			want:    []string{"internal/config", "github.com/expr-lang/expr", "only internal/exprx"},
		},
		{
			name:    "package of the expressions module outside its package",
			imports: map[string][]string{"cmd/unifraud": {"github.com/expr-lang/expr/vm"}},
			want:    []string{"cmd/unifraud", "github.com/expr-lang/expr/vm", "only internal/exprx"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			violations := checkBoundaries(graphOf(tc.imports))
			if len(violations) == 0 {
				t.Fatal("the check found nothing, want a violation")
			}
			for _, violation := range violations {
				if containsEvery(violation.Error(), tc.want) {
					return
				}
			}
			t.Errorf("no violation names %q: %v", tc.want, violations)
		})
	}
}

func TestCheckBoundaries_allowed(t *testing.T) {
	graph := graphOf(map[string][]string{
		"cmd/unifraud":        {"os", "internal/config", "internal/api", "internal/gen"},
		"internal/config":     {"gopkg.in/yaml.v3", "internal/event", "internal/exprx"},
		"internal/event":      {"time"},
		"internal/exprx":      {"github.com/expr-lang/expr", "github.com/expr-lang/expr/vm", "internal/event"},
		"internal/store":      {"github.com/dgraph-io/badger/v4"},
		"internal/engine":     {"internal/store", "internal/feature", "internal/rule", "internal/model", "internal/event"},
		"internal/feature":    {"internal/state", "internal/exprx"},
		"internal/state":      {"internal/event"},
		"internal/rule":       {"internal/exprx"},
		"internal/model":      {"internal/ml/iforest", "internal/ml/gbdt", "internal/ml/metrics"},
		"internal/ml/iforest": {"math", "math/rand"},
		"internal/ml/gbdt":    {"math", "sort"},
		"internal/ml/metrics": {"sort"},
		"internal/api":        {"net/http", "internal/engine"},
		"internal/gen":        {"github.com/twmb/franz-go/pkg/kgo"},
	})
	for _, violation := range checkBoundaries(graph) {
		t.Error(violation)
	}
}

func TestCheckDependencies_violation(t *testing.T) {
	cases := []struct {
		name    string
		modules []goModule
		want    []string
	}{
		{
			name:    "module outside the table",
			modules: []goModule{{Path: modulePath, Main: true}, {Path: "gopkg.in/yaml.v3"}, {Path: "github.com/stretchr/testify"}},
			want:    []string{"github.com/stretchr/testify"},
		},
		{
			name:    "another major version of an allowed module",
			modules: []goModule{{Path: "github.com/dgraph-io/badger/v3"}},
			want:    []string{"github.com/dgraph-io/badger/v3"},
		},
		{
			name:    "module with the prefix of an allowed one",
			modules: []goModule{{Path: "github.com/expr-lang/expr-extra"}},
			want:    []string{"github.com/expr-lang/expr-extra"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			violations := checkDependencies(tc.modules)
			if len(violations) != len(tc.want) {
				t.Fatalf("the check found %d violations, want %d: %v", len(violations), len(tc.want), violations)
			}
			for i, module := range tc.want {
				if !strings.Contains(violations[i].Error(), module) {
					t.Errorf("violation %q does not name %s", violations[i], module)
				}
			}
		})
	}
}

func TestCheckDependencies_allowed(t *testing.T) {
	modules := []goModule{
		{Path: modulePath, Main: true},
		{Path: "github.com/twmb/franz-go"},
		{Path: "github.com/twmb/franz-go/pkg/kmsg"},
		{Path: "github.com/dgraph-io/badger/v4"},
		{Path: "github.com/expr-lang/expr"},
		{Path: "gopkg.in/yaml.v3"},
		{Path: "github.com/prometheus/client_golang"},
		// What comes with an allowed module is not a direct dependency.
		{Path: "gopkg.in/check.v1", Indirect: true},
	}
	for _, violation := range checkDependencies(modules) {
		t.Error(violation)
	}
}

func containsEvery(text string, parts []string) bool {
	for _, part := range parts {
		if !strings.Contains(text, part) {
			return false
		}
	}
	return true
}
