// Package naming_test checks identifiers in all project Go files, including
// integration tests that are normally excluded by build constraints.
package naming_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// Keep the vocabulary explicit so two adjectives or two verbs cannot pass
// just because the identifier contains a capital letter.
var verbs = strings.Fields(`
 add apply begin build capture check clear close collect commit complete connect consume convert count create
 decode delete discard encode ensure execute expand expect fetch find flush format fuzz get handle
 has insert is list load map matches merge open parse process project publish read receive refresh register
 release remove reset resolve retry return run save send set split start stop store submit test update
 validate wait write
`)

var nouns = strings.Fields(`
 aggregate aggregates application architecture batch batches block cache buffer bytes capture ci cli
 column columns command commit config configuration connection connections connector connectors
 data database decoder delivery domain dsn encoder endpoint error errors event events example examples failure field fields
 file files fixture format frame frames handler header headers help history id ids insert inserts keepalive key keys
 limits links list logger logs lsn mapping mappings message messages metadata name names order
 outbox payload position producer progress publication publications record records registry relation reply result results row rows
 schema session sessions sink slot slots sql state status stream table test tests timestamp topic
 transaction transactions tuple validation value values version wal word words writer
`)

var (
	acronymBoundary = regexp.MustCompile(`([A-Z])([A-Z][a-z])`)
	wordBoundary    = regexp.MustCompile(`([a-z0-9])([A-Z])`)
)

func splitWords(name string) []string {
	spaced := acronymBoundary.ReplaceAllString(name, "$1 $2")
	spaced = wordBoundary.ReplaceAllString(spaced, "$1 $2")
	return strings.Fields(strings.ToLower(spaced))
}

func checkName(name string) string {
	words := splitWords(name)
	switch {
	case len(words) < 2:
		return "use at least two words"
	case !slices.Contains(verbs, words[0]):
		return "start with a recognized verb"
	}
	for _, word := range words[1:] {
		if slices.Contains(nouns, word) {
			return ""
		}
	}
	return "include a recognized noun after the verb"
}

func collectNames(file *ast.File) []*ast.Ident {
	var names []*ast.Ident
	ast.Inspect(file, func(node ast.Node) bool {
		switch n := node.(type) {
		case *ast.FuncDecl:
			if n.Recv == nil && (n.Name.Name == "init" || (file.Name.Name == "main" && n.Name.Name == "main")) {
				return true
			}
			names = append(names, n.Name)
		case *ast.InterfaceType:
			for _, method := range n.Methods.List {
				names = append(names, method.Names...)
			}
		case *ast.AssignStmt:
			for i, v := range n.Rhs {
				if _, ok := v.(*ast.FuncLit); ok {
					if id, ok := n.Lhs[i].(*ast.Ident); ok {
						names = append(names, id)
					}
				}
			}
		case *ast.ValueSpec:
			for i, v := range n.Values {
				if _, ok := v.(*ast.FuncLit); ok {
					names = append(names, n.Names[i])
				}
			}
		}
		return true
	})
	return names
}

func TestFunctionNames(t *testing.T) {
	files := token.NewFileSet()
	for _, root := range []string{"cmd", "internal", "tests"} {
		err := filepath.WalkDir(filepath.Join("../..", root), func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() || !strings.HasSuffix(path, ".go") {
				return nil
			}
			file, err := parser.ParseFile(files, path, nil, parser.SkipObjectResolution)
			if err != nil {
				return err
			}
			for _, id := range collectNames(file) {
				if problem := checkName(id.Name); problem != "" {
					t.Errorf("%s: %s: %s (see CONTRIBUTING.md)", files.Position(id.Pos()), id.Name, problem)
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestNameRules(t *testing.T) {
	for _, name := range []string{"captureHistory", "registerSchema", "ValidateFormat", "MatchesTopic", "OpenRegistry", "ValidateEndpoint", "ResolveWriter", "TestRegistryCache", "SubmitTransaction", "WaitForDelivery", "ResolveEncoder", "OpenProducer", "completeEvent", "collectResult", "FlushEvents", "CloseSink", "ReadSlotPosition", "parseWALFrame", "getDSN", "runCLI", "TestCapture", "validateEvent"} {
		if problem := checkName(name); problem != "" {
			t.Errorf("%s: %s", name, problem)
		}
	}
	for _, name := range []string{"Read", "event", "SQL", "SlotPosition", "validPayload", "ReadFast", "ReadWrite", "GetIDLE"} {
		if checkName(name) == "" {
			t.Errorf("accepted %s", name)
		}
	}
}

func TestNameCollection(t *testing.T) {
	file, err := parser.ParseFile(token.NewFileSet(), "sample.go", `package main
 func main(){}
 func init(){}
 type Source interface { Read() }
 func (SourceType) Close(){}
 var run = func(){}
 func helper(){local := func(){}; _ = local}
 `, parser.SkipObjectResolution)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, id := range collectNames(file) {
		got = append(got, id.Name)
	}
	if !slices.Equal(got, []string{"Read", "Close", "run", "helper", "local"}) {
		t.Fatal(got)
	}
}
