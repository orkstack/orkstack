package api

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"strings"
	"testing"
)

// TestTaskRows_EveryReadGoesThroughTheAccessor walks internal/api's non-test
// Go source for GetTaskRuns and .TaskRuns selectors and fails on any outside
// the accessor or the reasoned allow-list: display-only enrichers, bodies that
// never carry read_losses (archive bodies and resume's closed base run), and
// an assignment (not a read). A new read of a live run's task rows must go
// through taskRowsOf so its door applies its own rule.
func TestTaskRows_EveryReadGoesThroughTheAccessor(t *testing.T) {
	// allow maps a file to the functions whose reads are allowed, or "*" for
	// every function of a display-only enricher.
	allow := map[string]map[string]bool{
		"task_rows.go":       {"taskRowsOf": true},
		"run_follows.go":     {"*": true},
		"timing.go":          {"*": true},
		"concurrency.go":     {"applyTaskQueued": true, "applyChildQueued": true},
		"webhooks.go":        {"taskAttempt": true},
		"usage.go":           {"bodyFacts": true},
		"stats_flakes.go":    {"flakeBodyOf": true},
		"evidence.go":        {"build": true},
		"resume_response.go": {"resumePreview": true},
		"resume_plan.go":     {"resumeChildren": true},
		"resume_stopping.go": {"refuseOpenChildren": true},
		"resume_children.go": {"resumeChildRecords": true},
	}
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		fset := token.NewFileSet()
		file, err := parser.ParseFile(fset, name, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		allowed := allow[name]
		reads := func(node ast.Node, fn string) {
			assigned := assignTargets(node)
			ast.Inspect(node, func(n ast.Node) bool {
				sel, ok := n.(*ast.SelectorExpr)
				if !ok || (sel.Sel.Name != "GetTaskRuns" && sel.Sel.Name != "TaskRuns") {
					return true
				}
				if sel.Sel.Name == "TaskRuns" && assigned[sel] {
					return true
				}
				t.Errorf("%s:%d (%s) reads a run's task rows outside taskRowsOf and the allow-list",
					name, fset.Position(sel.Pos()).Line, fn)
				return true
			})
		}
		for _, d := range file.Decls {
			if fn, ok := d.(*ast.FuncDecl); ok && fn.Body != nil {
				if allowed["*"] || allowed[fn.Name.Name] {
					continue
				}
				reads(fn.Body, fn.Name.Name)
				continue
			}
			reads(d, "<package>")
		}
	}
}

// assignTargets are every selector on the left side of an assignment or in a
// variable spec's names: an assignment such as `shallow.TaskRuns = nil` is not
// a read.
func assignTargets(node ast.Node) map[*ast.SelectorExpr]bool {
	out := map[*ast.SelectorExpr]bool{}
	mark := func(e ast.Expr) {
		if sel, ok := e.(*ast.SelectorExpr); ok {
			out[sel] = true
		}
	}
	ast.Inspect(node, func(n ast.Node) bool {
		switch s := n.(type) {
		case *ast.AssignStmt:
			for _, lhs := range s.Lhs {
				mark(lhs)
			}
		case *ast.ValueSpec:
			for _, lhs := range s.Names {
				mark(lhs)
			}
		}
		return true
	})
	return out
}
