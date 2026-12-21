package engine

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"go.temporal.io/sdk/activity"
)

// namesRegistrar records the names it is asked to register.
type namesRegistrar struct{ names []string }

func (r *namesRegistrar) RegisterActivityWithOptions(_ any, o activity.RegisterOptions) {
	r.names = append(r.names, o.Name)
}

// fullRunActivities is a RunActivities with every part, over nothing.
func fullRunActivities() RunActivities {
	return RunActivities{
		Snapshots: NewSnapshotActivities(nil), Each: NewEachActivities(nil), Resume: NewResumeActivities(nil, nil),
		Compose: NewComposeActivities(nil), Claims: NewArtifactClaimActivities(nil, nil),
		ValueRecords: NewValueRecordActivities(nil), Resolutions: NewResolutionReadActivities(nil),
	}
}

// TestRegisterRunActivities_EveryLocalActivityWorkflowCodeCalls: every
// local activity the engine's workflow code calls by name is registered by
// RegisterRunActivities or by the Register function of the workflow that
// calls it, so no worker built through them, cmd/ork's or a test's, lacks
// one. A local activity that is not would fail only the run that first
// reaches it.
func TestRegisterRunActivities_EveryLocalActivityWorkflowCodeCalls(t *testing.T) {
	r := &namesRegistrar{}
	if err := RegisterRunActivities(r, fullRunActivities()); err != nil {
		t.Fatal(err)
	}
	RegisterGateActivities(r, &GateActivities{})
	RegisterCensusActivities(r, &CensusActivities{})
	RegisterSourceActivities(r, &SourceWorker{})
	RegisterForceCancelActivities(r, &ForceCancelActivities{})
	RegisterClaimActivities(r, nil)
	// A fire's preparation is the API's submit (api.ScheduleActivities),
	// which this package cannot build; cmd/ork registers it beside them.
	registeredElsewhere := []string{ActivityPrepareScheduledRun}

	consts, calls := localActivityNames(t)
	for _, call := range calls {
		name, ok := consts[call.ident]
		switch {
		case !ok:
			t.Errorf("%s calls a local activity by %s, not by a constant this test can read", call.site, call.ident)
		case !slices.Contains(r.names, name) && !slices.Contains(registeredElsewhere, name):
			t.Errorf("%s calls the local activity %q, which no Register function registers", call.site, name)
		}
	}
	if len(calls) < 15 {
		t.Fatalf("found %d local activity calls; the scan is broken", len(calls))
	}
}

// A RunActivities missing a part is refused, naming it, so no worker is
// built without it.
func TestRegisterRunActivities_RefusesAMissingPart(t *testing.T) {
	a := fullRunActivities()
	a.Resume = nil
	if err := RegisterRunActivities(&namesRegistrar{}, a); err == nil || !strings.Contains(err.Error(), "Resume") {
		t.Fatalf("= %v, want a refusal naming Resume", err)
	}
}

type localCall struct{ site, ident string }

// localActivityNames reads this package's string constants and the activity
// of every workflow.ExecuteLocalActivity call. Where a call names it by a
// parameter of the function around it (a wrapper: a run's render, a force
// cancel's step, a source's local), the names are the Activity constants
// every call of that wrapper passes.
func localActivityNames(t *testing.T) (map[string]string, []localCall) {
	t.Helper()
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	consts := map[string]string{}
	var calls []localCall
	wrappers := map[string]string{} // wrapper name -> a site that uses it
	var parsed []*ast.File
	fset := token.NewFileSet()
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, f, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		parsed = append(parsed, file)
		for _, decl := range file.Decls {
			switch d := decl.(type) {
			case *ast.GenDecl:
				for _, spec := range d.Specs {
					vs, ok := spec.(*ast.ValueSpec)
					if !ok {
						continue
					}
					for i, name := range vs.Names {
						if i < len(vs.Values) {
							if lit, ok := vs.Values[i].(*ast.BasicLit); ok && lit.Kind == token.STRING {
								if v, err := strconv.Unquote(lit.Value); err == nil {
									consts[name.Name] = v
								}
							}
						}
					}
				}
			case *ast.FuncDecl:
				if d.Body == nil {
					continue
				}
				scanLocal(fset, d.Name.Name, d.Type.Params, d.Body, &calls, wrappers)
			}
		}
	}
	// Every call of a wrapper: its Activity constants are the names.
	for _, file := range parsed {
		ast.Inspect(file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			var callee string
			switch fun := call.Fun.(type) {
			case *ast.Ident:
				callee = fun.Name
			case *ast.SelectorExpr:
				callee = fun.Sel.Name
			}
			if _, ok := wrappers[callee]; !ok {
				return true
			}
			for _, a := range call.Args {
				if id, ok := a.(*ast.Ident); ok && strings.HasPrefix(id.Name, "Activity") {
					calls = append(calls, localCall{site: fset.Position(call.Pos()).String(), ident: id.Name})
				}
			}
			return true
		})
	}
	return consts, calls
}

// scanLocal records the ExecuteLocalActivity calls of one function body,
// named name with params; a closure assigned to a name is a function of its
// own. A call whose activity is a parameter makes its function a wrapper.
func scanLocal(fset *token.FileSet, name string, params *ast.FieldList, body ast.Node, calls *[]localCall, wrappers map[string]string) {
	isParam := func(id string) bool {
		for _, f := range params.List {
			for _, n := range f.Names {
				if n.Name == id {
					return true
				}
			}
		}
		return false
	}
	ast.Inspect(body, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.AssignStmt:
			if len(n.Lhs) == 1 && len(n.Rhs) == 1 {
				if lit, ok := n.Rhs[0].(*ast.FuncLit); ok {
					if id, ok := n.Lhs[0].(*ast.Ident); ok {
						scanLocal(fset, id.Name, lit.Type.Params, lit.Body, calls, wrappers)
						return false
					}
				}
			}
		case *ast.CallExpr:
			sel, ok := n.Fun.(*ast.SelectorExpr)
			if !ok || sel.Sel.Name != "ExecuteLocalActivity" || len(n.Args) < 2 {
				return true
			}
			if pkg, ok := sel.X.(*ast.Ident); !ok || pkg.Name != "workflow" {
				return true
			}
			site := fset.Position(n.Pos()).String()
			id, ok := n.Args[1].(*ast.Ident)
			switch {
			case ok && isParam(id.Name):
				wrappers[name] = site
			case ok:
				*calls = append(*calls, localCall{site: site, ident: id.Name})
			default:
				*calls = append(*calls, localCall{site: site, ident: "?"})
			}
		}
		return true
	})
}
