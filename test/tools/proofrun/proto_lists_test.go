package main

import (
	"go/ast"
	"go/constant"
	"go/types"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"golang.org/x/tools/go/packages"
)

const connectImportPath = "github.com/orkstack/orkstack/gen/go/orkstack/v1/orkstackv1connect"

func loadTestPackages(t *testing.T, root string, patterns ...string) []*packages.Package {
	t.Helper()
	cfg := &packages.Config{
		Mode: packages.NeedName | packages.NeedFiles | packages.NeedCompiledGoFiles |
			packages.NeedImports | packages.NeedDeps | packages.NeedTypes |
			packages.NeedSyntax | packages.NeedTypesInfo,
		Dir: root,
	}
	pkgs, err := packages.Load(cfg, patterns...)
	if err != nil {
		t.Fatalf("packages.Load: %v", err)
	}
	for _, p := range pkgs {
		if len(p.Errors) > 0 {
			for _, e := range p.Errors {
				t.Errorf("package %s: %v", p.PkgPath, e)
			}
			t.FailNow()
		}
	}
	return pkgs
}

func serviceClientName(t types.Type) (string, bool) {
	if ptr, ok := t.(*types.Pointer); ok {
		t = ptr.Elem()
	}
	named, ok := t.(*types.Named)
	if !ok || named.Obj().Pkg() == nil || named.Obj().Pkg().Path() != connectImportPath {
		return "", false
	}
	name := named.Obj().Name()
	if !strings.HasSuffix(name, "ServiceClient") {
		return "", false
	}
	return strings.TrimSuffix(name, "Client"), true
}

func collectOrkerRPCs(t *testing.T, pkgs []*packages.Package) []string {
	t.Helper()
	set := map[string]bool{}
	for _, p := range pkgs {
		for _, file := range p.Syntax {
			ast.Inspect(file, func(n ast.Node) bool {
				switch x := n.(type) {
				case *ast.SelectorExpr:
					if obj, ok := p.TypesInfo.Uses[x.Sel].(*types.Const); ok {
						if obj.Pkg() != nil && obj.Pkg().Path() == connectImportPath {
							if v := constant.StringVal(obj.Val()); strings.HasPrefix(v, "/orkstack.v1.") {
								set[v] = true
							}
						}
					}
					if obj, ok := p.TypesInfo.Uses[x.Sel].(*types.Func); ok && obj.Pkg() != nil && obj.Pkg().Path() == connectImportPath {
						if sig, ok := obj.Type().(*types.Signature); ok && sig.Recv() != nil {
							if service, ok := serviceClientName(sig.Recv().Type()); ok {
								set["/orkstack.v1."+service+"/"+obj.Name()] = true
							}
						}
					}
				}
				return true
			})
		}
	}
	out := make([]string, 0, len(set))
	for p := range set {
		out = append(out, p)
	}
	sort.Strings(out)
	return out
}

func TestOrkerRPCs_ListIsComplete(t *testing.T) {
	root := testRepoRoot(t)
	pkgs := loadTestPackages(t, root, "./internal/orker/...", "./cmd/orker")
	got := collectOrkerRPCs(t, pkgs)
	want, err := parseProcedureListFile(filepath.Join(root, "scripts", "orker-rpcs.txt"), "scripts/orker-rpcs.txt")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("scripts/orker-rpcs.txt is stale.\ncomputed:\n%s\nlisted:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	// Any other non-test package of the module that cmd/orker links and cmd/ork
	// does not must not construct a connect client.
	modulePath := strings.TrimSpace(runGoList(t, root, "list", "-m"))
	depsOf := func(pkg string) map[string]bool {
		out := runGoList(t, root, "list", "-deps", "-f", "{{if .Module}}{{if eq .Module.Path \""+modulePath+"\"}}{{.ImportPath}}{{end}}{{end}}", pkg)
		m := map[string]bool{}
		for _, l := range strings.Split(out, "\n") {
			if l = strings.TrimSpace(l); l != "" {
				m[l] = true
			}
		}
		return m
	}
	orkerDeps, orkDeps := depsOf("./cmd/orker"), depsOf("./cmd/ork")
	var extra []string
	for p := range orkerDeps {
		if orkDeps[p] {
			continue
		}
		if strings.HasPrefix(p, modulePath+"/internal/orker") || p == modulePath+"/cmd/orker" {
			continue
		}
		extra = append(extra, "./"+strings.TrimPrefix(p, modulePath+"/"))
	}
	sort.Strings(extra)
	for _, pattern := range extra {
		pkgs := loadTestPackages(t, root, pattern)
		for _, p := range pkgs {
			for _, file := range p.Syntax {
				ast.Inspect(file, func(n ast.Node) bool {
					call, ok := n.(*ast.CallExpr)
					if !ok {
						return true
					}
					sel, ok := call.Fun.(*ast.SelectorExpr)
					if !ok {
						return true
					}
					obj, ok := p.TypesInfo.Uses[sel.Sel].(*types.Func)
					if !ok || obj.Pkg() == nil || obj.Pkg().Path() != connectImportPath {
						return true
					}
					if strings.HasPrefix(obj.Name(), "New") && strings.HasSuffix(obj.Name(), "Client") {
						t.Errorf("%s constructs a connect client %s: the Orker's RPC list must cover it", p.PkgPath, obj.Name())
					}
					return true
				})
			}
		}
	}
}

func runGoList(t *testing.T, root string, args ...string) string {
	t.Helper()
	cmd := exec.Command("go", args...)
	cmd.Dir = root
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go %v: %v: %s", args, err, out)
	}
	return string(out)
}

func TestEngineServedRPCs_ListIsComplete(t *testing.T) {
	root := testRepoRoot(t)
	pkgs := loadTestPackages(t, root, "./internal/api", "./gen/go/orkstack/v1/orkstackv1connect")
	if len(pkgs) != 2 {
		t.Fatalf("loaded %d packages", len(pkgs))
	}
	var apiPkg, connectPkg *packages.Package
	for _, p := range pkgs {
		if strings.HasSuffix(p.PkgPath, "/internal/api") {
			apiPkg = p
		} else {
			connectPkg = p
		}
	}
	if apiPkg == nil || connectPkg == nil {
		t.Fatalf("packages: %v", pkgs)
	}
	connectTypes := connectPkg.Types
	served := map[string]bool{}
	for _, file := range apiPkg.Syntax {
		ast.Inspect(file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			obj, ok := apiPkg.TypesInfo.Uses[sel.Sel].(*types.Func)
			if !ok || obj.Pkg() != connectTypes {
				return true
			}
			name := obj.Name()
			if !strings.HasPrefix(name, "New") || !strings.HasSuffix(name, "ServiceHandler") || len(call.Args) == 0 {
				return true
			}
			service := strings.TrimSuffix(strings.TrimPrefix(name, "New"), "ServiceHandler")
			ifaceObj := connectTypes.Scope().Lookup(service + "ServiceHandler")
			if ifaceObj == nil {
				return true
			}
			iface, ok := ifaceObj.Type().Underlying().(*types.Interface)
			if !ok {
				return true
			}
			argType := apiPkg.TypesInfo.TypeOf(call.Args[0])
			if argType == nil {
				return true
			}
			if ptr, ok := argType.(*types.Pointer); ok {
				argType = ptr.Elem()
			}
			named, ok := argType.(*types.Named)
			if !ok {
				return true
			}
			declPkg := named.Obj().Pkg()
			if declPkg == nil || declPkg.Path() != apiPkg.PkgPath {
				return true
			}
			for i := 0; i < iface.NumMethods(); i++ {
				m := iface.Method(i)
				recvObj, idx, _ := types.LookupFieldOrMethod(argType, true, declPkg, m.Name())
				if recvObj == nil || len(idx) != 1 {
					continue
				}
				if fn, ok := recvObj.(*types.Func); ok {
					if fn.Pkg() != nil && fn.Pkg().Path() == apiPkg.PkgPath {
						served["/orkstack.v1."+service+"Service/"+m.Name()] = true
					}
				}
			}
			return true
		})
	}
	got := make([]string, 0, len(served))
	for p := range served {
		got = append(got, p)
	}
	sort.Strings(got)
	want, err := parseProcedureListFile(filepath.Join(root, "scripts", "engine-served-rpcs.txt"), "scripts/engine-served-rpcs.txt")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("scripts/engine-served-rpcs.txt is stale.\ncomputed (%d):\n%s\nlisted (%d):\n%s", len(got), strings.Join(got, "\n"), len(want), strings.Join(want, "\n"))
	}
}
