package internal_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

const module = "github.com/Tsubaki-01/EvoHelix/"

var allowed = map[string][]string{
	// Layer 0
	"protocol": {"model"},
	"platform": {},
	"storage":  {"platform"},
	"bus":      {},
	"model":    {"platform"},

	// Layer 1
	"configcenter": {"protocol", "platform"},
	"collector":    {"bus", "platform", "protocol"},
	"gateway":      {"protocol", "platform", "collector", "configcenter"},
	"inference":    {"protocol", "platform", "bus", "model"},
	"proxy":        {"protocol", "platform", "storage"},
	"sandbox":      {"protocol", "platform"},
	"workflow":     {"protocol", "platform"},

	// Layer 2
	"release": {"protocol", "platform", "configcenter", "storage"},

	// Layer 3
	"benchmark": {"protocol", "platform", "storage", "bus", "model", "proxy", "collector"},
	"eval":      {"protocol", "platform", "storage", "bus", "model", "configcenter", "proxy", "workflow", "sandbox", "runner"},
	"evolution": {"protocol", "platform", "storage", "model", "proxy", "collector", "eval"},
	"runner":    {"protocol", "platform", "model"},
}

var commandDeny = map[string][]string{
	"cmd/gateway":            {"inference", "model", "eval", "release", "workflow", "sandbox", "proxy", "runner"},
	"cmd/inference-proxy":    {"eval", "release", "workflow", "sandbox", "proxy", "gateway", "collector", "configcenter", "runner"},
	"cmd/release-controller": {"evolution", "model", "proxy", "sandbox", "eval", "workflow", "benchmark", "gateway", "collector", "inference", "runner"},
	"cmd/trace-ingester":     {"model", "inference", "eval", "release", "evolution", "workflow", "sandbox", "proxy", "runner"},
	"cmd/scheduler":          {"evolution", "release", "gateway", "collector", "runner"},
	"cmd/evolution-worker":   {"release", "workflow", "configcenter", "gateway", "sandbox", "inference"},
}

func isBenchmark(from string) bool {
	return from == "internal/benchmark" || from == "cmd/benchmark-service"
}

func canImport(from, path string) bool {
	if isBenchmark(from) || from == "internal/evolution" || from == "cmd/evolution-worker" || from == "cmd/inference-proxy" || from == "cmd/trace-ingester" {
		if strings.HasPrefix(path, "github.com/jackc/pgx") || strings.HasPrefix(path, "go.etcd.io/etcd") {
			return false
		}
	}
	local, ok := strings.CutPrefix(path, module)
	if !ok {
		return true
	}
	dep, internal := strings.CutPrefix(local, "internal/")
	switch {
	case strings.HasPrefix(from, "internal/"):
		return internal && slices.Contains(allowed[strings.TrimPrefix(from, "internal/")], dep)
	case strings.HasPrefix(from, "test/fakes"):
		return internal && slices.Contains([]string{"protocol", "platform", "model", "runner"}, dep)
	default:
		name, _, _ := strings.Cut(dep, "/")
		return !internal || !slices.Contains(commandDeny[from], name)
	}
}

func TestArchitectureLayerBoundaries(t *testing.T) {
	fset := token.NewFileSet()
	for _, root := range []string{"internal", "cmd", "test/fakes"} {
		err := filepath.WalkDir(filepath.Join("..", root), func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			rel := strings.TrimPrefix(filepath.ToSlash(path), "../")
			if d.IsDir() {
				if root == "internal" && rel != root {
					if _, known := allowed[strings.TrimPrefix(rel, "internal/")]; !known {
						t.Errorf("unclassified internal package %s", rel)
						return filepath.SkipDir
					}
				}
				return nil
			}
			if !strings.HasSuffix(rel, ".go") || strings.HasSuffix(rel, "_test.go") {
				return nil
			}
			from := filepath.ToSlash(filepath.Dir(rel))
			if from == "internal" {
				t.Errorf("unclassified production file %s", rel)
			}
			mode := parser.ImportsOnly
			if isBenchmark(from) {
				mode = 0
			}
			f, err := parser.ParseFile(fset, path, nil, mode)
			if err != nil {
				return err
			}
			var storageName string
			for _, spec := range f.Imports {
				dep, err := strconv.Unquote(spec.Path.Value)
				if err != nil {
					return err
				}
				if !canImport(from, dep) {
					t.Errorf("%s:%d: %s must not import %s", rel, fset.Position(spec.Pos()).Line, from, dep)
				}
				if isBenchmark(from) && dep == module+"internal/storage" {
					storageName = "storage"
					if spec.Name != nil {
						storageName = spec.Name.Name
					}
				}
			}
			if storageName != "" {
				ast.Inspect(f, func(n ast.Node) bool {
					var name string
					switch x := n.(type) {
					case *ast.SelectorExpr:
						if pkg, ok := x.X.(*ast.Ident); ok && pkg.Name == storageName {
							name = x.Sel.Name
						}
					case *ast.Ident:
						if storageName == "." {
							name = x.Name
						}
					}
					if name == "OpenPostgres" || name == "OpenEtcd" {
						t.Errorf("%s:%d: %s must not use storage.%s", rel, fset.Position(n.Pos()).Line, from, name)
					}
					return true
				})
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}
