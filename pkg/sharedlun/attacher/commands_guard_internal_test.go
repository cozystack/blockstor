// SPDX-License-Identifier: Apache-2.0

package attacher

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"strings"
	"testing"
)

// Review r5 MINOR 4: every command that changes a mapping goes through
// a.lvm(), so the pass's deadline never cancels one midway (review r3
// M4). Only detachedLVM itself calls the LVM it wraps.
func TestEveryMappingCommandGoesThroughTheDetachedLVM(t *testing.T) {
	t.Parallel()

	// The commands of vg.LVM that change a mapping: detachedLVM runs
	// each on a detached context.
	mappingCommands := map[string]bool{
		"LVActivate": true, "LVActivateReadOnly": true, "LVDeactivate": true, "LVRefresh": true, "LVKill": true,
	}

	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}

	fset := token.NewFileSet()
	calls := 0

	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}

		file, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}

		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil || receiverIs(fn, "detachedLVM") {
				continue
			}

			ast.Inspect(fn.Body, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}

				sel, ok := call.Fun.(*ast.SelectorExpr)
				if !ok || !mappingCommands[sel.Sel.Name] {
					return true
				}

				calls++

				if inner, ok := sel.X.(*ast.SelectorExpr); ok && inner.Sel.Name == "LVM" {
					t.Errorf("%s: %s runs on the pass's context; call it through a.lvm()", fset.Position(call.Pos()), sel.Sel.Name)
				}

				return true
			})
		}
	}

	// The scan found the calls it guards.
	if calls == 0 {
		t.Fatal("no mapping command found")
	}
}

func receiverIs(fn *ast.FuncDecl, typeName string) bool {
	if fn.Recv == nil || len(fn.Recv.List) == 0 {
		return false
	}

	recv := fn.Recv.List[0].Type
	if star, ok := recv.(*ast.StarExpr); ok {
		recv = star.X
	}

	ident, ok := recv.(*ast.Ident)

	return ok && ident.Name == typeName
}
