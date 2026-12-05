// SPDX-License-Identifier: MIT

package sparkplugb_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
)

// TestReviewQ12_NoGoroutineIdentity (Q12 F-1): the coordinator's ruling for
// policy 1.10 forbids goroutine IDs and stack parsing for self-recognition.
// The test parses every non-test Go file of the module (mqtt5 and interop
// included, generated proto excluded) and reports each call of
// runtime.Stack, each function that parses a "goroutine N" header and each
// call of such a helper. debug.Stack as log text is allowed.
func TestReviewQ12_NoGoroutineIdentity(t *testing.T) {
	var hits []string
	fset := token.NewFileSet()
	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if name := d.Name(); name == "proto" || name == ".git" || name == "testdata" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		f, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return err
		}
		ast.Inspect(f, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.CallExpr:
				switch fn := x.Fun.(type) {
				case *ast.SelectorExpr:
					if id, ok := fn.X.(*ast.Ident); ok && id.Name == "runtime" && fn.Sel.Name == "Stack" {
						hits = append(hits, fset.Position(x.Pos()).String()+": runtime.Stack")
					}
					if id, ok := fn.X.(*ast.Ident); ok && id.Name == "routine" && fn.Sel.Name == "ID" {
						hits = append(hits, fset.Position(x.Pos()).String()+": routine.ID (goroutine ID)")
					}
				case *ast.Ident:
					if fn.Name == "goroutineID" {
						hits = append(hits, fset.Position(x.Pos()).String()+": goroutineID()")
					}
				}
			case *ast.BasicLit:
				if x.Kind == token.STRING && strings.Contains(x.Value, `"goroutine `) {
					hits = append(hits, fset.Position(x.Pos()).String()+": parses the \"goroutine N\" stack header")
				}
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) > 0 {
		t.Errorf("library code recognises goroutines by goroutine ID / stack parsing (%d sites):\n  %s", len(hits), strings.Join(hits, "\n  "))
	}
}

// TestOneStackReader: internal/appframe is the module's one helper that
// reads a stack (runtime.Callers, runtime.CallersFrames, runtime.Caller),
// mqtt5 and interop included, and it reads frames only, never a goroutine's
// identifier.
func TestOneStackReader(t *testing.T) {
	var hits []string
	fset := token.NewFileSet()
	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if name := d.Name(); name == "proto" || name == ".git" || name == "testdata" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		f, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return err
		}
		ast.Inspect(f, func(n ast.Node) bool {
			if sel, ok := n.(*ast.SelectorExpr); ok {
				if id, ok := sel.X.(*ast.Ident); ok && id.Name == "runtime" {
					switch sel.Sel.Name {
					case "Callers", "CallersFrames", "Caller", "Stack":
						hits = append(hits, filepath.ToSlash(path)+": runtime."+sel.Sel.Name)
					}
				}
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range hits {
		if !strings.HasPrefix(h, "internal/appframe/appframe.go: runtime.Callers") {
			t.Errorf("a stack is read outside internal/appframe: %s", h)
		}
	}
	if len(hits) == 0 {
		t.Error("internal/appframe reads no stack: TestOneStackReader no longer looks where it should")
	}
}
