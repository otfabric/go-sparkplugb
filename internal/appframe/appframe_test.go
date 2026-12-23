// SPDX-License-Identifier: MIT

package appframe

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"strings"
	"testing"
)

// deep calls f under n more frames.
func deep(n int, f func()) {
	if n == 0 {
		f()
		return
	}
	deep(n-1, f)
}

// On is true within Call, at any depth, and false elsewhere: on the
// caller of Call before and after it, on another goroutine, and on a
// goroutine that the code Call called started (a false negative: the
// asking code then waits within its bound).
func TestOn(t *testing.T) {
	if On() {
		t.Fatal("On outside Call")
	}
	var in, inDeep bool
	Call(func() { in = On() })
	Call(func() { deep(2000, func() { inDeep = On() }) })
	if !in || !inDeep {
		t.Errorf("On within Call = %v, at 2000 frames' depth = %v; want true, true", in, inDeep)
	}
	deep(500, func() { Call(func() { in = On() }) })
	if !in {
		t.Error("On within Call called 500 frames deep = false")
	}
	if On() {
		t.Error("On after Call returned")
	}
	var fact, call bool
	CallFact(func() { fact, call = OnFact(), On() })
	if !fact || call {
		t.Errorf("within CallFact: OnFact %v, On %v; want true, false", fact, call)
	}
	Call(func() { fact = OnFact() })
	if fact || OnFact() {
		t.Error("OnFact outside CallFact")
	}
	other := make(chan bool)
	Call(func() { go func() { other <- On() }() })
	if <-other {
		t.Error("On on a goroutine started within Call")
	}
}

// TestCallNotInlined pins the frame On looks for: Call carries
// //go:noinline, and On finds it when the compiler inlines nothing
// (-gcflags=all=-l, in a child go test) as well as with its default
// inlining (TestOn).
func TestCallNotInlined(t *testing.T) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "appframe.go", nil, parser.ParseComments)
	if err != nil {
		t.Fatal(err)
	}
	found := 0
	for _, d := range f.Decls {
		fd, ok := d.(*ast.FuncDecl)
		if !ok || fd.Name.Name != "Call" && fd.Name.Name != "CallFact" || fd.Recv != nil {
			continue
		}
		found++
		if fd.Doc == nil || !hasDirective(fd.Doc, "//go:noinline") {
			t.Errorf("%s has no //go:noinline directive", fd.Name.Name)
		}
	}
	if found != 2 {
		t.Fatal("no func Call or CallFact in appframe.go")
	}
	if os.Getenv("APPFRAME_CHILD") != "" || testing.Short() {
		return
	}
	cmd := exec.Command("go", "test", "-count=1", "-gcflags=all=-l", "-run", "^TestOn$", ".")
	cmd.Env = append(os.Environ(), "APPFRAME_CHILD=1")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Errorf("TestOn without inlining: %v\n%s", err, out)
	}
}

func hasDirective(g *ast.CommentGroup, d string) bool {
	for _, c := range g.List {
		if strings.TrimSpace(c.Text) == d {
			return true
		}
	}
	return false
}
