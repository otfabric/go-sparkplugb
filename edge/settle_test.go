// SPDX-License-Identifier: MIT

package edge

import (
	"context"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/otfabric/go-sparkplugb/internal/deliver"
)

// The tests deliver a message and look at what its callbacks did: the
// test transports wait for the delivery worker of the nodes that use them
// once the handler returned, as the transport's goroutine used to wait for
// the callbacks themselves.
func init() {
	testNew = func(n *Node) {
		if s, ok := n.transport.(interface{ AddSettle(func()) }); ok {
			s.AddSettle(n.settle)
		}
		made.Lock()
		made.runtimes = append(made.runtimes, madeRuntime{n, madeBy()})
		made.Unlock()
	}
}

// made are the runtimes the tests made, each with the test that made it,
// for leftConnected.
var made struct {
	sync.Mutex
	runtimes []madeRuntime
}

type madeRuntime struct {
	n  *Node
	by string
}

// madeBy returns the test function that is making a runtime, found among
// the functions on the stack of the call: test diagnostics only (library
// code reads no stack but internal/appframe, TestOneStackReader).
func madeBy() string {
	pc := make([]uintptr, 64)
	frames := runtime.CallersFrames(pc[:runtime.Callers(2, pc)])
	for {
		f, more := frames.Next()
		name := f.Function[strings.LastIndex(f.Function, "/")+1:]
		if i := strings.Index(name, ".Test"); i >= 0 {
			return name[i+1:]
		}
		if i := strings.Index(name, ".Fuzz"); i >= 0 {
			return name[i+1:]
		}
		if !more {
			return "(no test function on the stack)"
		}
	}
}

// closeAtEnd closes n when the test ends, after its subtests, so that it
// keeps no connection and no goroutine into the tests after it
// (leftConnected). Close is safe to call more than once: a test may close
// or disconnect n itself before.
func closeAtEnd(t testing.TB, n *Node) {
	t.Helper()
	t.Cleanup(func() {
		if err := n.Close(context.Background()); err != nil {
			t.Errorf("Close at the end of the test: %v", err)
		}
	})
}

// leftConnected returns the tests that left a runtime they made neither
// disconnected nor closed once they ended, sorted, and closes those
// runtimes. A test closes what it makes, in t.Cleanup, so that no runtime
// keeps its connection and goroutines into the tests after it; TestMain
// fails when one did not, and the goroutine check that follows then looks
// only for goroutines a disconnected or closed runtime kept.
func leftConnected() []string {
	made.Lock()
	defer made.Unlock()
	var left []string
	for _, r := range made.runtimes {
		if s := r.n.State(); s != Disconnected && s != Closed {
			left = append(left, r.by+" ("+s.String()+")")
			_ = r.n.Close(context.Background())
		}
	}
	made.runtimes = nil
	slices.Sort(left)
	return slices.Compact(left)
}

// settle waits until the command lane and the delivery workers of n have
// delivered what is queued.
func (n *Node) settle() {
	n.waitLane()
	deliver.WaitAllIdle(n.worker, n.facts)
}

// ownWork returns the number of goroutines of n's own at work, once the
// delivery worker delivered what is queued: those of its group but the
// worker's, which a connected node keeps waiting.
func (n *Node) ownWork() int {
	n.settle()
	// Read together: the worker can start between a count of the group and
	// a look at the worker, which would leave a goroutine uncounted.
	return n.worker.Besides(func() int { return n.facts.Besides(n.owned.Len) })
}

func (m *mockTransport) AddSettle(f func()) {
	m.mu.Lock()
	m.settles = append(m.settles, f)
	m.mu.Unlock()
}

// unsettle makes the deliveries of m return once the handler returned, as
// the transport's goroutine does: for the tests of a callback that blocks.
func (m *mockTransport) unsettle() {
	m.mu.Lock()
	m.unsettled = true
	m.mu.Unlock()
}

// settleAll waits for the delivery workers of the nodes on m.
func (m *mockTransport) settleAll() {
	m.mu.Lock()
	var buf [2]func()
	fs := append(buf[:0], m.settles...)
	if m.unsettled {
		fs = nil
	}
	m.mu.Unlock()
	for _, f := range fs {
		f()
	}
}
