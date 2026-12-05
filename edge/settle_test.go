// SPDX-License-Identifier: MIT

package edge

import (
	"context"
	"sync"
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
		made.runtimes = append(made.runtimes, n)
		made.Unlock()
	}
}

// made are the runtimes the tests made, for closeConnected.
var made struct {
	sync.Mutex
	runtimes []*Node
}

// closeConnected closes the runtimes the tests left with a connection,
// which keep their delivery worker as they keep their connection: the leak
// check after the tests (TestMain) then finds any goroutine a runtime kept
// once it was disconnected or closed.
func closeConnected() {
	made.Lock()
	defer made.Unlock()
	for _, n := range made.runtimes {
		if s := n.State(); s != Disconnected && s != Closed {
			_ = n.Close(context.Background())
		}
	}
	made.runtimes = nil
}

// settle waits until the command lane and the delivery worker of n have
// delivered what is queued.
func (n *Node) settle() {
	n.waitLane()
	n.worker.WaitIdle()
}

// ownWork returns the number of goroutines of n's own at work, once the
// delivery worker delivered what is queued: those of its group but the
// worker's, which a connected node keeps waiting.
func (n *Node) ownWork() int {
	n.settle()
	// Read together: the worker can start between a count of the group and
	// a look at the worker, which would leave a goroutine uncounted.
	return n.worker.Besides(n.owned.Len)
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
