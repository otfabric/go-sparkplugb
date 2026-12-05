// SPDX-License-Identifier: MIT

package app

import (
	"context"
	"sync"
)

// The tests deliver a message and look at what its callbacks did: the
// mock transport waits for the delivery worker of the runtimes that use it
// once the handler returned, as the transport's goroutine used to wait for
// the callbacks themselves.
func init() {
	testNew = func(a *Application) {
		if s, ok := a.transport.(interface{ AddSettle(func()) }); ok {
			s.AddSettle(a.settle)
		}
		made.Lock()
		made.runtimes = append(made.runtimes, a)
		made.Unlock()
	}
}

// made are the runtimes the tests made, for closeConnected.
var made struct {
	sync.Mutex
	runtimes []*Application
}

// closeConnected closes the runtimes the tests left with a connection,
// which keep their delivery worker as they keep their connection: the leak
// check after the tests (TestMain) then finds any goroutine a runtime kept
// once it was disconnected or closed.
func closeConnected() {
	made.Lock()
	defer made.Unlock()
	for _, a := range made.runtimes {
		if s := a.State(); s != Disconnected && s != Closed {
			_ = a.Close(context.Background())
		}
	}
	made.runtimes = nil
}

// settle waits until the lanes of a have applied their messages
// (admission.go) and its delivery worker has delivered what is queued.
func (a *Application) settle() {
	a.waitLanes()
	a.worker.WaitIdle()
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

// settleAll waits for the delivery workers of the runtimes on m.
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
