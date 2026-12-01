// SPDX-License-Identifier: MIT

// Package generation keeps the connections of a runtime of this module
// apart. Each Connect starts a generation, numbered by the runtime. The work
// a generation does on the transport is recorded: its Connect and
// Subscribes, its publishes, and the NDEATH or STATE death and the
// Disconnect that retire it. The next generation takes the transport only
// once the earlier ones have let go of it (WaitBefore), so that a late
// Disconnect, publish or Subscribe of generation N never reaches the
// connection of generation N+1.
//
// The work of a generation on the transport may call the application's
// code on the same goroutine: a transport may deliver a message, or report
// a lost connection, within Subscribe or Disconnect, and the runtime then
// runs its callbacks, which may call Connect. WaitBefore does not wait for
// work on the goroutine it is called on, which goes on once the callback
// returns, as routine.Group.Wait does not wait for its caller's goroutine.
// Publishes (Add, Done) are counted without their goroutine, which costs
// nothing on the path of a publish: a Connect called on a goroutine that is
// in the middle of a publish waits for that publish, for as long as its
// context allows.
package generation

import (
	"context"
	"sync"

	"github.com/otfabric/go-sparkplugb/internal/routine"
)

// Tracker records the work of the generations on a transport. Its zero
// value is ready to use.
type Tracker struct {
	mu       sync.Mutex
	work     map[*Work]struct{}
	inflight int           // publishes under way (Add, Done)
	wake     chan struct{} // closed at the next change, when someone waits
}

// Work is work of a generation on the transport, from Begin to End.
type Work struct {
	t   *Tracker
	gen uint64
	g   uint64 // the goroutine that does it, 0 when unknown
}

// Begin records work of generation gen on the transport, done on the
// calling goroutine.
func (t *Tracker) Begin(gen uint64) *Work {
	w := &Work{t: t, gen: gen, g: routine.ID()}
	t.mu.Lock()
	if t.work == nil {
		t.work = make(map[*Work]struct{})
	}
	t.work[w] = struct{}{}
	t.mu.Unlock()
	return w
}

// End ends the work. Calling it again does nothing.
func (w *Work) End() {
	t := w.t
	t.mu.Lock()
	delete(t.work, w)
	t.changed()
	t.mu.Unlock()
}

// Add records a publish under way. Done ends it.
func (t *Tracker) Add() {
	t.mu.Lock()
	t.inflight++
	t.mu.Unlock()
}

// Done ends a publish that Add recorded.
func (t *Tracker) Done() {
	t.mu.Lock()
	t.inflight--
	t.changed()
	t.mu.Unlock()
}

// Kick wakes the waiters of Changed: the runtime calls it when its state
// changes.
func (t *Tracker) Kick() {
	t.mu.Lock()
	t.changed()
	t.mu.Unlock()
}

// changed closes the channel of the waiters, if any. Called with t.mu held.
func (t *Tracker) changed() {
	if t.wake != nil {
		close(t.wake)
		t.wake = nil
	}
}

// Changed returns a channel that is closed at the next End, Done or Kick.
// Take it before checking the condition waited for, so that no change
// between the check and the wait is missed.
func (t *Tracker) Changed() <-chan struct{} {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.wake == nil {
		t.wake = make(chan struct{})
	}
	return t.wake
}

// Idle reports that no generation has work on the transport.
func (t *Tracker) Idle() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.work) == 0 && t.inflight == 0
}

// busyBefore reports whether a generation before gen has work on the
// transport, other than on goroutine self, or a publish is under way.
func (t *Tracker) busyBefore(gen, self uint64) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.inflight > 0 {
		return true
	}
	for w := range t.work {
		if w.gen < gen && (self == 0 || w.g != self) {
			return true
		}
	}
	return false
}

// WaitBefore returns nil once no generation before gen has work on the
// transport and no publish is under way, or ctx.Err() when ctx ends first.
// It does not wait for work on the calling goroutine.
func (t *Tracker) WaitBefore(ctx context.Context, gen uint64) error {
	self := routine.ID()
	for {
		ch := t.Changed()
		if !t.busyBefore(gen, self) {
			return nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
