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
// The work of a generation on the transport is the transport's code, which
// may call the runtime's Connect before it returns. Begin returns a context
// that carries the work, which the runtime passes to the transport for it:
// WaitBefore does not wait for work its own context carries, which goes on
// once that Connect returns. Nothing else tells the work of one goroutine
// from another's: a Connect with a context that does not carry the work it
// is called within waits for it within that context. Publishes (Add, Done)
// are counted without a context, which costs nothing on the path of a
// publish: a Connect called within a publish waits for that publish, for as
// long as its context allows.
package generation

import (
	"context"
	"sync"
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
	in  *Work // the work whose context Begin was given, if any
}

type workKey struct{}

// Begin records work of generation gen on the transport, and returns ctx
// carrying it (and the work ctx carries already), the context of that work:
// a WaitBefore with that context, or one made from it, does not wait for it.
func (t *Tracker) Begin(ctx context.Context, gen uint64) (*Work, context.Context) {
	in, _ := ctx.Value(workKey{}).(*Work)
	w := &Work{t: t, gen: gen, in: in}
	t.mu.Lock()
	if t.work == nil {
		t.work = make(map[*Work]struct{})
	}
	t.work[w] = struct{}{}
	t.mu.Unlock()
	return w, context.WithValue(ctx, workKey{}, w)
}

// carries reports whether w is the work that ctx carries (Begin), or one
// it was begun within.
func carries(ctx context.Context, w *Work) bool {
	for c, _ := ctx.Value(workKey{}).(*Work); c != nil; c = c.in {
		if c == w {
			return true
		}
	}
	return false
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

// runningBefore reports whether a generation before gen has work on the
// transport, other than the work ctx carries, or a publish is under way.
func (t *Tracker) runningBefore(ctx context.Context, gen uint64) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.inflight > 0 {
		return true
	}
	for w := range t.work {
		if w.gen < gen && !carries(ctx, w) {
			return true
		}
	}
	return false
}

// WaitBefore returns nil once no generation before gen has work on the
// transport and no publish is under way, or ctx.Err() when ctx ends first.
// It does not wait for the work that ctx carries (Begin).
func (t *Tracker) WaitBefore(ctx context.Context, gen uint64) error {
	for {
		ch := t.Changed()
		if !t.runningBefore(ctx, gen) {
			return nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
