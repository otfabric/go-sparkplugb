// SPDX-License-Identifier: MIT

// Package routine keeps the goroutines a runtime of this module starts, the
// functions of its timers included, so that its Close can wait for the work
// of the library on them, and accounts for the application's code they run.
//
// A goroutine of the group marks the application's code it calls (Run.App,
// or App with a context that carries the run): while it runs that code,
// Wait does not wait for it. Wait returns once every goroutine of the group
// has returned or is in the application's code, and counts those it left as
// abandoned (Abandoned) until they return. The application's code can block
// for good; the library's own work on these goroutines ends once the
// runtime's context ends (Close).
//
// Close may be called by the application's code that one of these goroutines
// runs (an edge node's StateHandler during a walk to another server, say),
// directly or through another goroutine: that goroutine is in the
// application's code, and Wait does not wait for it; it counts it as
// abandoned until it returns, as any other. Code of a run that calls Close
// outside App (the application's transport, which a run calls as library
// work) is recognised by the run its context carries (Run.Context), when
// it passes Close that context or one made from it. Nothing here tells one
// goroutine from another: a run is recognised by its mark (App) and by the
// context it gave, never by an identifier of the goroutine or its stack.
package routine

import (
	"context"
	"sync"
	"time"
)

// Group is the goroutines and timers of a runtime. Its zero value is empty
// and ready to use.
type Group struct {
	mu        sync.Mutex
	runs      map[*Run]struct{}
	changed   chan struct{} // closed when a run enters the application's code (Wait)
	abandoned int           // runs Wait left running, not yet returned
	released  uint64        // abandoned runs that have returned since
	total     uint64        // runs Wait ever left running: never decreases
}

// Run is a goroutine of the group, or the function of a timer that has not
// fired yet.
type Run struct {
	g         *Group
	done      chan struct{} // closed when it has returned, or its timer was stopped
	app       int           // calls of the application's code under way (App)
	abandoned bool          // Wait returned while it ran
}

func (g *Group) add() *Run {
	r := &Run{g: g, done: make(chan struct{})}
	g.mu.Lock()
	if g.runs == nil {
		g.runs = make(map[*Run]struct{})
	}
	g.runs[r] = struct{}{}
	g.mu.Unlock()
	return r
}

func (g *Group) remove(r *Run) {
	g.mu.Lock()
	delete(g.runs, r)
	if r.abandoned {
		g.abandoned--
		g.released++
	}
	g.mu.Unlock()
	close(r.done)
}

// call runs f as r, on the calling goroutine.
func (g *Group) call(r *Run, f func(*Run)) {
	defer g.remove(r)
	f(r)
}

// Go calls f on a new goroutine of the group, with the run it is.
func (g *Group) Go(f func(r *Run)) {
	r := g.add()
	go g.call(r, f)
}

// App calls f, the application's code, as part of r: Wait does not wait for
// r while f runs. A nil r just calls f.
func (r *Run) App(f func()) {
	if r == nil {
		f()
		return
	}
	g := r.g
	g.mu.Lock()
	r.app++
	if g.changed != nil {
		close(g.changed)
		g.changed = nil
	}
	g.mu.Unlock()
	defer func() {
		g.mu.Lock()
		r.app--
		g.mu.Unlock()
	}()
	f()
}

type runKey struct{}

// Context returns parent carrying r, for the code of the run that takes a
// context and calls the application's code (App).
func (r *Run) Context(parent context.Context) context.Context {
	return context.WithValue(parent, runKey{}, r)
}

// Owned reports whether ctx carries a run (Run.Context): the code that
// takes it runs on a goroutine of a group.
func Owned(ctx context.Context) bool {
	_, ok := ctx.Value(runKey{}).(*Run)
	return ok
}

type queuedKey struct{}

// Queued returns parent marked for the code that takes it to queue the
// application's code it would call for the runtime's delivery worker, as on
// a goroutine of a group (Owned), instead of calling it on the caller's
// goroutine: Close, which waits for that code only within its bound.
func Queued(parent context.Context) context.Context {
	return context.WithValue(parent, queuedKey{}, true)
}

// Queues reports whether the code that takes ctx queues the application's
// code for the delivery worker: ctx carries a run (Owned) or was marked by
// Queued.
func Queues(ctx context.Context) bool {
	return Owned(ctx) || ctx.Value(queuedKey{}) != nil
}

// App calls f, the application's code, as part of the run that ctx carries
// (Run.Context). With none, it just calls f: a goroutine that is not one of
// a group (the caller of Connect, say) is not waited for.
func App(ctx context.Context, f func()) {
	r, _ := ctx.Value(runKey{}).(*Run)
	r.App(f)
}

// Timer is a timer of a Group.
type Timer struct {
	g *Group
	r *Run
	t *time.Timer
}

// AfterFunc calls f on a goroutine of the group once d has passed, unless
// the timer is stopped first. Wait waits for the timer until then.
func (g *Group) AfterFunc(d time.Duration, f func(r *Run)) *Timer {
	r := g.add()
	return &Timer{g: g, r: r, t: time.AfterFunc(d, func() { g.call(r, f) })}
}

// Stop stops the timer, and reports whether it did: false when its function
// has been called already, or the timer was stopped before.
func (t *Timer) Stop() bool {
	if !t.t.Stop() {
		return false
	}
	t.g.remove(t.r)
	return true
}

// Wait returns once every goroutine of the group has returned or is in the
// application's code (App), and every timer has been stopped or has called
// its function and that has returned or is in the application's code, those
// that they start meanwhile included. Called from the application's code of
// a run (App), it does not wait for that run, which is in the application's
// code, and counts it as abandoned; nor, counted too, for the run that ctx
// carries (Run.Context): code of that run that called Wait with a context
// it was given. Called on a run with another context, outside App, Wait
// waits for that run, its caller, until ctx ends.
//
// The runs it does not wait for are abandoned: Wait returns how many there
// are, and Abandoned counts them until they return. When ctx ends first,
// Wait stops waiting, abandons every run left, and also returns ctx's error.
//
// A timer that is neither stopped nor fired is waited for: stop the timers
// first. A goroutine started after Wait returned is not waited for.
func (g *Group) Wait(ctx context.Context) (abandoned int, err error) {
	self, _ := ctx.Value(runKey{}).(*Run)
	for {
		var next chan struct{}
		g.mu.Lock()
		for r := range g.runs {
			if r != self && r.app == 0 {
				next = r.done
				break
			}
		}
		if next == nil {
			n := g.abandonLocked()
			g.mu.Unlock()
			return n, nil
		}
		if g.changed == nil {
			g.changed = make(chan struct{})
		}
		changed := g.changed
		g.mu.Unlock()
		select {
		case <-next:
		case <-changed:
		case <-ctx.Done():
			g.mu.Lock()
			n := g.abandonLocked()
			g.mu.Unlock()
			return n, ctx.Err()
		}
	}
}

// abandonLocked marks every run abandoned, and returns how many there are.
// The total is raised with the number running, under g.mu, so that no
// reader (Abandoned, Total) sees more running than abandoned in all.
// Called with g.mu held.
func (g *Group) abandonLocked() int {
	n := 0
	for r := range g.runs {
		n++
		if !r.abandoned {
			r.abandoned = true
			g.total++
			g.abandoned++
		}
	}
	return n
}

// Len returns the number of goroutines and pending timers of the group.
func (g *Group) Len() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.runs)
}

// Abandoned returns the number of runs that Wait left running and that have
// not returned yet, and the number of abandoned runs that have returned
// since.
func (g *Group) Abandoned() (running int, returned uint64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.abandoned, g.released
}

// Account returns the number of runs that Wait left running and that have
// not returned yet (a gauge), and the number of runs Wait ever left running
// (a total, which never decreases), read together: running is never above
// total.
func (g *Group) Account() (running int, total uint64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.abandoned, g.total
}
