// SPDX-License-Identifier: MIT

// Package deliver is the delivery worker of a runtime (policy 1.8): the
// application's code that the runtime notifies, the callbacks of the
// messages it received, its facts and its log entries, runs on one goroutine
// of the runtime's routine.Group, one call at a time, in the order the
// runtime queued them. The transport's goroutine, which decodes, checks and
// applies the messages, and the runtime's own goroutines and timers only
// queue: a callback that blocks holds the worker, not them.
//
// The queue is bounded, by the number of notifications and by the bytes
// of the messages they hold (the size the runtime gives PushSized). A
// notification that does not fit is dropped and counted, and the runtime that queued it says what that means for it (a
// host requests a rebirth, an edge node reports the command dropped). A
// Drain (the delivery of a runtime's own bounded queue: its transitions, its
// facts, its log entries) is queued once until it runs, whatever the bound.
//
// A runtime has two workers, each with a queue and a goroutine of its own
// (policy 1.11, OBS-R03): one for the callbacks of the messages, the
// transitions, the ordinary metrics and the log entries (New), and one for
// the security-relevant facts (NewFacts). So neither takes the other's
// places, and a call that blocks one does not hold the other.
//
// The worker's goroutine is started with the first delivery. While the
// runtime keeps it (Keep: the runtime has a connection) it waits for the
// next, so that a delivery does not start a goroutine; otherwise it ends
// once nothing is left, so that a runtime that was disconnected and dropped
// without Close leaves no goroutine. It runs each call as the application's
// code of its run (routine.Run.App), so the runtime's Close does not wait
// for a call that blocks, and through appframe.Call, so that Settle called
// from such a call (a callback that calls the runtime's Close) does not
// wait for the worker it holds. The runtime's Close waits for what is queued
// within its bound (Settle), then Stop drops what is left and ends it.
package deliver

import (
	"context"
	"sync"

	"github.com/otfabric/go-sparkplugb/internal/appframe"
	"github.com/otfabric/go-sparkplugb/internal/routine"
)

// Worker is the delivery worker of a runtime.
type Worker struct {
	g        *routine.Group
	max      int
	maxBytes int                         // of the notifications queued (PushSized); 0: no byte bound
	guard    func(name string, f func()) // calls a notification f, named name
	run      func(*routine.Run)          // w.deliver, bound once
	wake     chan struct{}               // a token: there is something to deliver, or Stop
	facts    bool                        // the worker of the facts: calls through appframe.CallFact

	mu         sync.Mutex
	queue      []entry
	head       int  // the next entry of queue
	items      int  // notifications in queue (Push)
	bytes      int  // the sizes of the notifications in queue (PushSized)
	started    bool // the worker's goroutine runs
	delivering bool // and calls f of an entry
	stopped    bool
	keep       bool // the goroutine waits for the next delivery (Keep)
	dropped    uint64
	reports    uint64        // of the dropped ones, those with a report (PushReporting) that Stop dropped
	pushes     uint64        // entries ever queued (WaitAllIdle)
	idle       sync.Cond     // broadcast once nothing is queued or delivered (WaitIdle)
	idled      chan struct{} // closed, and cleared, once nothing is queued or delivered (Settle)
}

type entry struct {
	name   string // of the notification f
	size   int    // the bytes of the message it holds (PushSized)
	f      func()
	d      *Drain
	report bool // f ends with a report of its own (PushReporting)
}

// New returns a worker that runs on a goroutine of g and holds at most max
// notifications, and at most maxBytes of the messages they hold (0: no byte
// bound), each of which it calls through guard, which must not panic: it
// guards the application's code (callback.Run).
func New(g *routine.Group, max, maxBytes int, guard func(name string, f func())) *Worker {
	w := &Worker{g: g, max: max, maxBytes: maxBytes, guard: guard, wake: make(chan struct{}, 1)}
	w.run = w.deliver
	w.idle.L = &w.mu
	return w
}

// NewFacts is New for the worker of a runtime's security-relevant facts.
func NewFacts(g *routine.Group, max, maxBytes int, guard func(name string, f func())) *Worker {
	w := New(g, max, maxBytes, guard)
	w.facts = true
	return w
}

// Push queues f, the notification name, and reports whether it did: false
// when max notifications are queued already, or the worker was stopped. A
// notification that is not queued is counted (Dropped).
func (w *Worker) Push(name string, f func()) bool {
	return w.PushSized(name, 0, f)
}

// PushSized is Push for a notification that holds size bytes of a message
// (the payload of the message whose callback it is): it is not queued
// either when the notifications queued hold maxBytes with it, unless none
// is queued, so that a message larger than maxBytes on its own is delivered
// when the worker has nothing else.
func (w *Worker) PushSized(name string, size int, f func()) bool {
	return w.push(entry{name: name, f: f, size: size})
}

// PushReporting is PushSized for an f that ends with a report of its own, a
// security-relevant fact (the handler of a command, whose report says that it
// returned): when Stop drops it, that report is lost too (ReportsLost).
func (w *Worker) PushReporting(name string, size int, f func()) bool {
	return w.push(entry{name: name, f: f, size: size, report: true})
}

func (w *Worker) push(e entry) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stopped || w.items >= w.max || w.maxBytes > 0 && w.items > 0 && w.bytes+e.size > w.maxBytes {
		w.dropped++
		return false
	}
	w.items++
	w.bytes += e.size
	w.pushes++
	w.appendLocked(e)
	w.wakeLocked()
	return true
}

// maxIdleQueue is how many entries an empty queue keeps room for, so that
// one delivery at a time allocates none.
const maxIdleQueue = 64

// appendLocked appends e. A full slice whose delivered half is at least as
// long as what waits is compacted instead of grown: the room of a queue that
// never empties follows what waits, not what was ever delivered.
func (w *Worker) appendLocked(e entry) {
	if len(w.queue) == cap(w.queue) && w.head > 0 && w.head >= len(w.queue)/2 {
		n := copy(w.queue, w.queue[w.head:])
		clear(w.queue[n:])
		w.queue, w.head = w.queue[:n], 0
	}
	w.queue = append(w.queue, e)
}

// Drain is a delivery that is queued at most once at a time: a runtime's
// bounded queue of its own, which f delivers whole.
type Drain struct {
	w      *Worker
	f      func()
	queued bool
}

// Drain returns a Drain of w that calls f.
func (w *Worker) Drain(f func()) *Drain { return &Drain{w: w, f: f} }

// Kick queues the drain unless it is queued already, and reports whether it
// is queued now: false once the worker was stopped.
func (d *Drain) Kick() bool {
	w := d.w
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stopped {
		return false
	}
	if !d.queued {
		d.queued = true
		w.pushes++
		w.appendLocked(entry{d: d})
		w.wakeLocked()
	}
	return true
}

// wakeLocked starts the worker's goroutine, or wakes it.
func (w *Worker) wakeLocked() {
	if !w.started {
		w.started = true
		w.g.Go(w.run)
		return
	}
	select {
	case w.wake <- struct{}{}:
	default: // a token is there already
	}
}

// deliver delivers the queue, waiting for more, until Stop, on a goroutine
// of g. A call that ends the goroutine with runtime.Goexit cannot be
// stopped: the rest is delivered on a new goroutine.
func (w *Worker) deliver(r *routine.Run) {
	returned := false
	defer func() {
		if returned {
			return
		}
		w.mu.Lock()
		w.started, w.delivering = false, false
		if w.stopped {
			w.idleLocked()
		} else {
			w.wakeLocked()
		}
		w.mu.Unlock()
	}()
	for {
		w.mu.Lock()
		if w.stopped {
			w.started, w.delivering = false, false
			w.idleLocked()
			w.mu.Unlock()
			returned = true
			return
		}
		if w.head == len(w.queue) {
			w.delivering = false
			w.idleLocked()
			if !w.keep {
				w.started = false
				w.mu.Unlock()
				returned = true
				return
			}
			w.mu.Unlock()
			<-w.wake
			continue
		}
		e := w.queue[w.head]
		w.queue[w.head] = entry{}
		w.head++
		if w.head == len(w.queue) {
			w.queue, w.head = w.queue[:0], 0
			if cap(w.queue) > maxIdleQueue {
				w.queue = nil // the room a burst took is given back
			}
		}
		switch {
		case e.d != nil:
			e.d.queued = false
		default:
			w.items--
			w.bytes -= e.size
		}
		w.delivering = true
		w.mu.Unlock()
		if w.facts {
			r.App(func() { appframe.CallFact(func() { w.do(e) }) })
		} else {
			r.App(func() { appframe.Call(func() { w.do(e) }) })
		}
	}
}

// do makes the call of e.
func (w *Worker) do(e entry) {
	if e.d != nil {
		e.d.f()
		return
	}
	w.guard(e.name, e.f)
}

// fromCall reports whether its caller is in a call that a worker of w's kind
// makes: this one, or that of another runtime.
func (w *Worker) fromCall() bool {
	if w.facts {
		return appframe.OnFact()
	}
	return appframe.On()
}

func (w *Worker) idleLocked() {
	w.idle.Broadcast()
	if w.idled != nil {
		close(w.idled)
		w.idled = nil
	}
}

// Settle waits until nothing is queued or being delivered, and reports
// whether that came: false when ctx ended first, and at once, without
// waiting, when it is called from a call that a delivery worker of its kind
// makes (appframe.On, or OnFact for the facts: a callback that called the
// runtime's Close) while this worker delivers, since that call may be this worker's, which cannot
// deliver while it waits. The call may be another runtime's worker's: then
// too Settle does not wait, and what this worker has not delivered when
// the runtime stops it is dropped and counted (Stop, Dropped), the call
// it runs left running and counted (routine.Group.Wait). A callback that
// calls Close through another goroutine is not recognised: Settle waits
// for its own worker until ctx ends.
func (w *Worker) Settle(ctx context.Context) bool {
	fromCall := w.fromCall()
	w.mu.Lock()
	for {
		if w.stopped || !w.delivering && w.head == len(w.queue) {
			w.mu.Unlock()
			return true
		}
		if fromCall && w.delivering {
			w.mu.Unlock()
			return false
		}
		if w.idled == nil {
			w.idled = make(chan struct{})
		}
		idled := w.idled
		w.mu.Unlock()
		select {
		case <-idled:
		case <-ctx.Done():
			return false
		}
		w.mu.Lock()
	}
}

// Stop drops what is queued, counted with the notifications dropped, queues
// nothing more and ends the worker's goroutine. A call under way goes on:
// the runtime's Close does not wait for it.
func (w *Worker) Stop() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stopped {
		return
	}
	w.stopped = true
	w.dropped += uint64(w.items)
	for _, e := range w.queue[w.head:] {
		if e.d != nil {
			e.d.queued = false
		}
		if e.report {
			w.reports++
		}
	}
	w.queue, w.head, w.items, w.bytes = nil, 0, 0, 0
	if w.started {
		w.wakeLocked()
	}
	if !w.delivering {
		w.idleLocked()
	}
}

// Keep sets whether the worker's goroutine waits for the next delivery once
// nothing is left (keep), or ends. The runtime keeps it while it has a
// connection.
func (w *Worker) Keep(keep bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.keep == keep {
		return
	}
	w.keep = keep
	if !keep && w.started {
		w.wakeLocked() // to end, once nothing is left
	}
}

// Stopped reports whether Stop was called: a runtime that is closed
// delivers what it still has to on the goroutine that has it.
func (w *Worker) Stopped() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.stopped
}

// Running reports whether the worker's goroutine runs: delivering, or kept
// waiting for the next delivery.
func (w *Worker) Running() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.started
}

// Besides returns n(), a number of goroutines of the worker's group, less
// the worker's own when it runs, read together: n is called with the
// worker's lock held, which its goroutine's start and end take. For the
// tests of a runtime, which count the goroutines at work besides the worker.
func (w *Worker) Besides(n func() int) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	l := n()
	if w.started {
		l--
	}
	return l
}

// WaitIdle returns once nothing is queued or being delivered: at once when
// that is so now. For the tests of a runtime, which look at what its
// callbacks did once they were called.
func (w *Worker) WaitIdle() {
	w.mu.Lock()
	defer w.mu.Unlock()
	for w.delivering || w.head != len(w.queue) {
		w.idle.Wait()
	}
}

// WaitAllIdle returns once nothing is queued or being delivered on any of
// ws, whose calls may queue on one another. For the tests of a runtime.
func WaitAllIdle(ws ...*Worker) {
	pushes := func() (n uint64) {
		for _, w := range ws {
			w.mu.Lock()
			n += w.pushes
			w.mu.Unlock()
		}
		return n
	}
	for {
		before := pushes()
		for _, w := range ws {
			w.WaitIdle()
		}
		if pushes() == before {
			return
		}
	}
}

// ReportsLost returns the number of notifications with a report of their
// own (PushReporting) that Stop dropped. They are in Dropped too.
func (w *Worker) ReportsLost() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.reports
}

// Dropped returns the number of notifications not delivered: those that did
// not fit, those pushed after Stop, and those Stop dropped.
func (w *Worker) Dropped() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.dropped
}
