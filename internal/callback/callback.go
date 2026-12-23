// SPDX-License-Identifier: MIT

// Package callback is how the runtimes of this module call the
// application's code: the callbacks of their Config, Metrics, the Logger, a
// BdSeqStore and a RetryPolicy. A call that does not return normally is
// recovered where it is made and logged at error level with its stack once
// the runtime holds none of its locks, and the runtime goes on as after an
// error of that code, or as if the call had returned.
//
// Queue delivers the state transitions of a runtime after its lock is
// released, in the order they were made; Held keeps the log entries a
// runtime makes with its lock held for the same goroutine to write once it
// has released it.
package callback

import (
	"fmt"
	"runtime/debug"
	"sync"

	sparkplugb "github.com/otfabric/go-sparkplugb"
)

// Failure is a call of the application's code that did not return normally.
type Failure struct {
	// Callback names what was called, for example "Config.OnNodeData".
	Callback string
	// Value is what the call ended with.
	Value any
	stack string
}

// Error describes the call, for example
// "BdSeqStore.Load did not return normally: no file".
func (f *Failure) Error() string {
	return fmt.Sprintf("%s did not return normally: %v", f.Callback, f.Value)
}

// Try calls f, the application's code that callback names, and returns nil,
// or the Failure when f panics. It does not log: a caller that holds a lock
// gives the Failure to Report once it has released it.
//
// A call of runtime.Goexit in f (testing.T.FailNow, for example) cannot be
// stopped: the goroutine ends, and a lock its caller holds and releases
// without defer stays held unless the caller releases it in a deferred call
// of its own. Try logs nothing then.
func Try(callback string, f func()) (fail *Failure) {
	defer func() {
		if r := recover(); r != nil {
			fail = &Failure{Callback: callback, Value: r, stack: string(debug.Stack())}
		}
	}()
	f()
	return nil
}

// Report logs fail through l at error level, with the value and the stack;
// a nil fail logs nothing.
func Report(l sparkplugb.Logger, fail *Failure) {
	if fail != nil {
		l.Errorf("callback did not return normally: callback=%s value=%v\n%s", fail.Callback, fail.Value, fail.stack)
	}
}

// Run is Try followed by Report, for a call made while the runtime holds
// none of its locks. It reports whether f returned normally.
func Run(l sparkplugb.Logger, callback string, f func()) bool {
	fail := Try(callback, f)
	Report(l, fail)
	return fail == nil
}

// Logger returns l with every method guarded: a call that does not return
// normally loses its entry and is reported once through l's Errorf, and
// dropped when that does not return normally either. NopLogger is returned
// as it is.
func Logger(l sparkplugb.Logger) sparkplugb.Logger {
	if l == nil || l == sparkplugb.NopLogger() {
		return l
	}
	return logger{l: l}
}

type logger struct{ l sparkplugb.Logger }

func (g logger) Debugf(format string, args ...any) {
	defer g.rescue()
	g.l.Debugf(format, args...)
}

func (g logger) Infof(format string, args ...any) {
	defer g.rescue()
	g.l.Infof(format, args...)
}

func (g logger) Warnf(format string, args ...any) {
	defer g.rescue()
	g.l.Warnf(format, args...)
}

func (g logger) Errorf(format string, args ...any) {
	defer g.rescue()
	g.l.Errorf(format, args...)
}

func (g logger) rescue() {
	if r := recover(); r != nil {
		g.failed(r)
	}
}

func (g logger) failed(r any) {
	defer func() { _ = recover() }()
	g.l.Errorf("callback did not return normally: callback=Logger value=%v\n%s", r, debug.Stack())
}

// Queue holds values, the state transitions of a runtime, and hands them to
// a function one at a time, in the order of Push. Push is called with the
// runtime's lock held, Deliver once it is released. A Deliver that finds
// another one at work returns at once: that one also delivers what was
// pushed meanwhile. So the function may call the runtime, which pushes and
// delivers again, without waiting for itself; what that call pushes is
// delivered after the function returns.
type Queue[T any] struct {
	mu    sync.Mutex
	vals  []sized[T]
	bytes int // the sizes of vals
	busy  bool
}

// sized is a value of a Queue with the bytes it holds (PushSized).
type sized[T any] struct {
	v    T
	size int
}

// Push appends v.
func (q *Queue[T]) Push(v T) {
	q.mu.Lock()
	q.vals = append(q.vals, sized[T]{v: v})
	q.mu.Unlock()
}

// PushSized appends v, which holds size bytes, unless max values wait for
// delivery already, or those that wait would hold more than maxBytes with
// it, and reports whether it did: a value that does not fit is not kept.
// One larger than maxBytes on its own is kept when none waits.
func (q *Queue[T]) PushSized(v T, size, max, maxBytes int) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.vals) >= max || len(q.vals) > 0 && q.bytes+size > maxBytes {
		return false
	}
	q.vals = append(q.vals, sized[T]{v, size})
	q.bytes += size
	return true
}

// PushNewest appends v, and drops the oldest value that waits when max do
// already: the newest is always kept. It reports whether it dropped one.
func (q *Queue[T]) PushNewest(v T, max int) (dropped bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.vals) >= max {
		q.popLocked()
		dropped = true
	}
	q.vals = append(q.vals, sized[T]{v: v})
	return dropped
}

// popLocked takes the oldest value. Called with q.mu held.
func (q *Queue[T]) popLocked() T {
	v := q.vals[0]
	q.vals[0] = sized[T]{}
	q.vals = q.vals[1:]
	q.bytes -= v.size
	return v.v
}

// Discard drops the values that wait for delivery, and returns how many
// there were.
func (q *Queue[T]) Discard() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.discardLocked()
}

// DiscardIdle is Discard unless a Deliver is at work, which delivers them.
func (q *Queue[T]) DiscardIdle() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.busy {
		return 0
	}
	return q.discardLocked()
}

func (q *Queue[T]) discardLocked() int {
	n := len(q.vals)
	q.vals, q.bytes = nil, 0
	return n
}

// Deliver calls f with every value pushed and not yet delivered, in order,
// unless another Deliver is at work. f must return normally: guard the
// application's code it calls with Run. An f that ends its goroutine with
// runtime.Goexit, which Run cannot stop, does not stop the queue: the values
// after the one it was called with are delivered in a deferred call, on the
// way out of that goroutine, and the next Deliver finds the queue free.
func (q *Queue[T]) Deliver(f func(T)) { q.DeliverSome(f, -1) }

// DeliverSome is Deliver of at most max values (all of them when max is
// negative), and reports whether values are left for the next Deliver: code
// that others share the goroutine with delivers a part at a time.
func (q *Queue[T]) DeliverSome(f func(T), max int) (more bool) {
	q.mu.Lock()
	if q.busy {
		q.mu.Unlock()
		return false
	}
	q.busy = true
	return q.deliver(f, max)
}

// deliver is DeliverSome once it has the queue, with q.mu held; it returns
// with q.mu released and the queue free.
func (q *Queue[T]) deliver(f func(T), max int) (more bool) {
	returned := false
	defer func() {
		if !returned {
			q.mu.Lock()
			q.deliver(f, max)
		}
	}()
	for len(q.vals) > 0 && max != 0 {
		max--
		v := q.popLocked()
		q.mu.Unlock()
		f(v)
		q.mu.Lock()
	}
	more = len(q.vals) > 0
	if !more {
		q.vals = nil
	}
	q.busy = false
	q.mu.Unlock()
	returned = true
	return more
}

// Exits calls f, and onExit when f ends its goroutine with runtime.Goexit,
// on the way out of that goroutine. A panic of f also runs onExit, and goes
// on.
func Exits(f func(), onExit func()) {
	returned := false
	defer func() {
		if !returned {
			onExit()
		}
	}()
	f()
	returned = true
}

// Held keeps the log entries a runtime makes while it holds its lock, for
// the goroutine that made them to write once it has released that lock
// (Take, then Write): a Logger is application code, and runs with none of
// the runtime's locks held. Held is guarded by the runtime's lock, taken
// for writing; its zero value is ready to use. The arguments of an entry
// are plain values (strings, numbers, errors), not state the lock guards.
type Held struct{ entries []heldEntry }

type heldEntry struct {
	warn   bool // Warnf, else Debugf
	format string
	args   []any
}

// Debugf keeps a debug entry.
func (h *Held) Debugf(format string, args ...any) {
	h.entries = append(h.entries, heldEntry{format: format, args: args})
}

// Warnf keeps a warning.
func (h *Held) Warnf(format string, args ...any) {
	h.entries = append(h.entries, heldEntry{warn: true, format: format, args: args})
}

// Take returns the entries kept and forgets them; nil, without allocating,
// when there are none. Called with the runtime's lock held.
func (h *Held) Take() Entries {
	e := h.entries
	h.entries = nil
	return Entries(e)
}

// Entries are log entries taken from a Held.
type Entries []heldEntry

// Write writes the entries through l, in the order they were made. Called
// with none of the runtime's locks held.
func (e Entries) Write(l sparkplugb.Logger) {
	for _, x := range e {
		if x.warn {
			l.Warnf(x.format, x.args...)
		} else {
			l.Debugf(x.format, x.args...)
		}
	}
}
