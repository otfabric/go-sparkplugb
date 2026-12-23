// SPDX-License-Identifier: MIT

package deliver

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/internal/routine"
)

// guard calls f as callback.Run would, without the Logger.
func guard(_ string, f func()) { f() }

// record is a list of what the worker delivered, in order.
type record struct {
	mu   sync.Mutex
	seen []string
}

func (r *record) add(s string) {
	r.mu.Lock()
	r.seen = append(r.seen, s)
	r.mu.Unlock()
}

func (r *record) get() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.seen)
}

// The worker delivers in the order queued, drains included, and a drain
// kicked while queued is queued once (C2 order, C5 coalescing).
func TestWorkerOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g routine.Group
		w := New(&g, 8, 0, guard)
		var r record
		d := w.Drain(func() { r.add("drain") })
		w.Push("a", func() { r.add("a") })
		d.Kick()
		d.Kick() // queued already
		w.Push("b", func() { r.add("b") })
		w.WaitIdle()
		if got, want := r.get(), []string{"a", "drain", "b"}; !slices.Equal(got, want) {
			t.Errorf("delivered %v, want %v", got, want)
		}
		w.Stop()
		if _, err := g.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
	})
}

// While a notification blocks the worker, the next are queued up to the
// bound and the rest dropped and counted; the caller never waits (C1, C5).
func TestWorkerBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g routine.Group
		w := New(&g, 2, 0, guard)
		w.Keep(true)
		entered, release := make(chan struct{}), make(chan struct{})
		var r record
		w.Push("block", func() { close(entered); <-release })
		<-entered
		for i := range 4 {
			if ok := w.Push("n", func() { r.add(fmt.Sprint("n", i)) }); ok != (i < 2) {
				t.Errorf("Push %d: %v", i, ok)
			}
		}
		if got := w.Dropped(); got != 2 {
			t.Errorf("Dropped %d, want 2", got)
		}
		close(release)
		w.WaitIdle()
		if got, want := r.get(), []string{"n0", "n1"}; !slices.Equal(got, want) {
			t.Errorf("delivered %v, want %v", got, want)
		}
		w.Stop()
		if _, err := g.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
	})
}

// The worker kept waits for the next delivery without a new goroutine; let
// go, it ends once nothing is left, and a delivery starts it again.
func TestWorkerKeep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g routine.Group
		w := New(&g, 4, 0, guard)
		w.Keep(true)
		w.Keep(true) // no change
		var r record
		w.Push("a", func() { r.add("a") })
		synctest.Wait()
		if g.Len() != 1 || !w.Running() {
			t.Errorf("%d goroutines kept, running %v; want 1", g.Len(), w.Running())
		}
		w.Keep(false)
		synctest.Wait()
		if g.Len() != 0 || w.Running() {
			t.Errorf("%d goroutines once let go, running %v; want 0", g.Len(), w.Running())
		}
		w.Push("b", func() { r.add("b") })
		synctest.Wait()
		if got := r.get(); !slices.Equal(got, []string{"a", "b"}) || g.Len() != 0 {
			t.Errorf("delivered %v, %d goroutines", got, g.Len())
		}
	})
}

// A notification that ends its goroutine with runtime.Goexit loses only its
// own call: the rest are delivered on a new goroutine (C10).
func TestWorkerGoexit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g routine.Group
		w := New(&g, 4, 0, guard)
		var r record
		w.Push("exit", func() { runtime.Goexit() })
		w.Push("a", func() { r.add("a") })
		w.WaitIdle()
		synctest.Wait()
		if got := r.get(); !slices.Equal(got, []string{"a"}) {
			t.Errorf("delivered %v", got)
		}
		if g.Len() != 0 {
			t.Errorf("%d goroutines left", g.Len())
		}
		// Stopped during the call that exits: no goroutine more.
		entered, release := make(chan struct{}), make(chan struct{})
		w.Push("exit", func() { close(entered); <-release; runtime.Goexit() })
		<-entered
		w.Stop()
		close(release)
		synctest.Wait()
		if g.Len() != 0 {
			t.Errorf("%d goroutines left after Stop", g.Len())
		}
	})
}

// Stop drops what is queued, counted, ends the worker's goroutine, and does
// not wait for a call under way, which the group's Wait abandons (C11).
func TestWorkerStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g routine.Group
		w := New(&g, 4, 0, guard)
		w.Keep(true)
		entered, release := make(chan struct{}), make(chan struct{})
		d := w.Drain(func() { t.Error("drain delivered after Stop") })
		w.Push("block", func() { close(entered); <-release })
		<-entered
		w.Push("n", func() { t.Error("delivered after Stop") })
		d.Kick()
		if w.Stopped() {
			t.Error("stopped before Stop")
		}
		w.Stop()
		w.Stop() // once
		if !w.Stopped() || w.Push("late", func() {}) || d.Kick() {
			t.Error("queued after Stop")
		}
		if got := w.Dropped(); got != 2 {
			t.Errorf("Dropped %d, want 2 (one queued, one late)", got)
		}
		abandoned, err := g.Wait(context.Background())
		if err != nil || abandoned != 1 {
			t.Errorf("Wait: %d abandoned, %v; want the blocked call", abandoned, err)
		}
		close(release)
		w.WaitIdle()
		synctest.Wait()
		if g.Len() != 0 {
			t.Errorf("%d goroutines left", g.Len())
		}
		// Stopped while idle and kept: the goroutine ends too.
		var g2 routine.Group
		w2 := New(&g2, 4, 0, guard)
		w2.Keep(true)
		w2.Push("a", func() {})
		synctest.Wait()
		w2.Stop()
		synctest.Wait()
		if g2.Len() != 0 {
			t.Errorf("%d goroutines left after the idle Stop", g.Len())
		}
	})
}

// A decision that returns in time is waited for; one that does not is
// abandoned at the deadline and counted until it returns; one that calls
// runtime.Goexit is reported (C6, C7, C10).
func TestDecide(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g routine.Group
		d := NewDecider(&g, 2)
		ran := false
		if err := d.Decide(context.Background(), time.Second, func(context.Context) { ran = true }); err != nil || !ran {
			t.Errorf("Decide: %v, ran %v", err, ran)
		}
		if err := d.Decide(context.Background(), time.Second, func(context.Context) { runtime.Goexit() }); !errors.Is(err, ErrExited) {
			t.Errorf("Goexit: %v", err)
		}
		release := make(chan struct{})
		var ctxErr error
		start := time.Now()
		err := d.Decide(context.Background(), time.Second, func(ctx context.Context) {
			<-ctx.Done()
			ctxErr = ctx.Err()
			<-release
		})
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != time.Second {
			t.Errorf("late decision: %v after %v", err, time.Since(start))
		}
		if running, abandoned, _ := d.Stats(); running != 1 || abandoned != 1 {
			t.Errorf("Stats: %d running, %d abandoned", running, abandoned)
		}
		close(release)
		synctest.Wait()
		if running, _, _ := d.Stats(); running != 0 || !errors.Is(ctxErr, context.DeadlineExceeded) {
			t.Errorf("Stats: %d running once returned; its context %v", running, ctxErr)
		}
	})
}

// A decision that returns is never taken for one that ended: not when it
// returns at once (its return does not end its context), and not when it
// returns at its deadline, where either outcome is consistent and an
// abandoned one is no longer counted once it returned.
func TestDecideReturnAtDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g routine.Group
		d := NewDecider(&g, 1)
		for i := range 200 {
			if err := d.Decide(context.Background(), time.Second, func(context.Context) {}); err != nil {
				t.Fatalf("%d: a decision that returned at once: %v", i, err)
			}
			err := d.Decide(context.Background(), time.Second, func(context.Context) { time.Sleep(time.Second) })
			synctest.Wait()
			running, abandoned, _ := d.Stats()
			if running != 0 || (err == nil) != (abandoned == 0) || (err != nil && !errors.Is(err, context.DeadlineExceeded)) {
				t.Fatalf("%d: %v, %d running, %d abandoned", i, err, running, abandoned)
			}
			d.mu.Lock()
			d.timedOut = 0
			d.mu.Unlock()
		}
	})
}

// While the budget of abandoned decisions run, the next is not asked: the
// caller is refused at once, whatever its context (SPB-7: the budget holds
// across the connections, whose contexts differ). Once one returns, the
// next is asked again.
func TestDecideBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g routine.Group
		d := NewDecider(&g, 2)
		release := make(chan struct{})
		for conn := range 2 {
			ctx, cancel := context.WithCancel(context.Background())
			go func() { time.Sleep(time.Millisecond); cancel() }() // the connection ends
			if err := d.Decide(ctx, time.Hour, func(context.Context) { <-release }); !errors.Is(err, context.Canceled) {
				t.Errorf("connection %d: %v", conn, err)
			}
		}
		asked := false
		start := time.Now()
		if err := d.Decide(context.Background(), time.Hour, func(context.Context) { asked = true }); !errors.Is(err, ErrBusy) || asked || time.Since(start) != 0 {
			t.Errorf("over budget: %v, asked %v, after %v", err, asked, time.Since(start))
		}
		if _, abandoned, notAsked := d.Stats(); abandoned != 2 || notAsked != 1 {
			t.Errorf("Stats: %d abandoned, %d not asked", abandoned, notAsked)
		}
		close(release)
		synctest.Wait()
		if running, _, _ := d.Stats(); running != 0 || d.Late() != 2 {
			t.Errorf("once they returned: %d running, %d late, want 0 and 2", running, d.Late())
		}
		if err := d.Decide(context.Background(), time.Hour, func(context.Context) { asked = true }); err != nil || !asked {
			t.Errorf("after the abandoned returned: %v, asked %v", err, asked)
		}
	})
}

// TestDecideLateCountsOnlyAbandoned: a decision that returns in time is
// not late; one abandoned at its deadline is, once it returns, and not
// before; one abandoned that calls runtime.Goexit is not.
func TestDecideLateCountsOnlyAbandoned(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g routine.Group
		d := NewDecider(&g, 2)
		if err := d.Decide(context.Background(), time.Second, func(context.Context) {}); err != nil {
			t.Fatal(err)
		}
		release := make(chan struct{})
		exit := make(chan struct{})
		if err := d.Decide(context.Background(), time.Second, func(context.Context) { <-release }); err == nil {
			t.Fatal("not abandoned")
		}
		if err := d.Decide(context.Background(), time.Second, func(context.Context) { <-exit; runtime.Goexit() }); err == nil {
			t.Fatal("not abandoned")
		}
		if d.Late() != 0 {
			t.Errorf("late %d before they returned, want 0", d.Late())
		}
		close(release)
		close(exit)
		synctest.Wait()
		if running, _, _ := d.Stats(); running != 0 || d.Late() != 1 {
			t.Errorf("%d running, %d late, want 0 and 1", running, d.Late())
		}
	})
}

// logRecorder is a sparkplugb.Logger that records its entries.
type logRecorder struct {
	record
	block chan struct{} // if set, Infof waits for it
	exit  bool          // Warnf calls runtime.Goexit
}

func (l *logRecorder) Debugf(f string, a ...any) { l.add("D " + fmt.Sprintf(f, a...)) }
func (l *logRecorder) Infof(f string, a ...any) {
	if l.block != nil {
		<-l.block
	}
	l.add("I " + fmt.Sprintf(f, a...))
}

func (l *logRecorder) Warnf(f string, a ...any) {
	if l.exit {
		runtime.Goexit()
	}
	l.add("W " + fmt.Sprintf(f, a...))
}
func (l *logRecorder) Errorf(f string, a ...any) { l.add("E " + fmt.Sprintf(f, a...)) }

var _ sparkplugb.Logger = (*logRecorder)(nil)

// The Logger's entries are written by the worker, in order, bounded. Once
// the worker has stopped, the entries it did not write and those made after
// are dropped and counted (Discard), never written by another goroutine.
func TestLogger(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g routine.Group
		w := New(&g, 4, 0, guard)
		l := &logRecorder{}
		q := NewLogger(w, l, 2)
		q.Debugf("d%d", 1)
		q.Errorf("e")
		w.WaitIdle()
		if got := l.get(); !slices.Equal(got, []string{"D d1", "E e"}) {
			t.Errorf("written %v", got)
		}

		// Over the bound while the worker is held.
		entered, release := make(chan struct{}), make(chan struct{})
		w.Push("block", func() { close(entered); <-release })
		<-entered
		q.Infof("1")
		q.Infof("2")
		q.Infof("3") // dropped
		if q.Dropped() != 1 {
			t.Errorf("Dropped %d", q.Dropped())
		}
		w.Stop() // the entries' drain is dropped with the queue
		q.Discard()
		q.Warnf("late") // after Stop: dropped, not written on this goroutine
		close(release)
		synctest.Wait()
		if got := l.get(); len(got) != 2 {
			t.Errorf("written %v after Stop, want nothing more", got[2:])
		}
		if q.Dropped() != 4 {
			t.Errorf("Dropped %d, want 4 (one over the bound, two discarded, one late)", q.Dropped())
		}
	})
}

// An entry made once the worker has stopped drops it and the entries still
// queued, counted, on the goroutine that made it, which does not call the
// Logger; the worker, abandoned in the Logger, writes nothing more once it
// returns. The application's Logger is never called by two goroutines at
// once, nor by a goroutine that is not the worker's; a Logger that ends its
// goroutine loses only its entry (C10, C11).
func TestLoggerAfterStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g routine.Group
		w := New(&g, 4, 0, guard)
		l := &logRecorder{block: make(chan struct{}), exit: true}
		q := NewLogger(w, l, 8)
		q.Warnf("exits")
		q.Infof("1") // the worker blocks in it
		q.Infof("2")
		synctest.Wait()
		w.Stop()
		q.Infof("late") // returns at once: dropped, with "2"
		if q.Dropped() != 2 {
			t.Errorf("Dropped %d after the late entry, want 2", q.Dropped())
		}
		close(l.block)
		synctest.Wait()
		if got := l.get(); !slices.Equal(got, []string{"I 1"}) {
			t.Errorf("written %v", got)
		}
		if g.Len() != 0 {
			t.Errorf("%d goroutines left", g.Len())
		}
	})
}

// Settle waits for what is queued and delivered, within its context, and
// does not wait when called by a callback of the worker (C4, C11).
func TestWorkerSettle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g routine.Group
		w := New(&g, 4, 0, guard)
		if !w.Settle(context.Background()) {
			t.Error("Settle false on an idle worker")
		}
		var got record
		w.Push("a", func() { got.add("a") })
		w.Push("b", func() { got.add("b") })
		if !w.Settle(context.Background()) || !slices.Equal(got.get(), []string{"a", "b"}) {
			t.Errorf("Settle returned before the queue was delivered: %v", got.get())
		}

		entered, release := make(chan struct{}), make(chan struct{})
		w.Push("block", func() { close(entered); <-release })
		<-entered
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		start := time.Now()
		if w.Settle(ctx) {
			t.Error("Settle true while a callback blocks")
		}
		if d := time.Since(start); d != time.Second {
			t.Errorf("Settle returned after %v, want its context's 1s", d)
		}
		cancel()
		close(release)

		// Called by a callback of the worker: it does not wait for itself.
		self := make(chan bool, 1)
		w.Push("self", func() { self <- w.Settle(context.Background()) })
		if <-self {
			t.Error("Settle true on the worker's goroutine while it delivers")
		}
		w.Stop()
		if !w.Settle(context.Background()) {
			t.Error("Settle false once stopped")
		}
		synctest.Wait()
		if g.Len() != 0 {
			t.Errorf("%d goroutines left", g.Len())
		}
	})
}

// TestWorkerByteBound: PushSized keeps the sizes queued within maxBytes, a
// notification that would pass it is counted as dropped, and one larger
// than maxBytes is queued when nothing else is.
func TestWorkerByteBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g routine.Group
		entered, release := make(chan struct{}), make(chan struct{})
		var ran []int
		w := New(&g, 100, 10, func(_ string, f func()) { f() })
		w.Keep(true)
		w.Push("block", func() { close(entered); <-release })
		<-entered
		for i, size := range []int{4, 4, 4, 2, 20} {
			w.PushSized("n", size, func() { ran = append(ran, i) })
		}
		if got := w.Dropped(); got != 2 {
			t.Errorf("Dropped %d, want 2 (the third 4 and the 20)", got)
		}
		close(release)
		synctest.Wait()
		w.PushSized("large", 20, func() { ran = append(ran, 9) })
		synctest.Wait()
		if !slices.Equal(ran, []int{0, 1, 3, 9}) {
			t.Errorf("ran %v, want [0 1 3 9]", ran)
		}
		w.Stop()
		synctest.Wait()
	})
}

// The report of a notification that Stop drops is lost with it, and counted
// apart; one whose call has run is not.
func TestReportsLost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g routine.Group
		w := New(&g, 4, 0, guard)
		entered, release := make(chan struct{}), make(chan struct{})
		w.PushReporting("runs", 0, func() { close(entered); <-release })
		<-entered
		w.PushReporting("dropped", 0, func() {})
		w.Push("plain", func() {})
		w.Stop()
		if w.ReportsLost() != 1 || w.Dropped() != 2 {
			t.Errorf("ReportsLost %d, Dropped %d, want 1, 2", w.ReportsLost(), w.Dropped())
		}
		close(release)
	})
}

// A Logger slower than its entries come does not keep the worker from the
// rest of its queue: it goes on after maxLogBatch entries.
func TestLoggerBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g routine.Group
		w := New(&g, 4, 0, guard)
		l := &logRecorder{block: make(chan struct{})}
		q := NewLogger(w, l, 100)
		q.Infof("first") // the worker blocks in it
		synctest.Wait()
		for i := range 40 {
			q.Debugf("%d", i)
		}
		var before int
		w.Push("callback", func() { before = len(l.get()) })
		close(l.block)
		w.WaitIdle()
		// The drain queued by the entries added while the first was written
		// is ahead of the callback: two batches at most.
		if before == 0 || before > 2*maxLogBatch {
			t.Errorf("%d entries written before the callback, want at most %d", before, 2*maxLogBatch)
		}
		if got := l.get(); len(got) != 41 || got[0] != "I first" || got[40] != "D 39" {
			t.Errorf("%d entries written, want 41 in order", len(got))
		}
	})
}

// Settle of the worker of the facts, called by a callback of the other
// worker, waits for the facts; called by a fact's, it does not, and the
// other way round.
func TestSettleTellsTheWorkersApart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g routine.Group
		w, facts := New(&g, 4, 0, guard), NewFacts(&g, 4, 0, guard)
		for _, c := range []struct{ from, other *Worker }{{w, facts}, {facts, w}} {
			var self, other bool
			var waited time.Duration
			c.from.Push("caller", func() {
				c.other.Push("slow", func() { time.Sleep(time.Second) })
				start := time.Now()
				self = c.from.Settle(context.Background())
				other = c.other.Settle(context.Background())
				waited = time.Since(start)
			})
			WaitAllIdle(w, facts)
			if self || !other || waited != time.Second {
				t.Errorf("Settle of its own worker %v, of the other %v after %v; want false, true, 1s", self, other, waited)
			}
		}
	})
}

// EventSize counts the strings of a fact, and the text of an error only
// when the library made it.
func TestEventSize(t *testing.T) {
	err := errors.New("0123456789")
	e := sparkplugb.NodeEvent{Kind: sparkplugb.EventMalformed, GroupID: "g", EdgeNodeID: "nn", DeviceID: "ddd", Err: err}
	if got := EventSize(e); got != factBase+6+10 {
		t.Errorf("malformed: %d", got)
	}
	e.Kind = sparkplugb.EventNodeRefused
	if got := EventSize(e); got != factBase+6 {
		t.Errorf("refused: %d", got)
	}
}

// A queue that never empties takes room for what waits, not for what was
// ever delivered, and gives the room of a burst back once it is empty.
func TestQueueRoomIsBounded(t *testing.T) {
	const bound = 256
	for name, newWorker := range map[string]func(*routine.Group, int, int, func(string, func())) *Worker{"New": New, "NewFacts": NewFacts} {
		t.Run(name, func(t *testing.T) {
			var g routine.Group
			w := newWorker(&g, bound, 0, func(_ string, f func()) { f() })
			w.Keep(true)
			step := make(chan struct{})
			f := func() { <-step }
			w.Push("x", f)
			w.Drain(func() {}).Kick()
			room, waited := 0, bound
			for range 100 * bound {
				for w.Push("x", f) {
				}
				w.mu.Lock()
				room, waited = max(room, cap(w.queue)), min(waited, len(w.queue)-w.head)
				w.mu.Unlock()
				step <- struct{}{}
			}
			if room > 4*bound || waited == 0 {
				t.Errorf("room for %d entries, of at most %d that wait (at least %d waited)", room, bound, waited)
			}
			close(step)
			w.WaitIdle()
			w.mu.Lock()
			if c := cap(w.queue); c > maxIdleQueue {
				t.Errorf("the empty queue keeps room for %d entries", c)
			}
			w.mu.Unlock()
			w.Stop()
		})
	}
}

// The entries of a Logger that never catches up take room for what waits.
func TestLoggerRoomIsBounded(t *testing.T) {
	const bound = 64
	q := &Logger{max: bound}
	var g routine.Group
	q.drain = New(&g, 1, 0, func(_ string, f func()) { f() }).Drain(func() {}) // writes nothing
	for range 100 * bound {
		q.add(levelInfo, "x", nil)
		if len(q.entries) == bound {
			q.entries = q.entries[1:] // as write does
		}
		if c := cap(q.entries); c > 4*bound {
			t.Fatalf("room for %d entries, of at most %d", c, bound)
		}
	}
}
