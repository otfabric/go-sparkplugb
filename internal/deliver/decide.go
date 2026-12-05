// SPDX-License-Identifier: MIT

package deliver

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/otfabric/go-sparkplugb/internal/routine"
)

// ErrBusy is returned by Decide, without calling the decision, while
// budget decisions that did not return in time are still running.
var ErrBusy = errors.New("decisions abandoned")

// ErrExited is returned by Decide when the decision ended its goroutine
// with runtime.Goexit.
var ErrExited = errors.New("decision ended its goroutine")

// Decider runs the decisions of a runtime (the application's code whose
// answer the transport's goroutine needs before it goes on) each on a
// goroutine of the runtime's group, and waits for each within a deadline. A
// decision that does not return in time is abandoned and counted until it
// returns; while budget of them run, the next is not asked. So the
// transport's goroutine waits at most the deadline for one decision, and
// not at all once the budget is spent, across connections.
type Decider struct {
	g      *routine.Group
	budget int

	mu        sync.Mutex
	abandoned int    // decisions that did not return in time and still run
	timedOut  uint64 // decisions that did not return in time
	late      uint64 // of those, the ones that returned since (Late)
	busy      uint64 // decisions not asked (ErrBusy)
	onRoom    func() // called when an abandoned decision returns (OnRoom)
}

// NewDecider returns a Decider on g that lets budget decisions run
// abandoned at once.
func NewDecider(g *routine.Group, budget int) *Decider { return &Decider{g: g, budget: budget} }

// Decide calls f with a context that ends with ctx and after timeout, on a
// goroutine of the group, as the application's code, and waits for it as
// long. It returns nil once f returned; ErrExited when f ended its goroutine;
// ctx's error (context.DeadlineExceeded after timeout), f abandoned, when
// the wait ended first; and ErrBusy, without calling f, while budget
// abandoned decisions run, and ctx's error, without calling f, when ctx
// has ended already. f must not panic: it guards the application's
// code (callback.Try). The caller reads what f sets only after nil.
func (d *Decider) Decide(ctx context.Context, timeout time.Duration, f func(ctx context.Context)) error {
	if err := ctx.Err(); err != nil { // the connection or the runtime ended: f is not asked
		return err
	}
	d.mu.Lock()
	if d.abandoned >= d.budget {
		d.busy++
		d.mu.Unlock()
		return ErrBusy
	}
	d.mu.Unlock()
	// dctx ends at the deadline or with ctx, never because f returned: the
	// wait below tells the two apart by done, which the goroutine closes
	// under d.mu, with its decision whether it was abandoned.
	dctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	done := make(chan struct{})
	var exited, gaveUp bool // under d.mu
	d.g.Go(func(r *routine.Run) {
		returned := false
		defer func() {
			d.mu.Lock()
			exited = !returned
			freed := gaveUp
			if gaveUp {
				d.abandoned--
				if returned {
					d.late++
				}
			}
			onRoom := d.onRoom
			close(done)
			d.mu.Unlock()
			if freed && onRoom != nil {
				onRoom()
			}
		}()
		r.App(func() { f(dctx) })
		returned = true
	})
	select {
	case <-done:
	case <-dctx.Done():
		d.mu.Lock()
		select {
		case <-done:
		default:
			gaveUp = true
			d.abandoned++
			d.timedOut++
		}
		d.mu.Unlock()
		if gaveUp {
			return dctx.Err()
		}
	}
	if exited {
		return ErrExited
	}
	return nil
}

// Stats returns the number of decisions abandoned that still run, the
// number abandoned in all, and the number not asked (ErrBusy).
func (d *Decider) Stats() (running int, abandoned, notAsked uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.abandoned, d.timedOut, d.busy
}

// Late returns the number of decisions abandoned at their deadline that
// have returned since: their answer came late, and nobody read it.
func (d *Decider) Late() uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.late
}

// Refuse counts a decision that the runtime refused without asking it, as
// Decide does with ErrBusy: the runtime has no room for one more to wait.
func (d *Decider) Refuse() {
	d.mu.Lock()
	d.busy++
	d.mu.Unlock()
}

// HasRoom reports whether the next decision is asked: fewer than budget
// abandoned decisions run.
func (d *Decider) HasRoom() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.abandoned < d.budget
}

// OnRoom sets f to be called each time an abandoned decision returns, on
// its goroutine, with none of the Decider's locks held: the budget has
// room for one more. f is library code, and must not block.
func (d *Decider) OnRoom(f func()) {
	d.mu.Lock()
	d.onRoom = f
	d.mu.Unlock()
}
