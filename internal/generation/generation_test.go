// SPDX-License-Identifier: MIT

package generation

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func TestWaitBefore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var tr Tracker
		if !tr.Idle() {
			t.Fatal("a new tracker is not idle")
		}
		if err := tr.WaitBefore(context.Background(), 1); err != nil {
			t.Fatal(err)
		}

		// Work of generation 1 on another goroutine: generation 2 waits
		// for it, generation 1 does not.
		started, stop := make(chan struct{}), make(chan struct{})
		go func() {
			w, _ := tr.Begin(context.Background(), 1)
			close(started)
			<-stop
			w.End()
		}()
		<-started
		if err := tr.WaitBefore(context.Background(), 1); err != nil {
			t.Errorf("generation 1 waits for its own work: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := tr.WaitBefore(ctx, 2); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("WaitBefore during the work of generation 1: %v", err)
		}
		done := make(chan error, 1)
		go func() { done <- tr.WaitBefore(context.Background(), 2) }()
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("WaitBefore returned during the work")
		default:
		}
		close(stop)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if !tr.Idle() {
			t.Error("not idle once the work ended")
		}
	})
}

// The work a context carries is not waited for: a Connect that the
// transport's code calls from within the runtime's work, with the context
// it was given for it, or one made from it. With another context
// the work is waited for, within that context.
func TestWaitBeforeOwnWork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var tr Tracker
		w, wctx := tr.Begin(context.Background(), 1)
		if err := tr.WaitBefore(wctx, 2); err != nil {
			t.Fatal(err)
		}
		inner, ictx := tr.Begin(context.WithoutCancel(wctx), 1)
		if err := tr.WaitBefore(ictx, 2); err != nil {
			t.Fatalf("WaitBefore within work begun within work: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := tr.WaitBefore(ctx, 2); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("WaitBefore without the work's context: %v", err)
		}
		inner.End()
		if tr.Idle() {
			t.Error("idle during the work")
		}
		w.End()
		w.End() // again: nothing
		if !tr.Idle() {
			t.Error("not idle once the work ended")
		}
	})
}

// A publish under way (Add) is waited for, on any goroutine.
func TestWaitBeforePublish(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var tr Tracker
		tr.Add()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := tr.WaitBefore(ctx, 2); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("WaitBefore during a publish: %v", err)
		}
		if tr.Idle() {
			t.Error("idle during a publish")
		}
		go tr.Done()
		if err := tr.WaitBefore(context.Background(), 2); err != nil {
			t.Fatal(err)
		}
	})
}

// Kick wakes the waiters of Changed, and costs nothing without one.
func TestKick(t *testing.T) {
	var tr Tracker
	tr.Kick()
	ch := tr.Changed()
	if ch2 := tr.Changed(); ch2 != ch {
		t.Error("two waiters before a change have two channels")
	}
	tr.Kick()
	select {
	case <-ch:
	default:
		t.Error("Kick did not wake the waiter")
	}
}
