// SPDX-License-Identifier: MIT

package routine

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// waited runs Wait and reports on the channel when it returned.
func waited(g *Group) <-chan struct{} {
	done := make(chan struct{})
	go func() { g.Wait(context.Background()); close(done) }()
	return done
}

func returned(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// Wait returns once the goroutines of the group have returned.
func TestWaitForGoroutines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g Group
		g.Wait(context.Background()) // nothing to wait for
		release := make(chan struct{})
		var ended atomic.Int32
		for range 3 {
			g.Go(func(*Run) { <-release; ended.Add(1) })
		}
		done := waited(&g)
		synctest.Wait()
		if returned(done) {
			t.Fatal("Wait returned while the goroutines of the group run")
		}
		close(release)
		synctest.Wait()
		if !returned(done) {
			t.Fatal("Wait did not return once the goroutines of the group returned")
		}
		if n := ended.Load(); n != 3 {
			t.Errorf("%d goroutines ended when Wait returned, want 3", n)
		}
		if n := g.Len(); n != 0 {
			t.Errorf("Len %d after Wait, want 0", n)
		}
	})
}

// A goroutine of the group that starts another before it returns: Wait
// waits for both.
func TestWaitForGoroutinesStartedMeanwhile(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g Group
		release, second := make(chan struct{}), make(chan struct{})
		g.Go(func(*Run) {
			<-release
			g.Go(func(*Run) { <-second })
		})
		done := waited(&g)
		close(release)
		synctest.Wait()
		if returned(done) {
			t.Fatal("Wait returned while the goroutine started meanwhile runs")
		}
		close(second)
		synctest.Wait()
		if !returned(done) {
			t.Fatal("Wait did not return")
		}
	})
}

// Wait called from the application's code of a run (App) does not wait for
// that run, and still waits for the others; the run is counted as abandoned
// until it returns. Nothing identifies the calling goroutine: the run's mark
// is all Wait reads.
func TestWaitFromTheApplicationCodeOfARun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g Group
		other := make(chan struct{})
		g.Go(func(*Run) { <-other })
		waitedInside := make(chan struct{})
		var n int
		g.Go(func(r *Run) {
			r.App(func() { n, _ = g.Wait(context.Background()) })
			close(waitedInside)
		})
		synctest.Wait()
		if returned(waitedInside) {
			t.Fatal("Wait from a run's application code returned while another runs")
		}
		close(other)
		synctest.Wait()
		if !returned(waitedInside) {
			t.Fatal("Wait from a run's application code waits for itself")
		}
		if n != 1 {
			t.Errorf("Wait = %d, want 1 (its own run, in the application's code)", n)
		}
		if running, total := g.Account(); running != 0 || total != 1 {
			t.Errorf("Account = %d, %d once the run returned; want 0, 1", running, total)
		}
		g.Wait(context.Background())
	})
}

// A timer is waited for until it is stopped, or until its function returned.
func TestWaitForTimers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g Group
		var called atomic.Int32
		stopped := g.AfterFunc(time.Second, func(*Run) { called.Add(1) })
		release := make(chan struct{})
		fired := g.AfterFunc(time.Second, func(*Run) { <-release; called.Add(1) })
		if n := g.Len(); n != 2 {
			t.Fatalf("Len %d with two timers, want 2", n)
		}
		if !stopped.Stop() {
			t.Fatal("Stop of a pending timer returned false")
		}
		if stopped.Stop() {
			t.Error("second Stop returned true")
		}
		done := waited(&g)
		time.Sleep(2 * time.Second) // the clock of the bubble
		synctest.Wait()
		if returned(done) {
			t.Fatal("Wait returned while the function of a timer runs")
		}
		if fired.Stop() {
			t.Error("Stop of a timer whose function was called returned true")
		}
		close(release)
		synctest.Wait()
		if !returned(done) {
			t.Fatal("Wait did not return once the function of the timer returned")
		}
		if n := called.Load(); n != 1 {
			t.Errorf("%d timer functions called, want 1 (the other was stopped)", n)
		}
	})
}

// Wait does not wait for a goroutine while it runs the application's code
// (C11): it returns, the goroutine counted as abandoned until it returns. A
// goroutine in the library's own code is still waited for, and one that
// enters the application's code while Wait waits for it is let go.
func TestWaitAbandonsApplicationCode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g Group
		inApp, appRelease := make(chan struct{}), make(chan struct{})
		libRelease := make(chan struct{})
		after := make(chan struct{})
		g.Go(func(r *Run) {
			r.App(func() { close(inApp); <-appRelease })
			close(after) // the library's code after the call
		})
		g.Go(func(r *Run) {
			<-libRelease
			App(r.Context(context.Background()), func() { <-appRelease })
		})
		<-inApp
		var n int
		done := make(chan struct{})
		go func() { n, _ = g.Wait(context.Background()); close(done) }()
		synctest.Wait()
		if returned(done) {
			t.Fatal("Wait returned while a goroutine runs the library's code")
		}
		close(libRelease) // it enters the application's code
		synctest.Wait()
		if !returned(done) {
			t.Fatal("Wait waits for goroutines in the application's code")
		}
		if running, released := g.Abandoned(); n != 2 || running != 2 || released != 0 {
			t.Fatalf("Wait = %d, Abandoned = %d, %d; want 2, 2, 0", n, running, released)
		}
		close(appRelease)
		synctest.Wait()
		<-after
		if running, released := g.Abandoned(); running != 0 || released != 2 || g.Len() != 0 {
			t.Errorf("after return: Abandoned = %d, %d, Len %d; want 0, 2, 0", running, released, g.Len())
		}
	})
}

// Wait stops at the end of its context: every run left is abandoned and
// counted, and the context's error returned.
func TestWaitContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g Group
		release := make(chan struct{})
		g.Go(func(*Run) { <-release })
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		n, err := g.Wait(ctx)
		if n != 1 || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Wait = %d, %v; want 1, deadline exceeded", n, err)
		}
		if running, _ := g.Abandoned(); running != 1 {
			t.Fatalf("Abandoned %d, want 1", running)
		}
		// Abandoned once: a second Wait counts it again, not twice.
		if n, _ := g.Wait(ctx); n != 1 {
			t.Errorf("second Wait = %d, want 1", n)
		}
		if running, _ := g.Abandoned(); running != 1 {
			t.Errorf("Abandoned %d after a second Wait, want 1", running)
		}
		close(release)
		synctest.Wait()
		if running, released := g.Abandoned(); running != 0 || released != 1 {
			t.Errorf("Abandoned = %d, %d; want 0, 1", running, released)
		}
	})
}

// App with no run, and a context without one, just call f.
func TestAppWithoutRun(t *testing.T) {
	called := 0
	var r *Run
	r.App(func() { called++ })
	App(context.Background(), func() { called++ })
	if called != 2 {
		t.Errorf("%d calls, want 2", called)
	}
}

// Account reads the gauge and the total together: the total never
// decreases, counts a run once however many Waits abandon it, and is never
// below the gauge.
func TestAccount(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g Group
		if running, total := g.Account(); running != 0 || total != 0 {
			t.Fatalf("Account of an empty group = %d, %d", running, total)
		}
		release := make(chan struct{})
		for range 2 {
			g.Go(func(r *Run) { r.App(func() { <-release }) })
		}
		synctest.Wait()
		g.Wait(context.Background())
		g.Wait(context.Background())
		if running, total := g.Account(); running != 2 || total != 2 {
			t.Fatalf("Account = %d, %d while they run; want 2, 2", running, total)
		}
		close(release)
		synctest.Wait()
		if running, total := g.Account(); running != 0 || total != 2 {
			t.Fatalf("Account = %d, %d once they returned; want 0, 2", running, total)
		}
		again := make(chan struct{})
		g.Go(func(r *Run) { r.App(func() { <-again }) })
		synctest.Wait()
		g.Wait(context.Background())
		if running, total := g.Account(); running != 1 || total != 3 {
			t.Fatalf("Account = %d, %d after a later Wait; want 1, 3", running, total)
		}
		close(again)
		synctest.Wait()
	})
}

// Wait with a context that carries a run (Run.Context) does not wait for
// that run, its caller, outside App too, and counts it; with another
// context it waits for it until that context ends.
func TestWaitFromTheContextOfARun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g Group
		res := make(chan error, 2)
		var n int
		g.Go(func(r *Run) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_, err := g.Wait(ctx) // its own run, not carried: waited for
			res <- err
			n, err = g.Wait(r.Context(context.Background()))
			res <- err
		})
		if err := <-res; !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Wait on a run without its context: %v, want the deadline", err)
		}
		if err := <-res; err != nil || n != 1 {
			t.Errorf("Wait with the run's context = %d, %v; want 1, nil", n, err)
		}
		synctest.Wait()
		if running, total := g.Account(); running != 0 || total != 1 || g.Len() != 0 {
			t.Errorf("Account = %d, %d, Len %d; want 0, 1, 0", running, total, g.Len())
		}
	})
}
