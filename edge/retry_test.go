// SPDX-License-Identifier: MIT

package edge

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/internal/fake"
	"github.com/otfabric/go-sparkplugb/mqtt"
)

// heldRetry is a RetryPolicy that records the attempts it is asked about,
// waits until release is closed, and then answers retry, after no wait.
type heldRetry struct {
	mu       sync.Mutex
	attempts []int
	entered  chan struct{} // closed by the first call
	once     sync.Once
	release  chan struct{}
	freed    sync.Once
	retry    bool
}

// free closes release, once: the test's, or its cleanup's when it ends
// early.
func (p *heldRetry) free() { p.freed.Do(func() { close(p.release) }) }

func newHeldRetry() *heldRetry {
	return &heldRetry{entered: make(chan struct{}), release: make(chan struct{})}
}

func (p *heldRetry) ShouldRetry(attempt int, _ error) (bool, time.Duration) {
	p.mu.Lock()
	p.attempts = append(p.attempts, attempt)
	p.mu.Unlock()
	p.once.Do(func() { close(p.entered) })
	<-p.release
	return p.retry, 0
}

func (p *heldRetry) asked() []int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]int(nil), p.attempts...)
}

// retryWalkNode returns an online node over tr whose primary host is "h", with
// policy, and starts its walk to another server: the primary host goes
// offline, and every Connect is held until its context ends.
func retryWalkNode(t *testing.T, tr *fake.Transport, policy sparkplugb.RetryPolicy) (*Node, *fake.Gate) {
	t.Helper()
	n := genNode(t, tr, func(c *Config) {
		c.BrokerURL = ""
		c.ServerURLs = []string{"tcp://a:1883", "tcp://b:1883"}
		c.PrimaryHostID = "h"
		c.RetryPolicy = policy
	})
	g := tr.HoldConnect()
	tr.Deliver(1, "spBv1.0/STATE/h", hostState(false, 2))
	return n, g
}

// walkTransport is the fake transport whose Connect fails at once while
// fail is set, counted in failed.
type walkTransport struct {
	*fake.Transport
	fail   atomic.Bool
	failed atomic.Int32
}

func (w *walkTransport) Connect(ctx context.Context, opts mqtt.ConnectOpts) error {
	if w.fail.Load() {
		w.failed.Add(1)
		return errors.New("connect failed")
	}
	return w.Transport.Connect(ctx, opts)
}

// failingNode returns an online node over a walkTransport whose primary host
// is "h", with policy (nil: none configured).
func failingNode(t *testing.T, policy sparkplugb.RetryPolicy) (*Node, *walkTransport) {
	t.Helper()
	w := &walkTransport{Transport: &fake.Transport{}}
	cfg := testConfig()
	cfg.BrokerURL = ""
	cfg.ServerURLs = []string{"tcp://a:1883", "tcp://b:1883"}
	cfg.PrimaryHostID = "h"
	cfg.RetryPolicy = policy
	n, err := New(w, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close(context.Background()) })
	if err := n.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	w.Deliver(w.Conn(), "spBv1.0/STATE/h", hostState(true, 1))
	if st := n.State(); st != Online {
		t.Fatalf("state %s, want online", st)
	}
	return n, w
}

// walk makes the primary host go offline at ts, with every Connect failing:
// the node walks to another server, and the walk's attempts fail.
func (w *walkTransport) walk(ts int64) {
	w.fail.Store(true)
	w.Deliver(w.Conn(), "spBv1.0/STATE/h", hostState(false, ts))
}

// online connects n again, once its walk stopped, and makes the primary
// host online at ts.
func (w *walkTransport) online(t *testing.T, n *Node, ts int64) {
	t.Helper()
	w.fail.Store(false)
	if err := n.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	w.Deliver(w.Conn(), "spBv1.0/STATE/h", hostState(true, ts))
	if st := n.State(); st != Online {
		t.Fatalf("state %s, want online", st)
	}
}

// TestRetryPolicyBounded (C1, C5, C6): a configured RetryPolicy that does
// not return within the DecisionTimeout is abandoned, and the walk stops
// reconnecting: no other policy decides for it (since v0.15.0; in v0.14.0
// ExponentialBackoff{} did). The call stays counted as running, holding
// its place among sparkplugb.MaxAbandonedDecisions, until it actually returns; its late answer, a
// retry, is ignored and counted. WalkErr says why the walk stopped.
func TestRetryPolicyBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newHeldRetry()
		p.retry = true
		n, w := failingNode(t, p)
		t.Cleanup(p.free)
		w.walk(2)
		<-p.entered
		synctest.Wait() // the walk waits for the policy within the DecisionTimeout
		if s := n.DeliveryStats(); s.RetryDecisionsAbandoned != 0 || s.RetryDecisionsRunning != 0 {
			t.Fatalf("before the DecisionTimeout: %+v", s)
		}
		time.Sleep(10 * time.Minute)
		synctest.Wait()
		if got := p.asked(); !slices.Equal(got, []int{0}) {
			t.Errorf("asked about attempts %v, want [0]: the walk stops at the first policy that gives no answer", got)
		}
		if f := w.failed.Load(); f != 1 {
			t.Errorf("%d connect attempts, want 1", f)
		}
		if st := n.State(); st != Disconnected {
			t.Errorf("state %s, want disconnected", st)
		}
		if err := n.WalkErr(); !errors.Is(err, ErrRetryPolicyTimeout) || !errors.Is(err, ErrRetryPolicyFailed) || errors.Is(err, ErrRetryDeclined) {
			t.Errorf("WalkErr %v, want ErrRetryPolicyTimeout", err)
		}
		s := n.DeliveryStats()
		if s.RetryDecisionsAbandoned != 1 || s.RetryDecisionsRunning != 1 || s.RetryDecisionsLate != 0 {
			t.Errorf("stats %+v: want 1 abandoned, 1 running, none late", s)
		}
		p.free() // it answers retry, late
		synctest.Wait()
		time.Sleep(10 * time.Minute)
		synctest.Wait()
		if f := w.failed.Load(); f != 1 {
			t.Errorf("%d connect attempts after the late answer, want 1: it is ignored", f)
		}
		s = n.DeliveryStats()
		if s.RetryDecisionsAbandoned != 1 || s.RetryDecisionsRunning != 0 || s.RetryDecisionsLate != 1 {
			t.Errorf("stats %+v once it returned: want 1 abandoned, 0 running, 1 late", s)
		}
		if err := n.Close(context.Background()); err != nil {
			t.Errorf("Close: %v", err)
		}
		synctest.Wait()
		if n.owned.Len() != 0 {
			t.Errorf("%d goroutines left", n.owned.Len())
		}
	})
}

// TestRetryPolicyNotAskedStopsTheWalk (C5): while
// sparkplugb.MaxAbandonedDecisions abandoned calls of the RetryPolicy run,
// the next walk does not ask it and stops (ErrRetryPolicyNotAsked); no
// other policy decides. The places are given back only when the calls
// return: then the policy is asked again.
func TestRetryPolicyNotAskedStopsTheWalk(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newHeldRetry()
		n, w := failingNode(t, p)
		t.Cleanup(p.free)
		ts := int64(2)
		for i := range sparkplugb.MaxAbandonedDecisions {
			before := w.failed.Load()
			w.walk(ts)
			time.Sleep(time.Minute)
			synctest.Wait()
			if f := w.failed.Load() - before; f != 1 {
				t.Fatalf("walk %d: %d connect attempts, want 1: the walk stops at the policy that gives no answer", i, f)
			}
			if err := n.WalkErr(); !errors.Is(err, ErrRetryPolicyTimeout) {
				t.Fatalf("walk %d: WalkErr %v, want ErrRetryPolicyTimeout", i, err)
			}
			w.online(t, n, ts+1)
			ts += 2
		}
		if s := n.DeliveryStats(); s.RetryDecisionsRunning != sparkplugb.MaxAbandonedDecisions {
			t.Fatalf("stats %+v, want %d running", s, sparkplugb.MaxAbandonedDecisions)
		}
		failed := w.failed.Load()
		w.walk(ts)
		time.Sleep(time.Minute)
		synctest.Wait()
		if got := len(p.asked()); got != sparkplugb.MaxAbandonedDecisions {
			t.Errorf("asked %d times, want %d: the last walk does not ask", got, sparkplugb.MaxAbandonedDecisions)
		}
		if f := w.failed.Load(); f != failed+1 {
			t.Errorf("%d connect attempts in the last walk, want 1", f-failed)
		}
		if err := n.WalkErr(); !errors.Is(err, ErrRetryPolicyNotAsked) || !errors.Is(err, ErrRetryPolicyFailed) {
			t.Errorf("WalkErr %v, want ErrRetryPolicyNotAsked", err)
		}
		if s := n.DeliveryStats(); s.RetryDecisionsNotAsked != 1 || s.RetryDecisionsRunning != sparkplugb.MaxAbandonedDecisions {
			t.Errorf("stats %+v, want 1 not asked, %d running", s, sparkplugb.MaxAbandonedDecisions)
		}
		p.free() // they answer, late; their places are given back
		synctest.Wait()
		if s := n.DeliveryStats(); s.RetryDecisionsRunning != 0 || s.RetryDecisionsLate != uint64(sparkplugb.MaxAbandonedDecisions) {
			t.Errorf("stats %+v once they returned, want 0 running, %d late", s, sparkplugb.MaxAbandonedDecisions)
		}
		w.online(t, n, ts+1)
		w.walk(ts + 2)
		time.Sleep(time.Minute)
		synctest.Wait()
		if got := len(p.asked()); got != sparkplugb.MaxAbandonedDecisions+1 {
			t.Errorf("asked %d times, want %d: the earlier calls returned", got, sparkplugb.MaxAbandonedDecisions+1)
		}
		if err := n.WalkErr(); !errors.Is(err, ErrRetryDeclined) {
			t.Errorf("WalkErr %v, want ErrRetryDeclined: the policy answered no", err)
		}
		if err := n.Close(context.Background()); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
}

// answerRetry is a RetryPolicy that answers at once: retry, after wait,
// for the attempts below max.
type answerRetry struct {
	max  int
	wait time.Duration
}

func (p answerRetry) ShouldRetry(attempt int, _ error) (bool, time.Duration) {
	return attempt < p.max, p.wait
}

// TestRetryPolicyAnswerIsFollowed: a configured RetryPolicy that answers
// within the DecisionTimeout decides: the walk waits as it says and
// connects again while it answers retry, and stops when it declines
// (ErrRetryDeclined). No decision is counted.
func TestRetryPolicyAnswerIsFollowed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, w := failingNode(t, answerRetry{max: 2, wait: time.Minute})
		w.walk(2)
		time.Sleep(59 * time.Second)
		synctest.Wait()
		if f := w.failed.Load(); f != 1 {
			t.Errorf("%d connect attempts before the policy's wait passed, want 1", f)
		}
		time.Sleep(10 * time.Minute)
		synctest.Wait()
		if f := w.failed.Load(); f != 3 {
			t.Errorf("%d connect attempts, want 3", f)
		}
		if err := n.WalkErr(); !errors.Is(err, ErrRetryDeclined) || errors.Is(err, ErrRetryPolicyFailed) {
			t.Errorf("WalkErr %v, want ErrRetryDeclined", err)
		}
		if s := n.DeliveryStats(); s.RetryDecisionsAbandoned != 0 || s.RetryDecisionsRunning != 0 || s.RetryDecisionsFailed != 0 {
			t.Errorf("stats %+v, want no decision", s)
		}
	})
}

// TestNoRetryPolicyUsesTheDefault: without a configured RetryPolicy,
// sparkplugb.ExponentialBackoff{} decides on the walk's goroutine, as
// before, no decision is counted, and once it gives up WalkErr says so.
func TestNoRetryPolicyUsesTheDefault(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, w := failingNode(t, nil)
		w.walk(2)
		time.Sleep(10 * time.Minute)
		synctest.Wait()
		want := int32(1)
		for a := 0; ; a++ {
			retry, _ := (sparkplugb.ExponentialBackoff{}).ShouldRetry(a, nil)
			if !retry {
				break
			}
			want++
		}
		if f := w.failed.Load(); f != want {
			t.Errorf("%d connect attempts, want %d (the default policy's)", f, want)
		}
		if err := n.WalkErr(); !errors.Is(err, ErrRetryDeclined) || errors.Is(err, ErrRetryPolicyFailed) {
			t.Errorf("WalkErr %v, want ErrRetryDeclined", err)
		}
		if s := n.DeliveryStats(); s.RetryDecisionsAbandoned != 0 || s.RetryDecisionsNotAsked != 0 || s.RetryDecisionsRunning != 0 || s.RetryDecisionsFailed != 0 {
			t.Errorf("stats %+v, want no decision", s)
		}
		// A walk that connects leaves no error.
		w.online(t, n, 3)
		w.Deliver(w.Conn(), "spBv1.0/STATE/h", hostState(false, 4))
		synctest.Wait()
		if err := n.WalkErr(); err != nil {
			t.Errorf("WalkErr %v after a walk that connected, want nil", err)
		}
		if err := n.Close(context.Background()); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
}

// TestConnectWhileRetryPolicyBlocks (C1, C11): while the walk waits for a
// RetryPolicy that blocks, Connect and Close of the application do not wait
// for it.
func TestConnectWhileRetryPolicyBlocks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newHeldRetry()
		tr := &fake.Transport{}
		n, g := retryWalkNode(t, tr, p)
		<-p.entered
		g.Open()
		start := time.Now()
		if err := n.Connect(context.Background()); err != nil {
			t.Fatalf("Connect: %v", err)
		}
		if d := time.Since(start); d != 0 {
			t.Errorf("Connect took %v", d)
		}
		synctest.Wait()
		if st := n.State(); st != WaitingForPrimaryHost {
			t.Errorf("state %s, want waiting for the primary host", st)
		}
		if err := n.WalkErr(); err != nil {
			t.Errorf("WalkErr %v, want nil: the program's Connect ended the walk", err)
		}
		start = time.Now()
		if err := n.Close(context.Background()); err != nil {
			t.Errorf("Close: %v", err)
		}
		if d := time.Since(start); d != 0 {
			t.Errorf("Close took %v", d)
		}
		close(p.release)
		synctest.Wait()
	})
}

// TestCloseEndsTheWalkWithoutApplicationCode (C11): Close while the walk
// waits for a held RetryPolicy ends the walk, which then returns without
// calling the application's code (the Logger's "walk giving up"): Close
// leaves exactly the policy's call running, every time. Before, the walk
// logged on its way out, and Close counted it as left running whenever it
// was in that call.
func TestCloseEndsTheWalkWithoutApplicationCode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newHeldRetry()
		t.Cleanup(p.free)
		var log logRecorder
		tr := &fake.Transport{}
		n := genNode(t, tr, func(c *Config) {
			c.BrokerURL = ""
			c.ServerURLs = []string{"tcp://a:1883", "tcp://b:1883"}
			c.PrimaryHostID = "h"
			c.RetryPolicy = p
			c.Logger = &log
		})
		tr.HoldConnect()
		tr.Deliver(1, "spBv1.0/STATE/h", hostState(false, 2))
		<-p.entered
		synctest.Wait()
		if err := n.Close(context.Background()); err != nil {
			t.Fatalf("Close: %v", err)
		}
		synctest.Wait()
		s := n.DeliveryStats()
		if s.CallbacksLeftRunning != 1 || s.CallbacksAbandoned != 1 {
			t.Errorf("left running %d, abandoned %d: want the policy's call only", s.CallbacksLeftRunning, s.CallbacksAbandoned)
		}
		if log.has("walk giving up") || s.LogEntriesDropped != 0 {
			t.Errorf("the walk called the Logger after Close (dropped %d)", s.LogEntriesDropped)
		}
		if err := n.WalkErr(); err != nil {
			t.Errorf("WalkErr %v, want nil: Close ended the walk", err)
		}
		p.free()
		synctest.Wait()
		if s := n.DeliveryStats(); s.CallbacksLeftRunning != 0 || s.CallbacksAbandoned != 1 {
			t.Errorf("once it returned: left running %d, abandoned %d, want 0 and 1", s.CallbacksLeftRunning, s.CallbacksAbandoned)
		}
	})
}

// exitingRetry ends its call with a panic or runtime.Goexit.
type exitingRetry struct {
	goexit bool
	mu     sync.Mutex
	calls  int
}

func (p *exitingRetry) ShouldRetry(int, error) (bool, time.Duration) {
	p.mu.Lock()
	p.calls++
	p.mu.Unlock()
	if p.goexit {
		runtime.Goexit()
	}
	panic("retry")
}

// TestRetryPolicyExits (C10): a RetryPolicy that panics or calls
// runtime.Goexit ends the walk, logged and counted (RetryDecisionsFailed);
// WalkErr says which; the node is disconnected and goes on.
func TestRetryPolicyExits(t *testing.T) {
	for _, goexit := range []bool{false, true} {
		t.Run(map[bool]string{false: "panic", true: "Goexit"}[goexit], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := &exitingRetry{goexit: goexit}
				tr := &fake.Transport{}
				var log logRecorder
				n := genNode(t, tr, func(c *Config) {
					c.BrokerURL = ""
					c.ServerURLs = []string{"tcp://a:1883", "tcp://b:1883"}
					c.PrimaryHostID = "h"
					c.RetryPolicy = p
					c.Logger = &log
				})
				tr.HoldConnect()
				tr.Deliver(1, "spBv1.0/STATE/h", hostState(false, 2))
				time.Sleep(time.Minute)
				synctest.Wait()
				p.mu.Lock()
				calls := p.calls
				p.mu.Unlock()
				if calls != 1 {
					t.Errorf("asked %d times, want once: the walk ends", calls)
				}
				if st := n.State(); st != Disconnected {
					t.Errorf("state %s, want disconnected", st)
				}
				if !log.has("callback did not return normally") {
					t.Error("not logged")
				}
				if s := n.DeliveryStats(); s.RetryDecisionsAbandoned != 0 || s.RetryDecisionsFailed != 1 {
					t.Errorf("stats %+v, want 1 failed, none abandoned", s)
				}
				want := ErrRetryPolicyPanicked
				if goexit {
					want = ErrRetryPolicyExited
				}
				if err := n.WalkErr(); !errors.Is(err, want) || !errors.Is(err, ErrRetryPolicyFailed) || goexit != errors.Is(err, sparkplugb.ErrCallbackExited) {
					t.Errorf("WalkErr %v, want %v", err, want)
				}
				if err := n.Close(context.Background()); err != nil {
					t.Errorf("Close: %v", err)
				}
			})
		})
	}
}
