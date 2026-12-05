// SPDX-License-Identifier: MIT

package edge

import (
	"context"
	"runtime"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/internal/fake"
)

// heldRetry is a RetryPolicy that records the attempts it is asked about
// and waits until release is closed.
type heldRetry struct {
	mu       sync.Mutex
	attempts []int
	entered  chan struct{} // closed by the first call
	once     sync.Once
	release  chan struct{}
}

func newHeldRetry() *heldRetry {
	return &heldRetry{entered: make(chan struct{}), release: make(chan struct{})}
}

func (p *heldRetry) ShouldRetry(attempt int, _ error) (bool, time.Duration) {
	p.mu.Lock()
	p.attempts = append(p.attempts, attempt)
	p.mu.Unlock()
	p.once.Do(func() { close(p.entered) })
	<-p.release
	return false, 0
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

// TestRetryPolicyBounded (C1, C5, C6): a RetryPolicy that does not return is
// abandoned at the DecisionTimeout and counted, and the default policy
// (ExponentialBackoff{}: 5 retries) decides for it; once
// MaxAbandonedDecisions of them run, the next is not asked. The walk goes
// on and ends as the default policy says, and Close does not wait for
// the policy.
func TestRetryPolicyBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newHeldRetry()
		tr := &fake.Transport{}
		n, _ := retryWalkNode(t, tr, p)
		<-p.entered
		synctest.Wait() // the walk waits for the policy within the DecisionTimeout
		if s := n.DeliveryStats(); s.RetryDecisionsAbandoned != 0 || s.RetryDecisionsRunning != 0 {
			t.Fatalf("before the DecisionTimeout: %+v", s)
		}
		// Each attempt: the held Connect ends with the walk's 30 s, the
		// policy is abandoned at the DecisionTimeout, then the default wait.
		time.Sleep(10 * time.Minute)
		synctest.Wait()
		if got, want := p.asked(), []int{0, 1, 2, 3}; !slices.Equal(got, want) {
			t.Errorf("asked about attempts %v, want %v", got, want)
		}
		s := n.DeliveryStats()
		if s.RetryDecisionsAbandoned != sparkplugb.MaxAbandonedDecisions || s.RetryDecisionsRunning != sparkplugb.MaxAbandonedDecisions || s.RetryDecisionsNotAsked != 2 {
			t.Errorf("stats %+v: want %d abandoned and running, 2 not asked (attempts 4 and 5)", s, sparkplugb.MaxAbandonedDecisions)
		}
		if st := n.State(); st != Disconnected {
			t.Errorf("state %s once the default policy gave up, want disconnected", st)
		}
		if err := n.Close(context.Background()); err != nil {
			t.Errorf("Close: %v", err)
		}
		close(p.release)
		synctest.Wait()
		if r := n.DeliveryStats().RetryDecisionsRunning; r != 0 {
			t.Errorf("%d still running once released", r)
		}
		if n.owned.Len() != 0 {
			t.Errorf("%d goroutines left", n.owned.Len())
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
// runtime.Goexit ends the walk, logged; the node is disconnected and goes
// on.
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
				if s := n.DeliveryStats(); s.RetryDecisionsAbandoned != 0 {
					t.Errorf("stats %+v", s)
				}
				if err := n.Close(context.Background()); err != nil {
					t.Errorf("Close: %v", err)
				}
			})
		})
	}
}
