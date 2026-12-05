// SPDX-License-Identifier: MIT

package edge

import (
	"context"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/internal/fake"
	pb "github.com/otfabric/go-sparkplugb/proto"
	"github.com/otfabric/go-sparkplugb/topic"
)

// blockAt is a Metrics whose OnStateChange to state, or OnPublish of
// msgType, blocks until release is closed, closing entered as it does.
type blockAt struct {
	NopMetrics
	state            State
	msgType          string
	entered, release chan struct{}
}

func (m *blockAt) OnStateChange(_, s State) {
	if m.state != 0 && s == m.state {
		close(m.entered)
		<-m.release
	}
}

func (m *blockAt) OnPublish(mt string, _ time.Duration, _ error) {
	if m.msgType != "" && mt == m.msgType {
		close(m.entered)
		<-m.release
	}
}

// TestCloseBoundsItsCallbacks (C11): the callbacks that Close itself makes
// (OnState and Metrics.OnStateChange with Disconnected and Closed,
// Metrics.OnPublish of the NDEATH) run on the delivery worker, and Close
// waits for them within sparkplugb.MaxCloseDrain only. One that blocks is
// left running and counted, and once it returns no goroutine of the node
// remains. Before v0.12.0 Close called them on its caller's goroutine and
// did not return while one blocked.
func TestCloseBoundsItsCallbacks(t *testing.T) {
	for _, tc := range []struct {
		name string
		set  func(*Config, chan struct{}, chan struct{})
	}{
		{"OnState Disconnected", func(c *Config, entered, release chan struct{}) {
			c.OnState = func(_, s State) {
				if s == Disconnected {
					close(entered)
					<-release
				}
			}
		}},
		{"Metrics.OnStateChange Closed", func(c *Config, entered, release chan struct{}) {
			c.Metrics = &blockAt{state: Closed, entered: entered, release: release}
		}},
		{"Metrics.OnPublish NDEATH", func(c *Config, entered, release chan struct{}) {
			c.Metrics = &blockAt{msgType: topic.NDEATH.String(), entered: entered, release: release}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				entered, release := make(chan struct{}), make(chan struct{})
				cfg := testConfig()
				tc.set(&cfg, entered, release)
				n, err := New(&fake.Transport{}, cfg)
				if err != nil {
					t.Fatal(err)
				}
				ctx := context.Background()
				if err := n.Connect(ctx); err != nil {
					t.Fatal(err)
				}
				if err := n.PublishBirth(ctx, []*pb.Payload_Metric{boolMetric("x", true)}); err != nil {
					t.Fatal(err)
				}
				closed := make(chan error, 1)
				start := time.Now()
				go func() { closed <- n.Close(ctx) }()
				returned := false
				select {
				case err := <-closed:
					returned = true
					if err != nil {
						t.Errorf("Close: %v", err)
					}
					if d := time.Since(start); d != sparkplugb.MaxCloseDrain {
						t.Errorf("Close returned after %v, want MaxCloseDrain", d)
					}
				case <-time.After(10 * sparkplugb.MaxCloseDrain):
					t.Error("Close has not returned while its callback blocks")
				}
				<-entered
				if running, _ := n.owned.Abandoned(); running != 1 {
					t.Errorf("%d goroutines counted as left in application code, want the blocked callback", running)
				}
				close(release)
				if !returned {
					<-closed
				}
				synctest.Wait()
				if l := n.owned.Len(); l != 0 {
					t.Errorf("%d goroutines of the node left once the callback returned", l)
				}
				if running, returned := n.owned.Abandoned(); running != 0 || returned != 1 {
					t.Errorf("abandoned: %d running, %d returned; want 0 and 1", running, returned)
				}
			})
		})
	}
}

// TestNoCallbackOnTransportAfterClose (C7, C11): the transport's goroutine
// hands a command over and returns while its publisher is being resolved,
// off that goroutine; Close returns meanwhile, and no callback is called
// once it has, also when the resolver returns afterwards.
func TestNoCallbackOnTransportAfterClose(t *testing.T) {
	for _, decided := range []bool{false, true} {
		t.Run(map[bool]string{false: "report", true: "decision"}[decided], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				resolving, resolved := make(chan struct{}), make(chan struct{})
				var closed atomic.Bool
				tr := &fake.Transport{NoSettle: true, Resolve: func(string) sparkplugb.PublisherIdentity {
					close(resolving)
					<-resolved
					return sparkplugb.PublisherIdentity{}
				}}
				cfg := testConfig()
				cfg.OnNodeCmd = func(string, []*pb.Payload_Metric) {
					if closed.Load() {
						t.Error("handler called after Close")
					}
				}
				cfg.OnCommand = func(CommandReport) {
					if closed.Load() {
						t.Error("OnCommand called after Close")
					}
				}
				if decided {
					cfg.AuthorizeCommand = func(context.Context, Command) error { return nil }
				}
				n, err := New(tr, cfg)
				if err != nil {
					t.Fatal(err)
				}
				ctx := context.Background()
				if err := n.Connect(ctx); err != nil {
					t.Fatal(err)
				}
				ncmd := topic.Topic{GroupID: "testGroup", Type: topic.NCMD, EdgeNodeID: "testNode"}.String()
				delivered := make(chan struct{})
				go func() {
					defer close(delivered)
					tr.Deliver(tr.Conn(), ncmd, command(t, boolMetric("x", true)))
				}()
				<-resolving
				<-delivered // the transport's goroutine did not wait for the resolver
				if err := n.Close(ctx); err != nil {
					t.Fatal(err)
				}
				closed.Store(true)
				close(resolved)
				synctest.Wait()
				if l := n.owned.Len(); l != 0 {
					t.Errorf("%d goroutines of the node left", l)
				}
			})
		})
	}
}

// TestCloseDrains: Close lets the delivery worker call what was queued
// before it, within sparkplugb.MaxCloseDrain: command handlers behind one
// that takes a while are called, in order, with the transitions of Close
// after them, and nothing is dropped. Before v0.12.0 Close dropped them.
func TestCloseDrains(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var seen []string // on the delivery worker only
		tr := &fake.Transport{NoSettle: true}
		cfg := testConfig()
		cfg.OnNodeCmd = func(string, []*pb.Payload_Metric) {
			if len(seen) == 0 {
				time.Sleep(sparkplugb.MaxCloseDrain / 2)
			}
			seen = append(seen, "NCMD")
		}
		cfg.OnState = func(_, s State) {
			if s == Disconnected || s == Closed {
				seen = append(seen, s.String())
			}
		}
		n, err := New(tr, cfg)
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		if err := n.Connect(ctx); err != nil {
			t.Fatal(err)
		}
		ncmd := topic.Topic{GroupID: "testGroup", Type: topic.NCMD, EdgeNodeID: "testNode"}.String()
		for range 4 {
			tr.Deliver(tr.Conn(), ncmd, command(t, boolMetric("x", true)))
		}
		start := time.Now()
		if err := n.Close(ctx); err != nil {
			t.Fatal(err)
		}
		if d := time.Since(start); d >= sparkplugb.MaxCloseDrain {
			t.Errorf("Close took %v, want the drain only", d)
		}
		want := []string{"NCMD", "NCMD", "NCMD", "NCMD", "disconnected", "closed"}
		if !slices.Equal(seen, want) {
			t.Errorf("called %v, want %v", seen, want)
		}
		if s := n.DeliveryStats(); s.NotificationsDropped != 0 {
			t.Errorf("stats %+v, want nothing dropped", s)
		}
		synctest.Wait()
		if l := n.owned.Len(); l != 0 {
			t.Errorf("%d goroutines of the node left", l)
		}
	})
}

// TestCloseFromCallbackDoesNotWaitForItself (C4): Close called by a
// callback on the delivery worker does not wait for the worker, which is
// that callback: it returns at once, not after sparkplugb.MaxCloseDrain.
func TestCloseFromCallbackDoesNotWaitForItself(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &fake.Transport{NoSettle: true}
		var n *Node
		took := make(chan time.Duration, 1)
		cfg := testConfig()
		cfg.OnNodeCmd = func(string, []*pb.Payload_Metric) {
			start := time.Now()
			if err := n.Close(context.Background()); err != nil {
				t.Errorf("Close: %v", err)
			}
			took <- time.Since(start)
			// Close returned without the callback that called it, which
			// runs on: it is accounted for until it returns.
			if s := n.DeliveryStats(); s.CallbacksLeftRunning != 1 || s.CallbacksAbandoned != 1 {
				t.Errorf("from the callback after Close: CallbacksLeftRunning %d, CallbacksAbandoned %d; want 1, 1", s.CallbacksLeftRunning, s.CallbacksAbandoned)
			}
		}
		n, err := New(tr, cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := n.Connect(context.Background()); err != nil {
			t.Fatal(err)
		}
		ncmd := topic.Topic{GroupID: "testGroup", Type: topic.NCMD, EdgeNodeID: "testNode"}.String()
		tr.Deliver(tr.Conn(), ncmd, command(t, boolMetric("x", true)))
		if d := <-took; d != 0 {
			t.Errorf("Close from a callback took %v, want no wait", d)
		}
		synctest.Wait()
		if n.State() != Closed || n.owned.Len() != 0 {
			t.Errorf("state %s, %d goroutines left", n.State(), n.owned.Len())
		}
		if s := n.DeliveryStats(); s.CallbacksLeftRunning != 0 || s.CallbacksAbandoned != 1 {
			t.Errorf("once the callback returned: CallbacksLeftRunning %d, CallbacksAbandoned %d; want 0, 1", s.CallbacksLeftRunning, s.CallbacksAbandoned)
		}
	})
}

// TestCloseFromCallbackThroughAnotherGoroutine (C4): a callback on the
// delivery worker that calls Close on another goroutine and waits for it
// is not recognised as the worker. Close waits for the worker within
// sparkplugb.MaxCloseDrain, no longer, and accounts for the callback it
// leaves running.
func TestCloseFromCallbackThroughAnotherGoroutine(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &fake.Transport{NoSettle: true}
		var n *Node
		took := make(chan time.Duration, 1)
		cfg := testConfig()
		cfg.OnNodeCmd = func(string, []*pb.Payload_Metric) {
			start := time.Now()
			done := make(chan struct{})
			go func() {
				if err := n.Close(context.Background()); err != nil {
					t.Errorf("Close: %v", err)
				}
				close(done)
			}()
			<-done
			took <- time.Since(start)
			if s := n.DeliveryStats(); s.CallbacksLeftRunning != 1 || s.CallbacksAbandoned != 1 {
				t.Errorf("after Close: CallbacksLeftRunning %d, CallbacksAbandoned %d; want 1, 1", s.CallbacksLeftRunning, s.CallbacksAbandoned)
			}
		}
		n, err := New(tr, cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := n.Connect(context.Background()); err != nil {
			t.Fatal(err)
		}
		ncmd := topic.Topic{GroupID: "testGroup", Type: topic.NCMD, EdgeNodeID: "testNode"}.String()
		tr.Deliver(tr.Conn(), ncmd, command(t, boolMetric("x", true)))
		if d := <-took; d != sparkplugb.MaxCloseDrain {
			t.Errorf("Close through another goroutine took %v, want MaxCloseDrain", d)
		}
		synctest.Wait()
		if s := n.DeliveryStats(); n.owned.Len() != 0 || s.CallbacksLeftRunning != 0 || s.CallbacksAbandoned != 1 {
			t.Errorf("%d goroutines left, CallbacksLeftRunning %d, CallbacksAbandoned %d; want 0, 0, 1", n.owned.Len(), s.CallbacksLeftRunning, s.CallbacksAbandoned)
		}
	})
}

// TestCloseFromAnotherNodesCallback (C4): a callback of node a's delivery
// worker that closes node b, whose worker is held by a callback of its own,
// is not told apart from b's worker: b's Close does not wait for b's
// worker, and counts what that leaves: the callback it runs
// (CallbacksLeftRunning, CallbacksAbandoned) and the notification queued
// behind it (NotificationsDropped).
func TestCloseFromAnotherNodesCallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ta, tb := &fake.Transport{NoSettle: true}, &fake.Transport{NoSettle: true}
		entered, release := make(chan struct{}), make(chan struct{})
		var bCalls atomic.Int32
		cb := testConfig()
		cb.OnNodeCmd = func(string, []*pb.Payload_Metric) {
			if bCalls.Add(1) == 1 {
				close(entered)
				<-release
			}
		}
		b, err := New(tb, cb)
		if err != nil {
			t.Fatal(err)
		}
		took := make(chan time.Duration, 1)
		ca := testConfig()
		ca.OnNodeCmd = func(string, []*pb.Payload_Metric) {
			start := time.Now()
			if err := b.Close(context.Background()); err != nil {
				t.Errorf("Close: %v", err)
			}
			took <- time.Since(start)
		}
		a, err := New(ta, ca)
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		if err := a.Connect(ctx); err != nil {
			t.Fatal(err)
		}
		if err := b.Connect(ctx); err != nil {
			t.Fatal(err)
		}
		ncmd := topic.Topic{GroupID: "testGroup", Type: topic.NCMD, EdgeNodeID: "testNode"}.String()
		tb.Deliver(tb.Conn(), ncmd, command(t, boolMetric("x", true)))
		<-entered
		tb.Deliver(tb.Conn(), ncmd, command(t, boolMetric("y", true)))
		ta.Deliver(ta.Conn(), ncmd, command(t, boolMetric("x", true)))
		if d := <-took; d != 0 {
			t.Errorf("b's Close from a's callback took %v, want no wait", d)
		}
		s := b.DeliveryStats()
		if s.CallbacksLeftRunning != 1 || s.CallbacksAbandoned != 1 || s.NotificationsDropped < 1 {
			t.Errorf("b after Close: CallbacksLeftRunning %d, CallbacksAbandoned %d, NotificationsDropped %d; want 1, 1, at least 1", s.CallbacksLeftRunning, s.CallbacksAbandoned, s.NotificationsDropped)
		}
		close(release)
		synctest.Wait()
		if n := bCalls.Load(); n != 1 {
			t.Errorf("b's OnNodeCmd called %d times, want 1: the second was dropped", n)
		}
		if s := b.DeliveryStats(); b.owned.Len() != 0 || s.CallbacksLeftRunning != 0 || s.CallbacksAbandoned != 1 {
			t.Errorf("b once its callback returned: %d goroutines, CallbacksLeftRunning %d, CallbacksAbandoned %d; want 0, 0, 1", b.owned.Len(), s.CallbacksLeftRunning, s.CallbacksAbandoned)
		}
		if err := a.Close(ctx); err != nil {
			t.Fatal(err)
		}
	})
}
