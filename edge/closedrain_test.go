// SPDX-License-Identifier: MIT

package edge

import (
	"context"
	"slices"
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

// TestNoCallbackOnTransportAfterClose (C7, C11): a command the transport is
// handling when Close is called, and that reaches its report once Close has
// returned, is not reported on the transport's goroutine: the report is
// dropped and counted, and the transport's goroutine returns. Before
// v0.12.0 OnCommand was called on it.
func TestNoCallbackOnTransportAfterClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		resolving, resolved := make(chan struct{}), make(chan struct{})
		reported, hold := make(chan struct{}), make(chan struct{})
		defer close(hold)
		tr := &fake.Transport{Resolve: func(string) sparkplugb.PublisherIdentity {
			close(resolving)
			<-resolved
			return sparkplugb.PublisherIdentity{}
		}}
		cfg := testConfig()
		cfg.OnNodeCmd = func(string, []*pb.Payload_Metric) { t.Error("handler called after Close") }
		cfg.OnCommand = func(CommandReport) {
			close(reported)
			<-hold // the goroutine that calls it is held until the test ends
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
		<-resolving // the transport's goroutine is in the command, past its checks
		if err := n.Close(ctx); err != nil {
			t.Fatal(err)
		}
		dropped := n.DeliveryStats().NotificationsDropped
		close(resolved)
		select {
		case <-delivered:
		case <-reported:
			t.Fatal("OnCommand called on the transport's goroutine after Close")
		}
		if got := n.DeliveryStats().NotificationsDropped - dropped; got != 2 {
			t.Errorf("%d notifications dropped after Close, want the handler's and the report's", got)
		}
		synctest.Wait()
		if l := n.owned.Len(); l != 0 {
			t.Errorf("%d goroutines of the node left", l)
		}
	})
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
	})
}
