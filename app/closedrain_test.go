// SPDX-License-Identifier: MIT

package app

import (
	"context"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/internal/fake"
	"github.com/otfabric/go-sparkplugb/payload"
	pb "github.com/otfabric/go-sparkplugb/proto"
	"github.com/otfabric/go-sparkplugb/topic"
)

// blockAt is a Metrics whose OnStateChange to state blocks until release
// is closed, closing entered as it does.
type blockAt struct {
	NopMetrics
	state            State
	entered, release chan struct{}
}

func (m *blockAt) OnStateChange(_, s State) {
	if s == m.state {
		close(m.entered)
		<-m.release
	}
}

// TestCloseBoundsItsCallbacks (C11): the callbacks that Close itself makes
// (OnState and Metrics.OnStateChange with Disconnected and Closed) run on
// the delivery worker, and Close waits for them within
// sparkplugb.MaxCloseDrain only. One that blocks is left running and
// counted, and once it returns no goroutine of the application remains. Before
// v0.12.0 Close called them on its caller's goroutine and did not return
// while one blocked.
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
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				entered, release := make(chan struct{}), make(chan struct{})
				cfg := testConfig()
				tc.set(&cfg, entered, release)
				a, err := New(&fake.Transport{}, cfg)
				if err != nil {
					t.Fatal(err)
				}
				ctx := context.Background()
				if err := a.Connect(ctx); err != nil {
					t.Fatal(err)
				}
				closed := make(chan error, 1)
				start := time.Now()
				go func() { closed <- a.Close(ctx) }()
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
				if running, _ := a.owned.Abandoned(); running != 1 {
					t.Errorf("%d goroutines counted as left in application code, want the blocked callback", running)
				}
				close(release)
				if !returned {
					<-closed
				}
				synctest.Wait()
				if l := a.owned.Len(); l != 0 {
					t.Errorf("%d goroutines of the application left once the callback returned", l)
				}
				if running, returned := a.owned.Abandoned(); running != 0 || returned != 1 {
					t.Errorf("abandoned: %d running, %d returned; want 0 and 1", running, returned)
				}
			})
		})
	}
}

// TestNoCallbackOnTransportAfterClose (C7, C11): an NBIRTH the transport is
// handling when Close is called, and that reaches its decision once Close
// has returned, is refused without asking AuthorizeNode, and its fact is
// dropped and counted, not delivered to OnNodeEvent on the transport's
// goroutine, which returns. Before v0.12.0 AuthorizeNode was asked after
// Close, and OnNodeEvent called on the transport's goroutine.
func TestNoCallbackOnTransportAfterClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		resolving, resolved := make(chan struct{}), make(chan struct{})
		called, hold := make(chan struct{}), make(chan struct{})
		defer close(hold)
		tr := &fake.Transport{Resolve: func(string) sparkplugb.PublisherIdentity {
			close(resolving)
			<-resolved
			return sparkplugb.PublisherIdentity{}
		}}
		var asked atomic.Int32
		cfg := testConfig()
		cfg.AuthorizeNode = func(context.Context, sparkplugb.NodeRequest) error { asked.Add(1); return nil }
		cfg.OnNodeBirth = func(string, string, []*pb.Payload_Metric) { t.Error("OnNodeBirth called after Close") }
		var once atomic.Bool
		cfg.OnNodeEvent = func(sparkplugb.NodeEvent) {
			if once.CompareAndSwap(false, true) {
				close(called)
			}
			<-hold // the goroutine that calls it is held until the test ends
		}
		a, err := New(tr, cfg)
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		if err := a.Connect(ctx); err != nil {
			t.Fatal(err)
		}
		birth, _ := payload.Encode(payload.NewPayload(0, payload.BdSeqMetric(1)))
		nbirth := topic.Topic{GroupID: "g1", Type: topic.NBIRTH, EdgeNodeID: "n1"}.String()
		delivered := make(chan struct{})
		go func() {
			defer close(delivered)
			tr.Deliver(tr.Conn(), nbirth, birth)
		}()
		<-resolving // the transport's goroutine is in the message, past its checks
		if err := a.Close(ctx); err != nil {
			t.Fatal(err)
		}
		close(resolved)
		select {
		case <-delivered:
		case <-called:
			t.Fatal("OnNodeEvent called on the transport's goroutine after Close")
		}
		if n := asked.Load(); n != 0 {
			t.Errorf("AuthorizeNode asked %d times after Close", n)
		}
		if a.NodeEventsDropped() != 1 || a.GetNode("g1", "n1") != nil {
			t.Errorf("%d facts dropped, node %v; want the refusal's fact dropped and no node", a.NodeEventsDropped(), a.GetNode("g1", "n1"))
		}
		synctest.Wait()
		if l := a.owned.Len(); l != 0 {
			t.Errorf("%d goroutines of the application left", l)
		}
	})
}

// TestCloseDrains: Close lets the delivery worker call what was queued
// before it, within sparkplugb.MaxCloseDrain: callbacks behind one that
// takes a while are called, in order, with the transitions of Close after
// them, and nothing is dropped. Before v0.12.0 Close dropped them.
func TestCloseDrains(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var seen []string // on the delivery worker only
		tr := &fake.Transport{NoSettle: true}
		cfg := testConfig()
		cfg.OnNodeData = func(_, _ string, ms []*pb.Payload_Metric) {
			if len(seen) == 0 {
				time.Sleep(sparkplugb.MaxCloseDrain / 2)
			}
			seen = append(seen, "NDATA")
		}
		cfg.OnState = func(_, s State) {
			if s == Disconnected || s == Closed {
				seen = append(seen, s.String())
			}
		}
		a, err := New(tr, cfg)
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		if err := a.Connect(ctx); err != nil {
			t.Fatal(err)
		}
		msg := func(seq uint64) []byte {
			b, _ := payload.Encode(payload.NewPayload(seq, payload.BdSeqMetric(1)))
			return b
		}
		node := func(mt topic.MessageType) string {
			return topic.Topic{GroupID: "g1", Type: mt, EdgeNodeID: "n1"}.String()
		}
		tr.Deliver(tr.Conn(), node(topic.NBIRTH), msg(0))
		for seq := uint64(1); seq <= 4; seq++ {
			tr.Deliver(tr.Conn(), node(topic.NDATA), msg(seq))
		}
		start := time.Now()
		if err := a.Close(ctx); err != nil {
			t.Fatal(err)
		}
		if d := time.Since(start); d >= sparkplugb.MaxCloseDrain {
			t.Errorf("Close took %v, want the drain only", d)
		}
		want := []string{"NDATA", "NDATA", "NDATA", "NDATA", "disconnected", "closed"}
		if !slices.Equal(seen, want) {
			t.Errorf("called %v, want %v", seen, want)
		}
		if s := a.DeliveryStats(); s.NotificationsDropped != 0 {
			t.Errorf("stats %+v, want nothing dropped", s)
		}
		synctest.Wait()
		if l := a.owned.Len(); l != 0 {
			t.Errorf("%d goroutines of the application left", l)
		}
	})
}

// TestCloseFromCallbackDoesNotWaitForItself (C4): Close called by a
// callback on the delivery worker does not wait for the worker, which is
// that callback: it returns at once, not after sparkplugb.MaxCloseDrain.
func TestCloseFromCallbackDoesNotWaitForItself(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &fake.Transport{NoSettle: true}
		var a *Application
		took := make(chan time.Duration, 1)
		cfg := testConfig()
		cfg.OnNodeBirth = func(string, string, []*pb.Payload_Metric) {
			start := time.Now()
			if err := a.Close(context.Background()); err != nil {
				t.Errorf("Close: %v", err)
			}
			took <- time.Since(start)
		}
		a, err := New(tr, cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := a.Connect(context.Background()); err != nil {
			t.Fatal(err)
		}
		birth, _ := payload.Encode(payload.NewPayload(0, payload.BdSeqMetric(1)))
		tr.Deliver(tr.Conn(), topic.Topic{GroupID: "g1", Type: topic.NBIRTH, EdgeNodeID: "n1"}.String(), birth)
		if d := <-took; d != 0 {
			t.Errorf("Close from a callback took %v, want no wait", d)
		}
		synctest.Wait()
		if a.State() != Closed || a.owned.Len() != 0 {
			t.Errorf("state %s, %d goroutines left", a.State(), a.owned.Len())
		}
	})
}
