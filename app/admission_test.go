// SPDX-License-Identifier: MIT

package app

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/internal/fake"
	"github.com/otfabric/go-sparkplugb/payload"
	"github.com/otfabric/go-sparkplugb/topic"
)

// admissionRig is an application on the fake transport, whose deliveries return once
// the handler returned (the transport's goroutine), with AuthorizeNode and
// SessionChecksFor set by the test.
func admissionRig(t *testing.T, edit func(*Config)) (*Application, *fake.Transport) {
	t.Helper()
	tr := &fake.Transport{NoSettle: true}
	cfg := testConfig()
	cfg.Logger = sparkplugb.NopLogger()
	edit(&cfg)
	a, err := New(tr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close(context.Background()) })
	return a, tr
}

// deliverTimed delivers a message on the current connection and returns how
// long the transport's goroutine was held.
func deliverTimed(tr *fake.Transport, mt topic.MessageType, node string, data []byte) time.Duration {
	start := time.Now()
	tr.Deliver(tr.Conn(), nodeMsgTopic(mt, node, ""), data)
	return time.Since(start)
}

// TestDecisionHoldsOnlyItsEdgeNode (C1, C3): while AuthorizeNode is slow for
// the NBIRTH of one edge node (within DecisionTimeout), the transport's
// goroutine is not held: the NBIRTHs of other edge nodes are decided and
// applied meanwhile, and the data of an edge node already tracked is
// applied; the messages of the slow edge node wait behind its decision and
// are applied after it, in order. Before v0.13.0 the transport's goroutine
// waited for every decision, one after another.
func TestDecisionHoldsOnlyItsEdgeNode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		a, tr := admissionRig(t, func(c *Config) {
			c.DecisionTimeout = 10 * time.Second
			c.AuthorizeNode = func(_ context.Context, req sparkplugb.NodeRequest) error {
				if req.EdgeNodeID == "slow" {
					<-release
				}
				return nil
			}
		})
		birth := sessMsg(0, 100, payload.BdSeqMetric(1))
		if d := deliverTimed(tr, topic.NBIRTH, "tracked", birth); d != 0 {
			t.Fatalf("the transport's goroutine was held %v by a decision that returns at once", d)
		}
		synctest.Wait()
		if d := deliverTimed(tr, topic.NBIRTH, "slow", birth); d != 0 {
			t.Errorf("the transport's goroutine was held %v by the slow decision", d)
		}
		if d := deliverTimed(tr, topic.NDATA, "slow", sessMsg(1, 101)); d != 0 {
			t.Errorf("the transport's goroutine was held %v by a message behind the slow decision", d)
		}
		for i, node := range []string{"n1", "n2", "n3"} {
			if d := deliverTimed(tr, topic.NBIRTH, node, birth); d != 0 {
				t.Errorf("NBIRTH %d: the transport's goroutine was held %v", i, d)
			}
		}
		if d := deliverTimed(tr, topic.NDATA, "tracked", sessMsg(1, 101)); d != 0 {
			t.Errorf("NDATA of a tracked edge node: the transport's goroutine was held %v", d)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		for _, node := range []string{"n1", "n2", "n3"} {
			if a.GetNode("g1", node) == nil {
				t.Errorf("edge node %s not applied while another one's decision runs", node)
			}
		}
		if ns := a.GetNode("g1", "tracked"); ns == nil || ns.LastSeq != 1 {
			t.Errorf("the tracked edge node's NDATA not applied while another one's decision runs: %+v", ns)
		}
		if a.GetNode("g1", "slow") != nil {
			t.Error("the slow edge node applied before its decision")
		}
		close(release)
		synctest.Wait()
		if ns := a.GetNode("g1", "slow"); ns == nil || ns.LastSeq != 1 {
			t.Errorf("the slow edge node's NBIRTH and NDATA not applied in order after its decision: %+v", ns)
		}
	})
}

// TestResolverWithinTheDecision (C1, C6): the transport's resolver
// (mqtt.ResolveFunc), the publisher's identity for AuthorizeNode, runs in
// the decision, off the transport's goroutine and within DecisionTimeout: a
// resolver that does not return holds neither the transport's goroutine nor
// the other edge nodes, and its NBIRTH has refused at the deadline. Before
// v0.13.0 it ran on the transport's goroutine, without a deadline.
func TestResolverWithinTheDecision(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var asked atomic.Int32
		var ended atomic.Value
		tr := &fake.Transport{NoSettle: true, Resolve: func(topicStr string) sparkplugb.PublisherIdentity {
			if tp, _ := topic.Parse(topicStr); tp.EdgeNodeID == "stuck" {
				<-release
			}
			return sparkplugb.PublisherIdentity{}
		}}
		cfg := testConfig()
		cfg.Logger = sparkplugb.NopLogger()
		cfg.AuthorizeNode = func(_ context.Context, req sparkplugb.NodeRequest) error {
			asked.Add(1)
			return nil
		}
		cfg.OnNodeEvent = func(e sparkplugb.NodeEvent) {
			if e.EdgeNodeID == "stuck" && e.Kind == sparkplugb.EventNodeDecisionEnded {
				ended.Store(e.Err)
			}
		}
		a, err := New(tr, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer a.Close(context.Background())
		if err := a.Connect(context.Background()); err != nil {
			t.Fatal(err)
		}
		defer close(release)
		birth := sessMsg(0, 100, payload.BdSeqMetric(1))
		if d := deliverTimed(tr, topic.NBIRTH, "stuck", birth); d != 0 {
			t.Errorf("the transport's goroutine was held %v by the resolver", d)
		}
		if d := deliverTimed(tr, topic.NBIRTH, "other", birth); d != 0 {
			t.Errorf("the transport's goroutine was held %v behind the resolver", d)
		}
		synctest.Wait()
		if a.GetNode("g1", "other") == nil {
			t.Error("another edge node not applied while the resolver blocks")
		}
		time.Sleep(sparkplugb.DefaultDecisionTimeout)
		synctest.Wait()
		if err, _ := ended.Load().(error); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("the NBIRTH of the stuck resolver: %v, want refused at the deadline", err)
		}
		if a.GetNode("g1", "stuck") != nil || asked.Load() != 1 {
			t.Errorf("stuck node applied, or AuthorizeNode asked %d times; want only for the other", asked.Load())
		}
	})
}

// TestSessionChecksForOncePerBirth (C1): SessionChecksFor is asked once for
// each NBIRTH, off the transport's goroutine, and its answer applies to the
// messages of that session; a SessionChecksFor that is slow holds only the
// messages of its edge node. Before v0.13.0 it was asked on the transport's
// goroutine for every message.
func TestSessionChecksForOncePerBirth(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var asked atomic.Int32
		a, tr := admissionRig(t, func(c *Config) {
			c.SessionChecksFor = func(_, node string) sparkplugb.SessionChecks {
				asked.Add(1)
				if node == "slow" {
					<-release
				}
				return 0
			}
		})
		birth := sessMsg(0, 100, payload.BdSeqMetric(1))
		if d := deliverTimed(tr, topic.NBIRTH, "slow", birth); d != 0 {
			t.Errorf("the transport's goroutine was held %v by SessionChecksFor", d)
		}
		if d := deliverTimed(tr, topic.NBIRTH, "fast", birth); d != 0 {
			t.Errorf("the transport's goroutine was held %v behind SessionChecksFor", d)
		}
		synctest.Wait()
		for i := range 5 {
			deliverTimed(tr, topic.NDATA, "fast", sessMsg(uint64(1+i), uint64(101+i)))
		}
		synctest.Wait()
		if ns := a.GetNode("g1", "fast"); ns == nil || ns.LastSeq != 5 {
			t.Errorf("edge node fast: %+v, want its NBIRTH and five NDATA applied", ns)
		}
		close(release)
		synctest.Wait()
		if a.GetNode("g1", "slow") == nil {
			t.Error("edge node slow not applied once SessionChecksFor returned")
		}
		if n := asked.Load(); n != 2 {
			t.Errorf("SessionChecksFor asked %d times, want once per NBIRTH (2)", n)
		}
	})
}

// TestDecisionLanesBound (C5): while MaxDecisionLanes edge nodes wait for
// AuthorizeNode, an NBIRTH of another edge node is refused unasked at once
// (ErrDecisionBusy); a message beyond MaxQueuedForDecision behind one
// decision is refused the same way; once the decisions return, the next
// NBIRTH is asked again.
func TestDecisionLanesBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var asked atomic.Int32
		var busy atomic.Int32
		a, tr := admissionRig(t, func(c *Config) {
			c.DecisionTimeout = time.Minute
			c.AuthorizeNode = func(_ context.Context, req sparkplugb.NodeRequest) error {
				asked.Add(1)
				<-release
				return nil
			}
			c.OnNodeEvent = func(e sparkplugb.NodeEvent) {
				if errors.Is(e.Err, sparkplugb.ErrDecisionBusy) {
					busy.Add(1)
				}
			}
		})
		birth := sessMsg(0, 100, payload.BdSeqMetric(1))
		for i := range sparkplugb.MaxDecisionLanes {
			deliverTimed(tr, topic.NBIRTH, "n"+string(rune('a'+i)), birth)
		}
		for i := range sparkplugb.MaxQueuedForDecision {
			deliverTimed(tr, topic.NDATA, "na", sessMsg(uint64(1+i)%256, 101))
		}
		synctest.Wait()
		if d := deliverTimed(tr, topic.NBIRTH, "other", birth); d != 0 {
			t.Errorf("the transport's goroutine was held %v", d)
		}
		deliverTimed(tr, topic.NDATA, "na", sessMsg(70, 101))
		synctest.Wait()
		if n := asked.Load(); n != int32(sparkplugb.MaxDecisionLanes) {
			t.Errorf("AuthorizeNode asked %d times, want %d", n, sparkplugb.MaxDecisionLanes)
		}
		close(release)
		synctest.Wait()
		if n := busy.Load(); n != 2 {
			t.Errorf("%d messages refused busy, want the NBIRTH of the edge node beyond the lanes and the NDATA beyond the lane", n)
		}
		if s := a.DeliveryStats(); s.DecisionsNotAsked != 2 {
			t.Errorf("DecisionsNotAsked %d, want 2", s.DecisionsNotAsked)
		}
		deliverTimed(tr, topic.NBIRTH, "other", birth)
		synctest.Wait()
		if a.GetNode("g1", "other") == nil {
			t.Error("the next NBIRTH was not asked about once the lanes were free")
		}
	})
}

// TestSessionChecksLanesBound (C5): with SessionChecksFor set and no
// AuthorizeNode, an NBIRTH that finds every lane taken is applied at once
// with the default SessionChecks, not asked, and counted.
func TestSessionChecksLanesBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var asked atomic.Int32
		a, tr := admissionRig(t, func(c *Config) {
			c.DecisionTimeout = time.Minute
			c.SessionChecksFor = func(_, _ string) sparkplugb.SessionChecks {
				asked.Add(1)
				<-release
				return 0
			}
		})
		birth := sessMsg(0, 100, payload.BdSeqMetric(1))
		for i := range sparkplugb.MaxDecisionLanes {
			deliverTimed(tr, topic.NBIRTH, "n"+string(rune('a'+i)), birth)
		}
		synctest.Wait()
		if d := deliverTimed(tr, topic.NBIRTH, "other", birth); d != 0 {
			t.Errorf("the transport's goroutine was held %v", d)
		}
		synctest.Wait()
		if a.GetNode("g1", "other") == nil {
			t.Error("the NBIRTH beyond the lanes was not applied")
		}
		if n := asked.Load(); n != int32(sparkplugb.MaxDecisionLanes) {
			t.Errorf("SessionChecksFor asked %d times, want %d", n, sparkplugb.MaxDecisionLanes)
		}
		if s := a.DeliveryStats(); s.DecisionsNotAsked != 1 {
			t.Errorf("DecisionsNotAsked %d, want 1", s.DecisionsNotAsked)
		}
		close(release)
		synctest.Wait()
	})
}

// TestLaneOfAnEndedConnection (C7): the messages that wait in a lane when
// their connection ends are not applied: the one whose decision returns
// after the end, and the one behind it, are dropped and counted.
func TestLaneOfAnEndedConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		a, tr := admissionRig(t, func(c *Config) {
			c.DecisionTimeout = time.Minute
			c.SessionChecksFor = func(_, _ string) sparkplugb.SessionChecks {
				<-release
				return 0
			}
		})
		deliverTimed(tr, topic.NBIRTH, "slow", sessMsg(0, 100, payload.BdSeqMetric(1)))
		deliverTimed(tr, topic.NDATA, "slow", sessMsg(1, 101))
		synctest.Wait()
		tr.Lose(tr.Conn())
		synctest.Wait()
		close(release)
		synctest.Wait()
		a.waitLanes()
		if a.GetNode("g1", "slow") != nil {
			t.Error("the NBIRTH of the ended connection was applied")
		}
		if n := a.lateDropped.Load(); n != 2 {
			t.Errorf("lateDropped %d, want 2", n)
		}
	})
}
