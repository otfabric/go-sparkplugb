// SPDX-License-Identifier: MIT

package host

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/payload"
	pb "github.com/otfabric/go-sparkplugb/proto"
	"github.com/otfabric/go-sparkplugb/topic"
)

// nodeRig is a connected runtime that records its handler calls, the
// decisions of AuthorizeNode and the facts of OnNodeEvent.
type nodeRig struct {
	a  *App
	tr *mockTransport

	mu        sync.Mutex
	handled   []string
	decisions []sparkplugb.NodeRequest
	events    []sparkplugb.NodeEvent
}

func (r *nodeRig) record(what string) {
	r.mu.Lock()
	r.handled = append(r.handled, what)
	r.mu.Unlock()
}

func (r *nodeRig) snapshot() ([]string, []sparkplugb.NodeRequest, []sparkplugb.NodeEvent) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.handled...), append([]sparkplugb.NodeRequest(nil), r.decisions...), append([]sparkplugb.NodeEvent(nil), r.events...)
}

// kinds returns the kinds of the events recorded, in order.
func (r *nodeRig) kinds() []sparkplugb.NodeEventKind {
	_, _, events := r.snapshot()
	out := make([]sparkplugb.NodeEventKind, 0, len(events))
	for _, e := range events {
		out = append(out, e.Kind)
	}
	return out
}

func (r *nodeRig) has(k sparkplugb.NodeEventKind) (sparkplugb.NodeEvent, bool) {
	_, _, events := r.snapshot()
	for _, e := range events {
		if e.Kind == k {
			return e, true
		}
	}
	return sparkplugb.NodeEvent{}, false
}

func newNodeRig(t *testing.T, decide sparkplugb.NodeAuthorizer, edit func(*Config)) *nodeRig {
	t.Helper()
	r := &nodeRig{tr: newMockTransport()}
	cfg := testConfig()
	cfg.OnNodeBirth = func(g, n string, _ []*pb.Payload_Metric) { r.record("NBIRTH " + n) }
	cfg.OnNodeData = func(g, n string, _ []*pb.Payload_Metric) { r.record("NDATA " + n) }
	cfg.OnNodeDeath = func(g, n string) { r.record("NDEATH " + n) }
	cfg.OnDeviceBirth = func(g, n, d string, _ []*pb.Payload_Metric) { r.record("DBIRTH " + n) }
	cfg.OnDeviceData = func(g, n, d string, _ []*pb.Payload_Metric) { r.record("DDATA " + n) }
	cfg.OnDeviceDeath = func(g, n, d string) { r.record("DDEATH " + n) }
	cfg.OnNodeEvent = func(e sparkplugb.NodeEvent) {
		r.mu.Lock()
		r.events = append(r.events, e)
		r.mu.Unlock()
	}
	if decide != nil {
		cfg.AuthorizeNode = func(ctx context.Context, req sparkplugb.NodeRequest) error {
			r.mu.Lock()
			r.decisions = append(r.decisions, req)
			r.mu.Unlock()
			return decide(ctx, req)
		}
	}
	if edit != nil {
		edit(&cfg)
	}
	a, err := New(r.tr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	a.sessionWait = 20 * time.Millisecond
	r.a = a
	if err := a.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close(context.Background()) })
	return r
}

func nodeMsgTopic(mt topic.MessageType, node, dev string) string {
	return topic.Topic{GroupID: "g1", Type: mt, EdgeNodeID: node, DeviceID: dev}.String()
}

// nodeMessages are a message of each type an edge node publishes.
func nodeMessages(t *testing.T, node string) []struct {
	topic string
	data  []byte
} {
	return []struct {
		topic string
		data  []byte
	}{
		{nodeMsgTopic(topic.NBIRTH, node, ""), sessMsg(0, 100, payload.BdSeqMetric(3), sessInt(t, "x", 1))},
		{nodeMsgTopic(topic.DBIRTH, node, "d1"), sessMsg(1, 101, sessInt(t, "y", 1))},
		{nodeMsgTopic(topic.NDATA, node, ""), sessMsg(2, 102, sessInt(t, "x", 2))},
		{nodeMsgTopic(topic.DDATA, node, "d1"), sessMsg(3, 103, sessInt(t, "y", 2))},
		{nodeMsgTopic(topic.DDEATH, node, "d1"), sessMsg(4, 104)},
		{nodeMsgTopic(topic.NDEATH, node, ""), sessDeath(3)},
	}
}

func ncmds(tr *mockTransport) int {
	n := 0
	for _, p := range tr.getPublished() {
		if strings.Contains(p.Topic, "/NCMD/") {
			n++
		}
	}
	return n
}

// TestAuthorizeNodeRefuseAllSweep refuses every message of every type, in
// order and each alone: nothing reaches a handler, nothing is tracked or
// held, and no rebirth is requested.
func TestAuthorizeNodeRefuseAllSweep(t *testing.T) {
	errNo := errors.New("unknown edge node")
	r := newNodeRig(t, func(context.Context, sparkplugb.NodeRequest) error { return errNo }, nil)
	msgs := nodeMessages(t, "n1")
	for _, m := range msgs {
		r.tr.deliverToAll(m.topic, m.data)
	}
	for i := len(msgs) - 1; i >= 0; i-- { // out of order: data before births
		r.tr.deliverToAll(msgs[i].topic, msgs[i].data)
	}
	time.Sleep(50 * time.Millisecond) // sessionWait and a rebirth request would have passed
	handled, decisions, events := r.snapshot()
	if len(handled) != 0 {
		t.Errorf("handled: %q", handled)
	}
	if len(decisions) != 2*len(msgs) {
		t.Errorf("%d decisions for %d messages", len(decisions), 2*len(msgs))
	}
	if n := ncmds(r.tr); n != 0 {
		t.Errorf("%d rebirth requests to a refused edge node", n)
	}
	if got := r.a.GetNode("g1", "n1"); got != nil {
		t.Errorf("tracked: %+v", got)
	}
	if n, _, _ := held(t, r.a); n != 0 {
		t.Errorf("%d messages held", n)
	}
	for _, e := range events {
		if e.Kind != sparkplugb.EventNodeRefused || !errors.Is(e.Err, errNo) || e.EdgeNodeID != "n1" {
			t.Errorf("event %+v", e)
		}
	}
}

// TestAuthorizeNodeRequests checks what a decision is told and when it is
// asked: each NBIRTH, and the messages of an edge node not tracked, never
// those of a session it admitted.
func TestAuthorizeNodeRequests(t *testing.T) {
	r := newNodeRig(t, func(_ context.Context, req sparkplugb.NodeRequest) error {
		for _, m := range req.Metrics {
			m.Name = nil // a description: the runtime keeps its own copy
		}
		return nil
	}, nil)
	r.tr.deliverToAll(nodeMsgTopic(topic.NDATA, "n1", ""), sessMsg(5, 90)) // before the NBIRTH
	for _, m := range nodeMessages(t, "n1") {
		r.tr.deliverToAll(m.topic, m.data)
	}
	r.tr.deliverToAll(nodeMsgTopic(topic.NBIRTH, "n1", ""), sessMsg(0, 200, payload.BdSeqMetric(4), sessInt(t, "x", 1)))
	_, decisions, _ := r.snapshot()
	if len(decisions) != 3 {
		t.Fatalf("decisions %+v, want the NDATA before the NBIRTH and the two NBIRTHs", decisions)
	}
	if d := decisions[0]; d.Type != topic.NDATA || d.Tracked || d.HasBdSeq || d.Seq != 5 || d.Metrics != nil {
		t.Errorf("first decision %+v", d)
	}
	if d := decisions[1]; d.Type != topic.NBIRTH || d.Tracked || !d.HasBdSeq || d.BdSeq != 3 || len(d.Metrics) != 2 || d.GroupID != "g1" {
		t.Errorf("NBIRTH decision %+v", d)
	}
	if d := decisions[2]; !d.Tracked || d.BdSeq != 4 {
		t.Errorf("second NBIRTH decision %+v", d)
	}
	ns := r.a.GetNode("g1", "n1")
	if ns == nil || ns.Metrics["x"] == nil {
		t.Fatalf("node %+v, want x kept by name", ns)
	}
	if e, ok := r.has(sparkplugb.EventNodeAllowed); !ok || e.Type != topic.NDATA {
		t.Errorf("allowed event %+v", e)
	}
}

// TestAuthorizeNodeRefusedBirthForgets: a refused NBIRTH of a tracked edge
// node makes the runtime forget it.
func TestAuthorizeNodeRefusedBirthForgets(t *testing.T) {
	var refuse atomic.Bool
	r := newNodeRig(t, func(context.Context, sparkplugb.NodeRequest) error {
		if refuse.Load() {
			return errors.New("no longer")
		}
		return nil
	}, nil)
	r.tr.deliverToAll(nodeMsgTopic(topic.NBIRTH, "n1", ""), sessMsg(0, 100, payload.BdSeqMetric(3)))
	r.tr.deliverToAll(nodeMsgTopic(topic.NDATA, "n1", ""), sessMsg(5, 101)) // held, and a reorder wait
	refuse.Store(true)
	r.tr.deliverToAll(nodeMsgTopic(topic.NBIRTH, "n1", ""), sessMsg(0, 200, payload.BdSeqMetric(4)))
	if ns := r.a.GetNode("g1", "n1"); ns != nil {
		t.Errorf("still tracked: %+v", ns)
	}
	if n, _, _ := held(t, r.a); n != 0 {
		t.Errorf("%d held", n)
	}
	r.a.mu.RLock()
	left := len(r.a.sessions) + len(r.a.templates) + len(r.a.reorderTimers) + len(r.a.sessionTimers)
	r.a.mu.RUnlock()
	if left != 0 {
		t.Errorf("%d entries left of the forgotten edge node", left)
	}
}

// TestAuthorizeNodeFailures: a decision that panics or calls
// runtime.Goexit refuses; the connection goes on.
func TestAuthorizeNodeFailures(t *testing.T) {
	t.Run("panic", func(t *testing.T) {
		r := newNodeRig(t, func(context.Context, sparkplugb.NodeRequest) error { panic("decide") }, nil)
		r.tr.deliverToAll(nodeMsgTopic(topic.NBIRTH, "n1", ""), sessMsg(0, 100, payload.BdSeqMetric(3)))
		if handled, _, _ := r.snapshot(); len(handled) != 0 || r.a.GetNode("g1", "n1") != nil {
			t.Errorf("handled %q", handled)
		}
		if e, ok := r.has(sparkplugb.EventNodeDecisionFailed); !ok || e.Err == nil {
			t.Errorf("events %v", r.kinds())
		}
		if r.a.State() != Connected {
			t.Errorf("state %s", r.a.State())
		}
	})
	t.Run("goexit", func(t *testing.T) {
		r := newNodeRig(t, func(context.Context, sparkplugb.NodeRequest) error { runtime.Goexit(); return nil }, nil)
		r.tr.deliverToAll(nodeMsgTopic(topic.NDATA, "n1", ""), sessMsg(1, 100))
		if handled, _, _ := r.snapshot(); len(handled) != 0 || ncmds(r.tr) != 0 {
			t.Errorf("handled %q, %d NCMDs", handled, ncmds(r.tr))
		}
		e, ok := r.has(sparkplugb.EventNodeDecisionFailed)
		if !ok || !errors.Is(e.Err, sparkplugb.ErrCallbackExited) {
			t.Errorf("events %+v", e)
		}
		// The decision ran on a goroutine of its own: the connection, and
		// the transport's goroutine, go on.
		if r.a.State() != Connected {
			t.Errorf("state %s, want connected", r.a.State())
		}
	})
}

// TestAuthorizeNodeLate: a decision that allows after Close or the end of
// the connection has refused, and its context ended with it.
func TestAuthorizeNodeLate(t *testing.T) {
	for _, end := range []string{"disconnect", "close", "lost"} {
		t.Run(end, func(t *testing.T) {
			entered, release, decided := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var ctxErr atomic.Value
			r := newNodeRig(t, func(ctx context.Context, _ sparkplugb.NodeRequest) error {
				close(entered)
				<-release
				ctxErr.Store(fmt.Sprint(ctx.Err()))
				close(decided)
				return nil
			}, nil)
			done := make(chan struct{})
			go func() {
				defer close(done)
				r.tr.deliverToAll(nodeMsgTopic(topic.NBIRTH, "n1", ""), sessMsg(0, 100, payload.BdSeqMetric(3)))
			}()
			<-entered
			switch end {
			case "disconnect":
				_ = r.a.Disconnect(context.Background())
			case "close":
				_ = r.a.Close(context.Background())
			case "lost":
				r.a.makeConnLostHandler(r.a.gen)(errors.New("gone"))
			}
			close(release)
			<-done
			<-decided // the decision runs on a goroutine of its own
			if handled, _, _ := r.snapshot(); len(handled) != 0 || r.a.GetNode("g1", "n1") != nil {
				t.Errorf("handled %q", handled)
			}
			// Close ends the decision, and its fact can come once Close has
			// stopped the delivery worker: then it is dropped and counted,
			// not delivered on the transport's goroutine (since v0.12.0).
			e, ok := r.has(sparkplugb.EventNodeDecisionEnded)
			dropped := end == "close" && !ok && r.a.NodeEventsDropped() == 1
			if !dropped && (!ok || !errors.Is(e.Err, sparkplugb.ErrDecisionEnded)) {
				t.Errorf("events %v, %d dropped", r.kinds(), r.a.NodeEventsDropped())
			}
			if ctxErr.Load() != context.Canceled.Error() {
				t.Errorf("decision context %v", ctxErr.Load())
			}
		})
	}
}

// TestNodeEvents checks the facts of a real exchange: each with its edge
// node, message and session.
func TestNodeEvents(t *testing.T) {
	r := newNodeRig(t, nil, nil)
	r.tr.deliverToAll(nodeMsgTopic(topic.NBIRTH, "n1", ""), sessMsg(0, 100, payload.BdSeqMetric(3)))
	r.tr.deliverToAll(nodeMsgTopic(topic.NDATA, "n1", ""), sessMsg(5, 101))    // gap: held, rebirth
	r.tr.deliverToAll(nodeMsgTopic(topic.NDATA, "n1", ""), []byte{0xff, 0xff}) // malformed
	r.tr.deliverToAll("spBv1.0/g1", nil)                                       // topic that does not parse
	r.tr.deliverToAll(nodeMsgTopic(topic.NDEATH, "n1", ""), sessDeath(9))      // another bdSeq
	r.tr.deliverToAll(nodeMsgTopic(topic.NDATA, "n2", ""), sessMsg(1, 50))     // unknown node
	// Both requests reported: each goroutine reports its request after the
	// transport took the NCMD, so two NCMDs do not mean two events yet.
	waitFor(t, func() bool {
		_, _, events := r.snapshot()
		requested := 0
		for _, e := range events {
			if e.Kind == sparkplugb.EventRebirthRequested {
				requested++
			}
		}
		return requested >= 2 && ncmds(r.tr) >= 2
	})
	gap, ok := r.has(sparkplugb.EventSeqGap)
	if !ok || gap.Seq != 5 || gap.Expected != 1 || gap.BdSeq != 3 || !gap.HasBdSeq || gap.Type != topic.NDATA || gap.EdgeNodeID != "n1" {
		t.Errorf("seq gap %+v", gap)
	}
	if e, ok := r.has(sparkplugb.EventMalformed); !ok || e.Err == nil || e.Type != topic.NDATA {
		t.Errorf("malformed %+v", e)
	}
	if e, ok := r.has(sparkplugb.EventBdSeqMismatch); !ok || e.BdSeq != 9 || e.Expected != 3 {
		t.Errorf("bdSeq mismatch %+v", e)
	}
	_, _, events := r.snapshot()
	reasons := map[sparkplugb.RebirthReason]bool{}
	topicErr := false
	for _, e := range events {
		if e.Kind == sparkplugb.EventRebirthRequested {
			reasons[e.Reason] = true
			if e.Type != topic.NCMD || e.Err != nil {
				t.Errorf("rebirth request %+v", e)
			}
		}
		if e.Kind == sparkplugb.EventMalformed && e.GroupID == "" && errors.Is(e.Err, topic.ErrInvalidTopic) {
			topicErr = true
		}
	}
	if !reasons[sparkplugb.RebirthSeqGap] || !reasons[sparkplugb.RebirthUnknownNode] {
		t.Errorf("rebirth reasons %v", reasons)
	}
	if !topicErr {
		t.Error("no event for the topic that does not parse")
	}
	// A second gap of n1 within the interval is not requested again.
	r.tr.deliverToAll(nodeMsgTopic(topic.NDATA, "n1", ""), sessMsg(7, 102))
	if e, ok := r.has(sparkplugb.EventRebirthNotRequested); !ok || e.Reason != sparkplugb.RebirthSeqGap {
		t.Errorf("not requested %+v", e)
	}
}

// TestNodeEventsLateBirthAndTemplates: a late NBIRTH, and a template that
// breaks Sparkplug.
func TestNodeEventsLateBirthAndTemplates(t *testing.T) {
	r := newNodeRig(t, nil, nil)
	r.tr.deliverToAll(nodeMsgTopic(topic.NBIRTH, "n1", ""), sessMsg(0, 100, payload.BdSeqMetric(5)))
	r.tr.deliverToAll(nodeMsgTopic(topic.NDEATH, "n1", ""), sessDeath(5))
	r.tr.deliverToAll(nodeMsgTopic(topic.NBIRTH, "n1", ""), sessMsg(0, 101, payload.BdSeqMetric(5)))
	if e, ok := r.has(sparkplugb.EventLateBirth); !ok || e.BdSeq != 5 || !e.HasBdSeq {
		t.Errorf("late birth %+v (%v)", e, r.kinds())
	}
	inst := &pb.Payload_Metric{
		Name:     strPtr("t"),
		Datatype: dtPtr(pb.DataType_Template),
		Value: &pb.Payload_Metric_TemplateValue{TemplateValue: &pb.Payload_Template{
			TemplateRef: strPtr("missing"), IsDefinition: new(bool),
		}},
	}
	r.tr.deliverToAll(nodeMsgTopic(topic.NBIRTH, "n2", ""), sessMsg(0, 100, payload.BdSeqMetric(1), inst))
	r.tr.deliverToAll(nodeMsgTopic(topic.NDATA, "n2", ""), sessMsg(1, 101, inst))
	r.tr.deliverToAll(nodeMsgTopic(topic.DBIRTH, "n2", "d"), sessMsg(2, 102, inst))
	r.tr.deliverToAll(nodeMsgTopic(topic.DDATA, "n2", "d"), sessMsg(3, 103, inst))
	n := 0
	_, _, events := r.snapshot()
	for _, e := range events {
		if e.Kind == sparkplugb.EventInvalidTemplate && e.EdgeNodeID == "n2" && e.Err != nil {
			n++
		}
	}
	if n != 4 {
		t.Errorf("%d invalid template events, want 4: %v", n, r.kinds())
	}
}

// TestNodeEventsDrops: what SessionDropMetrics and HeldDropMetrics are told
// is a NodeEvent too, without them.
func TestNodeEventsDrops(t *testing.T) {
	r := newNodeRig(t, nil, nil)
	r.tr.deliverToAll(nodeMsgTopic(topic.NBIRTH, "n1", ""), sessMsg(0, 100, payload.BdSeqMetric(5)))
	r.tr.deliverToAll(nodeMsgTopic(topic.NDATA, "n1", ""), sessMsg(9, 50)) // before the NBIRTH, out of sequence
	if e, ok := r.has(sparkplugb.EventSessionDrop); !ok || e.Type != topic.NDATA {
		t.Errorf("session drop %+v (%v)", e, r.kinds())
	}
	big := bytesData(t, 2, 200, maxHeldBytes-100)
	r.tr.deliverToAll(nodeMsgTopic(topic.NDATA, "n1", ""), big)
	r.tr.deliverToAll(nodeMsgTopic(topic.NDATA, "n1", ""), bytesData(t, 3, 201, 1000))
	if e, ok := r.has(sparkplugb.EventHeldDrop); !ok || e.EdgeNodeID != "n1" {
		t.Errorf("held drop %+v (%v)", e, r.kinds())
	}
}

// TestNodeEventPanicChangesNothing: an observation that panics leaves what
// the runtime does as it is.
func TestNodeEventPanicChangesNothing(t *testing.T) {
	r := newNodeRig(t, nil, func(c *Config) {
		c.OnNodeEvent = func(sparkplugb.NodeEvent) { panic("observer") }
	})
	r.tr.deliverToAll(nodeMsgTopic(topic.NBIRTH, "n1", ""), sessMsg(0, 100, payload.BdSeqMetric(5)))
	r.tr.deliverToAll(nodeMsgTopic(topic.NDATA, "n1", ""), sessMsg(3, 101))
	r.tr.deliverToAll(nodeMsgTopic(topic.NDATA, "n1", ""), sessMsg(1, 102))
	r.tr.deliverToAll(nodeMsgTopic(topic.NDATA, "n1", ""), sessMsg(2, 103))
	ns := r.a.GetNode("g1", "n1")
	if ns == nil || ns.LastSeq != 3 {
		t.Errorf("node %+v, want the held message applied", ns)
	}
	if handled, _, _ := r.snapshot(); len(handled) != 4 {
		t.Errorf("handled %q", handled)
	}
}

// TestHandlerGoexitKeepsConnection: a handler or a Metrics method that calls
// runtime.Goexit ends a goroutine of the delivery worker, not the
// transport's: the connection goes on, and the callbacks after it are
// called (policy 1.8, C10).
func TestHandlerGoexitKeepsConnection(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*Config)
	}{
		{"OnNodeBirth", func(c *Config) { c.OnNodeBirth = func(string, string, []*pb.Payload_Metric) { runtime.Goexit() } }},
		{"Metrics.OnMessage", func(c *Config) { c.Metrics = goexitMetrics{} }},
		{"OnNodeEvent", func(c *Config) { c.OnNodeEvent = func(sparkplugb.NodeEvent) { runtime.Goexit() } }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newNodeRig(t, nil, tc.edit)
			deaths := stateDeaths(r.tr)
			r.tr.deliverToAll(nodeMsgTopic(topic.NBIRTH, "n1", ""), sessMsg(0, 100, payload.BdSeqMetric(5), sessInt(t, "x", 1)))
			r.tr.deliverToAll(nodeMsgTopic(topic.NDATA, "n1", ""), []byte{0xff}) // an event for OnNodeEvent
			r.tr.deliverToAll(nodeMsgTopic(topic.NDATA, "n1", ""), sessMsg(1, 101, sessInt(t, "x", 2)))
			if r.a.State() != Connected || stateDeaths(r.tr) != deaths {
				t.Errorf("state %s, %d STATE deaths: the connection ended", r.a.State(), stateDeaths(r.tr)-deaths)
			}
			if handled, _, _ := r.snapshot(); !slices.Contains(handled, "NDATA n1") {
				t.Errorf("handled %q: the callbacks after the Goexit were not called", handled)
			}
		})
	}
}

type goexitMetrics struct{ NopMetrics }

func (goexitMetrics) OnMessage(string) { runtime.Goexit() }

func stateDeaths(tr *mockTransport) int {
	n := 0
	for _, p := range tr.getPublished() {
		if p.Topic == topic.ForState("testHost") && strings.Contains(string(p.Payload), `"online":false`) {
			n++
		}
	}
	return n
}

// TestCallbackExitedOnStaleConnection: the end of a connection after a
// Goexit is not the end of a later one.
func TestCallbackExitedOnStaleConnection(t *testing.T) {
	r := newNodeRig(t, nil, nil)
	_ = r.a.Disconnect(context.Background())
	if err := r.a.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	r.a.callbackExited(1)
	_ = r.a.disconnect(context.Background(), 1)
	if r.a.State() != Connected {
		t.Errorf("state %s, want the second connection up", r.a.State())
	}
}

// TestDataPathAllocsUnset pins the allocations of an NDATA of a tracked
// edge node with no decision or observation: what the releases since v0.8.0
// added costs nothing unset (allocsNDATA, the count of v0.8.0), but for the
// handoff of a handler to the delivery worker (allocsNDATAHandedOff).
func TestDataPathAllocsUnset(t *testing.T) {
	t.Run("handler", func(t *testing.T) {
		dataPathAllocs(t, func(string, string, []*pb.Payload_Metric) {}, allocsNDATAHandedOff)
	})
	t.Run("none", func(t *testing.T) { dataPathAllocs(t, nil, allocsNDATA) })
}

// dataPathAllocs checks the allocations of an NDATA of a tracked edge node
// with handler as OnNodeData against budget.
func dataPathAllocs(t *testing.T, handler func(string, string, []*pb.Payload_Metric), budget int) {
	tr := newMockTransport()
	cfg := testConfig()
	cfg.OnNodeData = handler
	a, err := New(tr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer a.Close(context.Background())
	nt := nodeMsgTopic(topic.NBIRTH, "n1", "")
	tr.deliverToAll(nt, sessMsg(0, 100, payload.BdSeqMetric(1), sessInt(t, "x", 1)))
	dt := nodeMsgTopic(topic.NDATA, "n1", "")
	msgs := make([][]byte, 256)
	for i := range msgs {
		msgs[i] = sessMsg(uint64(i), 200+uint64(i), sessInt(t, "x", int32(i)))
	}
	seq := 1
	got := testing.AllocsPerRun(200, func() {
		tr.deliverToAll(dt, msgs[seq%256])
		seq++
	})
	if got > float64(budget) {
		t.Errorf("NDATA: %.0f allocations, budget %d", got, budget)
	}
}

// TestConfigFormatRedactsPassword: a printed Config shows no password.
func TestConfigFormatRedactsPassword(t *testing.T) {
	cfg := testConfig()
	cfg.Username, cfg.Password = "u", "s3cret"
	for _, verb := range []string{"%v", "%+v", "%#v"} {
		if got := fmt.Sprintf(verb, cfg); strings.Contains(got, "s3cret") || !strings.Contains(got, "[redacted]") {
			t.Errorf("%s: %s", verb, got)
		}
	}
	cfg.Password = ""
	if got := fmt.Sprintf("%v", cfg); strings.Contains(got, "[redacted]") {
		t.Errorf("no password: %s", got)
	}
}

// The allocations of an NDATA on the unset path at v0.8.0, go1.27.4
// darwin/arm64 (TestDataPathAllocsUnset), and the one more that hands
// OnNodeData to the delivery worker since v0.11.0 (policy 1.8, C12): none
// without a handler.
const (
	allocsNDATA          = 30
	allocsNDATAHandedOff = allocsNDATA + 1
)

// TestAuthorizeNodeNotAsked: messages that are not of an edge node, and a
// payload that does not decode, are not asked about.
func TestAuthorizeNodeNotAsked(t *testing.T) {
	r := newNodeRig(t, func(context.Context, sparkplugb.NodeRequest) error { return errors.New("no") }, nil)
	r.tr.deliverToAll(nodeMsgTopic(topic.NCMD, "n1", ""), sessMsg(0, 1))
	r.tr.deliverToAll(nodeMsgTopic(topic.NBIRTH, "n1", ""), []byte{0xff})
	if _, decisions, _ := r.snapshot(); len(decisions) != 0 {
		t.Errorf("decisions %+v", decisions)
	}
	if e, ok := r.has(sparkplugb.EventMalformed); !ok || e.Type != topic.NBIRTH {
		t.Errorf("events %v", r.kinds())
	}
}

// TestAuthorizeNodeRefusedBirthStopsTimers: forgetting an edge node stops
// the timers the runtime had for it.
func TestAuthorizeNodeRefusedBirthStopsTimers(t *testing.T) {
	var refuse atomic.Bool
	r := newNodeRig(t, func(context.Context, sparkplugb.NodeRequest) error {
		if refuse.Load() {
			return errors.New("no")
		}
		return nil
	}, func(c *Config) { c.ReorderTimeout = time.Hour })
	r.a.sessionWait = time.Hour
	r.tr.deliverToAll(nodeMsgTopic(topic.NBIRTH, "n1", ""), sessMsg(0, 100, payload.BdSeqMetric(3)))
	r.tr.deliverToAll(nodeMsgTopic(topic.NDATA, "n1", ""), sessMsg(5, 101))   // a reorder wait
	r.tr.deliverToAll(nodeMsgTopic(topic.NDATA, "n1", ""), sessMsg(200, 102)) // behind: a wait for an NBIRTH
	r.a.mu.RLock()
	timers := len(r.a.reorderTimers) + len(r.a.sessionTimers)
	r.a.mu.RUnlock()
	if timers != 2 {
		t.Fatalf("%d timers, want a reorder wait and a session wait", timers)
	}
	refuse.Store(true)
	r.tr.deliverToAll(nodeMsgTopic(topic.NBIRTH, "n1", ""), sessMsg(0, 200, payload.BdSeqMetric(4)))
	r.a.mu.RLock()
	timers = len(r.a.reorderTimers) + len(r.a.sessionTimers)
	r.a.mu.RUnlock()
	if timers != 0 {
		t.Errorf("%d timers left", timers)
	}
}

// TestRebirthNotRequestedAtLimit: a rebirth request beyond the requests on
// their way is not made, and reported.
func TestRebirthNotRequestedAtLimit(t *testing.T) {
	r := newNodeRig(t, nil, nil)
	r.a.mu.Lock()
	r.a.rebirthsInFlight = maxRebirthRequests
	r.a.mu.Unlock()
	r.tr.deliverToAll(nodeMsgTopic(topic.NDATA, "n1", ""), sessMsg(1, 100))
	if e, ok := r.has(sparkplugb.EventRebirthNotRequested); !ok || e.Reason != sparkplugb.RebirthUnknownNode || e.Type != topic.NCMD {
		t.Errorf("event %+v (%v)", e, r.kinds())
	}
	r.a.mu.Lock()
	r.a.rebirthsInFlight = 0
	r.a.mu.Unlock()
}
