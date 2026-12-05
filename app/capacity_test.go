// SPDX-License-Identifier: MIT

package app

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/internal/fake"
	"github.com/otfabric/go-sparkplugb/payload"
	"github.com/otfabric/go-sparkplugb/topic"
)

// capacityEvents records the events of the tests below.
type capacityEvents struct {
	mu sync.Mutex
	es []sparkplugb.NodeEvent
}

func (c *capacityEvents) add(e sparkplugb.NodeEvent) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.es = append(c.es, e)
}

// count returns the number of events of kind k about node with err (or
// reason r, for the rebirth events).
func (c *capacityEvents) count(k sparkplugb.NodeEventKind, node string, err error, r sparkplugb.RebirthReason) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, e := range c.es {
		if e.Kind == k && e.EdgeNodeID == node && (err == nil || errors.Is(e.Err, err)) && e.Reason == r {
			n++
		}
	}
	return n
}

// rebirthsTo returns the rebirth requests published to node.
func rebirthsTo(tr *fake.Transport, node string) int {
	return len(tr.Published(func(p fake.Pub) bool { return p.Topic == nodeMsgTopic(topic.NCMD, node, "") }))
}

// checkKept fails unless node is tracked with the session of bdSeq.
func checkKept(t *testing.T, a *Application, node string, bdSeq uint64) {
	t.Helper()
	ns := a.GetNode("g1", node)
	if ns == nil {
		t.Fatalf("edge node %s not tracked", node)
	}
	if ns.BdSeq != bdSeq {
		t.Errorf("edge node %s has the session of bdSeq %d, want %d", node, ns.BdSeq, bdSeq)
	}
}

// An NBIRTH of a tracked edge node that finds the decisions' budget spent
// (ErrDecisionBusy) is discarded: the edge node and its session are kept,
// and a rebirth is requested from it once a decision returns; its next
// NBIRTH is decided as any other.
func TestTrackedNodeKeptWhileDecisionsAreBusy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var once sync.Once
		open := func() { once.Do(func() { close(release) }) }
		defer open()
		var ev capacityEvents
		a, tr := admissionRig(t, func(c *Config) {
			c.AuthorizeNode = func(_ context.Context, req sparkplugb.NodeRequest) error {
				if req.EdgeNodeID != "kept" {
					<-release // past DecisionTimeout
				}
				return nil
			}
			c.OnNodeEvent = ev.add
		})
		deliverTimed(tr, topic.NBIRTH, "kept", sessMsg(0, 100, payload.BdSeqMetric(1)))
		synctest.Wait()
		checkKept(t, a, "kept", 1)
		for i := range sparkplugb.MaxAbandonedDecisions {
			deliverTimed(tr, topic.NBIRTH, fmt.Sprintf("other%d", i), sessMsg(0, 100, payload.BdSeqMetric(1)))
		}
		time.Sleep(sparkplugb.DefaultDecisionTimeout + time.Second)
		synctest.Wait()
		deliverTimed(tr, topic.NBIRTH, "kept", sessMsg(0, 200, payload.BdSeqMetric(2)))
		synctest.Wait()
		checkKept(t, a, "kept", 1)
		if n := ev.count(sparkplugb.EventNodeDecisionFailed, "kept", sparkplugb.ErrDecisionBusy, 0); n != 1 {
			t.Errorf("%d ErrDecisionBusy events, want 1", n)
		}
		if n := rebirthsTo(tr, "kept"); n != 0 {
			t.Errorf("%d rebirth requests while the budget is spent", n)
		}
		// The session goes on meanwhile.
		deliverTimed(tr, topic.NDATA, "kept", sessMsg(1, 101))
		synctest.Wait()
		if ns := a.GetNode("g1", "kept"); ns == nil || ns.LastSeq != 1 {
			t.Errorf("NDATA of the kept session not applied: %+v", ns)
		}

		open()
		synctest.Wait()
		if n := rebirthsTo(tr, "kept"); n != 1 {
			t.Fatalf("%d rebirth requests once the decisions returned, want 1", n)
		}
		if n := ev.count(sparkplugb.EventRebirthRequested, "kept", nil, sparkplugb.RebirthDecisionBusy); n != 1 {
			t.Errorf("%d rebirth events with RebirthDecisionBusy, want 1", n)
		}
		deliverTimed(tr, topic.NBIRTH, "kept", sessMsg(0, 300, payload.BdSeqMetric(2)))
		synctest.Wait()
		checkKept(t, a, "kept", 2)
		if n := rebirthsTo(tr, "kept"); n != 1 {
			t.Errorf("%d rebirth requests, want 1", n)
		}
	})
}

// An NBIRTH of a tracked edge node that finds MaxDecisionLanes lanes busy
// is discarded: the edge node is kept, and asked for a rebirth once a lane
// is free.
func TestTrackedNodeKeptWhileTheLanesAreFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var once sync.Once
		open := func() { once.Do(func() { close(release) }) }
		defer open()
		var ev capacityEvents
		a, tr := admissionRig(t, func(c *Config) {
			c.DecisionTimeout = time.Minute
			c.AuthorizeNode = func(_ context.Context, req sparkplugb.NodeRequest) error {
				if req.EdgeNodeID != "kept" {
					<-release // within DecisionTimeout
				}
				return nil
			}
			c.OnNodeEvent = ev.add
		})
		deliverTimed(tr, topic.NBIRTH, "kept", sessMsg(0, 100, payload.BdSeqMetric(1)))
		synctest.Wait()
		for i := range sparkplugb.MaxDecisionLanes {
			deliverTimed(tr, topic.NBIRTH, fmt.Sprintf("other%d", i), sessMsg(0, 100, payload.BdSeqMetric(1)))
		}
		synctest.Wait()
		deliverTimed(tr, topic.NBIRTH, "kept", sessMsg(0, 200, payload.BdSeqMetric(2)))
		synctest.Wait()
		checkKept(t, a, "kept", 1)
		if n := ev.count(sparkplugb.EventNodeDecisionFailed, "kept", sparkplugb.ErrDecisionBusy, 0); n != 1 {
			t.Errorf("%d ErrDecisionBusy events, want 1", n)
		}
		if n := rebirthsTo(tr, "kept"); n != 0 {
			t.Errorf("%d rebirth requests while the lanes are busy", n)
		}
		open()
		synctest.Wait()
		if n := rebirthsTo(tr, "kept"); n != 1 {
			t.Errorf("%d rebirth requests once a lane was free, want 1", n)
		}
	})
}

// An NBIRTH of a tracked edge node that finds its own lane full is
// discarded: the edge node is kept, and asked for a rebirth once its lane
// has room.
func TestTrackedNodeKeptWhileItsLaneIsFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var once sync.Once
		open := func() { once.Do(func() { close(release) }) }
		defer open()
		var ev capacityEvents
		a, tr := admissionRig(t, func(c *Config) {
			c.DecisionTimeout = time.Minute
			c.AuthorizeNode = func(_ context.Context, req sparkplugb.NodeRequest) error {
				if req.BdSeq == 2 {
					<-release
				}
				return nil
			}
			c.OnNodeEvent = ev.add
		})
		deliverTimed(tr, topic.NBIRTH, "kept", sessMsg(0, 100, payload.BdSeqMetric(1)))
		synctest.Wait()
		deliverTimed(tr, topic.NBIRTH, "kept", sessMsg(0, 200, payload.BdSeqMetric(2)))
		synctest.Wait() // its decision runs: the lane holds none of its messages
		for i := range sparkplugb.MaxQueuedForDecision {
			deliverTimed(tr, topic.NDATA, "kept", sessMsg(uint64(i+1), 201))
		}
		deliverTimed(tr, topic.NBIRTH, "kept", sessMsg(0, 300, payload.BdSeqMetric(3)))
		synctest.Wait()
		checkKept(t, a, "kept", 1)
		if n := ev.count(sparkplugb.EventNodeDecisionFailed, "kept", sparkplugb.ErrDecisionBusy, 0); n != 1 {
			t.Errorf("%d ErrDecisionBusy events, want 1", n)
		}
		if n := rebirthsTo(tr, "kept"); n != 0 {
			t.Errorf("%d rebirth requests while its lane is full", n)
		}
		open()
		synctest.Wait()
		if n := rebirthsTo(tr, "kept"); n != 1 {
			t.Errorf("%d rebirth requests once its lane had room, want 1", n)
		}
	})
}

// askRebirthsWithRoom keeps a request while there is no room for it, or
// while maxRebirthRequests are on their way, and forgets that of an edge
// node no longer tracked.
func TestRebirthsWithRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, tr := admissionRig(t, func(c *Config) {
			c.AuthorizeNode = func(context.Context, sparkplugb.NodeRequest) error { return nil }
		})
		deliverTimed(tr, topic.NBIRTH, "kept", sessMsg(0, 100, payload.BdSeqMetric(1)))
		synctest.Wait()
		kept := topic.Topic{GroupID: "g1", EdgeNodeID: "kept", Type: topic.NBIRTH}
		pending := func() int {
			a.mu.RLock()
			defer a.mu.RUnlock()
			return len(a.rebirthOnRoom)
		}
		a.mu.Lock()
		a.rebirthOnRoom = map[string]topic.Topic{
			nodeKey("g1", "kept"): kept,
			nodeKey("g1", "gone"): {GroupID: "g1", EdgeNodeID: "gone", Type: topic.NBIRTH},
		}
		a.rebirthsInFlight = maxRebirthRequests
		a.unlock()
		a.laneMu.Lock()
		a.laneBytes = sparkplugb.MaxQueuedForDecisionBytes
		a.laneMu.Unlock()

		a.askRebirthsWithRoom() // no room in bytes
		if n := pending(); n != 1 {
			t.Errorf("%d pending, want 1: the untracked edge node's is forgotten", n)
		}
		a.laneMu.Lock()
		a.laneBytes = 0
		a.laneMu.Unlock()
		a.askRebirthsWithRoom() // maxRebirthRequests on their way
		if n := pending(); n != 1 || rebirthsTo(tr, "kept") != 0 {
			t.Errorf("%d pending, %d requested: want it kept", n, rebirthsTo(tr, "kept"))
		}
		a.mu.Lock()
		a.rebirthsInFlight = 0
		a.unlock()
		a.askRebirthsWithRoom()
		synctest.Wait()
		if n := pending(); n != 0 || rebirthsTo(tr, "kept") != 1 {
			t.Errorf("%d pending, %d requested: want it requested", n, rebirthsTo(tr, "kept"))
		}
		// Forgetting the edge node forgets its request.
		a.mu.Lock()
		a.rebirthOnRoom[nodeKey("g1", "kept")] = kept
		a.forget(nodeKey("g1", "kept"))
		a.unlock()
		if n := pending(); n != 0 {
			t.Errorf("%d pending after forget", n)
		}
	})
}

// A refused NBIRTH of a tracked edge node still makes the application forget it
// (SECURITY.md): only an NBIRTH that found no room for its decision keeps
// it.
func TestRefusedBirthStillForgets(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, tr := admissionRig(t, func(c *Config) {
			c.AuthorizeNode = func(_ context.Context, req sparkplugb.NodeRequest) error {
				if req.BdSeq == 2 {
					return errors.New("refused")
				}
				return nil
			}
		})
		deliverTimed(tr, topic.NBIRTH, "n", sessMsg(0, 100, payload.BdSeqMetric(1)))
		synctest.Wait()
		checkKept(t, a, "n", 1)
		deliverTimed(tr, topic.NBIRTH, "n", sessMsg(0, 200, payload.BdSeqMetric(2)))
		synctest.Wait()
		if a.GetNode("g1", "n") != nil {
			t.Error("a refused NBIRTH left the edge node tracked")
		}
		if n := rebirthsTo(tr, "n"); n != 0 {
			t.Errorf("%d rebirth requests after a refusal", n)
		}
	})
}
