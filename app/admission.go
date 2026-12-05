// SPDX-License-Identifier: MIT

package app

import (
	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/internal/routine"
	"github.com/otfabric/go-sparkplugb/mqtt"
	"github.com/otfabric/go-sparkplugb/topic"
)

// Admission (since v0.13.0). A message that needs a decision of the
// application before the application applies it (Config.AuthorizeNode for an
// NBIRTH or a message of an edge node the application does not track,
// Config.SessionChecksFor for an NBIRTH) is not decided on the transport's
// goroutine: it goes to the lane of its edge node, a goroutine of the application
// that asks the decision, waits for it within the DecisionTimeout and then
// applies the message. The messages of that edge node that arrive meanwhile
// wait in the lane behind it, in order; those of the other edge nodes are
// applied by the transport's goroutine as they arrive. So the transport's
// goroutine never waits for the application's code, and an edge node whose
// decisions are slow holds back only its own messages.
//
// The lanes are bounded: at most sparkplugb.MaxDecisionLanes edge nodes
// have one at once, each holds at most sparkplugb.MaxQueuedForDecision
// messages, and all of them at most sparkplugb.MaxQueuedForDecisionBytes of
// payload. A message that finds no room is refused unasked, as a decision
// that the decider has no room for is (sparkplugb.ErrDecisionBusy).
//
// Every message is applied under msgMu, by the transport's goroutine or by a
// lane, one at a time, as when the transport's goroutine applied them all:
// applying runs none of the application's code.

// laneMsg is a message that waits in the lane of its edge node.
type laneMsg struct {
	gen     uint64
	t       topic.Topic
	data    []byte
	resolve mqtt.ResolveFunc
}

// lane is the queue of the messages of one edge node that wait for a
// decision, or behind one; its goroutine runs while it has any.
type lane struct {
	msgs []laneMsg
}

// decides reports whether a message may need a decision of the application.
func (a *Application) decides() bool {
	return a.cfg.AuthorizeNode != nil || a.cfg.SessionChecksFor != nil
}

// receive handles a message of connection gen on the transport's goroutine:
// it applies it, unless it needs a decision or its edge node has messages in
// a lane, in which case it queues it in that lane.
func (a *Application) receive(gen uint64, topicStr string, data []byte, resolve mqtt.ResolveFunc) {
	t, err := topic.Parse(topicStr)
	if err != nil {
		a.event(sparkplugb.NodeEvent{Kind: sparkplugb.EventMalformed, Err: err})
		return
	}
	if !a.nopMetrics {
		a.observe("Metrics.OnMessage", func() { a.cfg.Metrics.OnMessage(t.Type.String()) })
	}
	a.msgMu.Lock()
	defer a.msgMu.Unlock()
	if a.decides() && a.queue(gen, t, data, resolve) {
		return
	}
	a.apply(t, data, a.cfg.SessionChecks)
}

// isNodeMessage reports whether a message of type mt is of an edge node, the
// messages a decision is asked about.
func isNodeMessage(mt topic.MessageType) bool {
	switch mt {
	case topic.NBIRTH, topic.NDEATH, topic.DBIRTH, topic.DDEATH, topic.NDATA, topic.DDATA:
		return true
	}
	return false
}

// needsDecision reports whether the message t needs a decision of the
// application before it is applied, and whether its edge node is tracked.
func (a *Application) needsDecision(t topic.Topic) (needs, tracked bool) {
	a.mu.RLock()
	tracked = a.nodes[nodeKey(t.GroupID, t.EdgeNodeID)] != nil
	a.mu.RUnlock()
	switch {
	case a.cfg.AuthorizeNode != nil && (t.Type == topic.NBIRTH || !tracked):
		return true, tracked
	case a.cfg.SessionChecksFor != nil && t.Type == topic.NBIRTH:
		return true, tracked
	}
	return false, tracked
}

// queue queues the message t in the lane of its edge node, and reports
// whether it took it: when its edge node has a lane, or the message needs a
// decision. A message that finds no room is refused. Called with msgMu held.
func (a *Application) queue(gen uint64, t topic.Topic, data []byte, resolve mqtt.ResolveFunc) bool {
	if !isNodeMessage(t.Type) {
		return false
	}
	key := nodeKey(t.GroupID, t.EdgeNodeID)
	a.laneMu.Lock()
	l := a.lanes[key]
	if l == nil {
		needs, _ := a.needsDecision(t)
		if !needs {
			a.laneMu.Unlock()
			return false
		}
		if len(a.lanes) >= sparkplugb.MaxDecisionLanes {
			a.laneMu.Unlock()
			if a.cfg.AuthorizeNode == nil {
				// SessionChecksFor only: its NBIRTH is applied with the
				// default checks, as when it does not answer in time.
				a.logWarn("Config.SessionChecksFor for %s not asked: %d edge nodes wait for decisions: the default SessionChecks apply",
					logNode(t), sparkplugb.MaxDecisionLanes)
				a.decider.Refuse()
				return false
			}
			a.busy(t)
			return true
		}
		if a.lanes == nil {
			a.lanes = make(map[string]*lane)
		}
		l = &lane{}
		a.lanes[key] = l
		a.owned.Go(func(*routine.Run) { a.runLane(key, l) })
	} else if len(l.msgs) >= sparkplugb.MaxQueuedForDecision || a.laneBytes+len(data) > sparkplugb.MaxQueuedForDecisionBytes {
		a.laneMu.Unlock()
		a.busy(t)
		return true
	}
	l.msgs = append(l.msgs, laneMsg{gen: gen, t: t, data: data, resolve: resolve})
	a.laneBytes += len(data)
	a.laneMu.Unlock()
	return true
}

// busy refuses the message t unasked: there is no room for it to wait for
// a decision. The NBIRTH of a tracked edge node is discarded, and the edge
// node kept, and asked for a rebirth once there is room (refused).
func (a *Application) busy(t topic.Topic) {
	a.mu.RLock()
	tracked := a.nodes[nodeKey(t.GroupID, t.EdgeNodeID)] != nil
	a.mu.RUnlock()
	a.decider.Refuse()
	e := sparkplugb.NodeEvent{
		Kind: sparkplugb.EventNodeDecisionFailed, GroupID: t.GroupID, EdgeNodeID: t.EdgeNodeID,
		DeviceID: t.DeviceID, Type: t.Type, Err: sparkplugb.ErrDecisionBusy,
	}
	a.refused(t, tracked, e)
	a.kickEvents()
}

// runLane decides and applies the messages of the lane l of the edge node
// key, in order, until it has none; then it ends, and the next message of
// that edge node that needs a decision starts a lane again.
func (a *Application) runLane(key string, l *lane) {
	for {
		a.laneMu.Lock()
		if len(l.msgs) == 0 {
			delete(a.lanes, key)
			if len(a.lanes) == 0 && a.laneIdle.L != nil {
				a.laneIdle.Broadcast()
			}
			a.laneMu.Unlock()
			return
		}
		m := l.msgs[0]
		l.msgs[0] = laneMsg{}
		l.msgs = l.msgs[1:]
		a.laneBytes -= len(m.data)
		a.laneMu.Unlock()
		a.decideAndApply(m)
		a.askRebirthsWithRoom()
		a.kickEvents()
	}
}

// askRebirthsWithRoom requests a rebirth from each tracked edge node whose
// NBIRTH found no room for its decision (refused), once there is room for
// the next one: the decisions' budget is not spent, and its lane has room,
// or a lane is free. It is called when a decision abandoned returns, when a
// lane has taken a message off, and when a rebirth request is on its way no
// longer (since v0.16.0).
func (a *Application) askRebirthsWithRoom() {
	a.mu.RLock()
	n := len(a.rebirthOnRoom)
	a.mu.RUnlock()
	if n == 0 || !a.decider.HasRoom() {
		return
	}
	a.laneMu.Lock()
	defer a.laneMu.Unlock()
	a.mu.Lock()
	defer a.unlock()
	bytesFree := a.laneBytes < sparkplugb.MaxQueuedForDecisionBytes
	for key, t := range a.rebirthOnRoom {
		if a.nodes[key] == nil {
			delete(a.rebirthOnRoom, key)
			continue
		}
		if l := a.lanes[key]; !bytesFree || l == nil && len(a.lanes) >= sparkplugb.MaxDecisionLanes ||
			l != nil && len(l.msgs) >= sparkplugb.MaxQueuedForDecision {
			continue
		}
		if a.closed || a.rebirthsInFlight >= maxRebirthRequests {
			return // the next request on its way no longer asks again
		}
		delete(a.rebirthOnRoom, key)
		a.askRebirth(t, sparkplugb.RebirthDecisionBusy, "its NBIRTH found no room for a decision")
	}
}

// decideAndApply asks the decisions the message m needs, off the locks,
// and applies it if it is admitted, unless its connection has ended.
func (a *Application) decideAndApply(m laneMsg) {
	a.mu.RLock()
	ended := a.connEndedLocked(m.gen)
	a.mu.RUnlock()
	if ended {
		a.lateDropped.Add(1)
		return
	}
	needs, tracked := a.needsDecision(m.t)
	checks := a.cfg.SessionChecks
	if needs {
		if a.cfg.AuthorizeNode != nil && (m.t.Type == topic.NBIRTH || !tracked) && !a.admits(m.gen, m.t, m.data, m.resolve) {
			return
		}
		if m.t.Type == topic.NBIRTH {
			checks = a.askSessionChecks(m.t)
		}
	}
	a.msgMu.Lock()
	defer a.msgMu.Unlock()
	a.mu.RLock()
	ended = a.connEndedLocked(m.gen)
	a.mu.RUnlock()
	if ended {
		a.lateDropped.Add(1)
		return
	}
	a.apply(m.t, m.data, checks)
}

// waitLanes returns once no edge node has a lane: for the tests, which look
// at what a message did once it was delivered.
func (a *Application) waitLanes() {
	a.laneMu.Lock()
	defer a.laneMu.Unlock()
	if a.laneIdle.L == nil {
		a.laneIdle.L = &a.laneMu
	}
	for len(a.lanes) > 0 {
		a.laneIdle.Wait()
	}
}
