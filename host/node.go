// SPDX-License-Identifier: MIT

package host

import (
	"context"
	"errors"
	"fmt"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/internal/callback"
	"github.com/otfabric/go-sparkplugb/internal/deliver"
	"github.com/otfabric/go-sparkplugb/internal/ident"
	"github.com/otfabric/go-sparkplugb/mqtt"
	"github.com/otfabric/go-sparkplugb/payload"
	"github.com/otfabric/go-sparkplugb/topic"
)

// makeHandler returns the handler of the subscriptions of connection gen.
// It runs none of the application's code: the decisions, with the
// resolution of the publisher, are the lanes' (admission.go), the callbacks
// the delivery worker's. A message that arrives once its connection has
// ended, by Disconnect, Close or its loss, or once a later connection
// replaced it, is dropped and counted (lateDropped): the transport may
// still deliver a few that it queued.
func (a *App) makeHandler(gen uint64) mqtt.IdentityHandler {
	return func(topicStr string, data []byte, resolve mqtt.ResolveFunc) {
		a.mu.RLock()
		ended := a.connEndedLocked(gen)
		a.mu.RUnlock()
		if ended {
			// A message delivered late on a connection that has ended
			// (Disconnect, Close, its loss) or that a later one replaced:
			// it is not applied and reaches no callback. A later connection
			// receives what the broker has then.
			a.lateDropped.Add(1)
			return
		}
		a.receive(gen, topicStr, data, resolve)
		a.kickEvents()
	}
}

// MaxQueuedNodeEvents is the most facts that wait for Config.OnNodeEvent:
// while OnNodeEvent does not return, the facts found meanwhile are queued up
// to this number, and those beyond it are not kept, counted by
// NodeEventsDropped.
const MaxQueuedNodeEvents = 1024

// NodeEventsDropped returns the number of facts not delivered to
// Config.OnNodeEvent: MaxQueuedNodeEvents facts, or
// sparkplugb.MaxQueuedFactBytes with it, were waiting for it, or Close
// dropped it, or it came after Close. DeliveryStats.SecurityEventsDropped
// includes them.
func (a *App) NodeEventsDropped() uint64 { return a.eventsDropped.Load() }

// event queues e for Config.OnNodeEvent, delivered by deliverEvents once the
// caller holds none of the runtime's locks. It costs nothing without
// OnNodeEvent.
func (a *App) event(e sparkplugb.NodeEvent) {
	if a.cfg.OnNodeEvent != nil && (a.eventsOff.Load() || !a.events.PushSized(e, deliver.EventSize(e), MaxQueuedNodeEvents, sparkplugb.MaxQueuedFactBytes)) {
		a.eventsDropped.Add(1)
	}
}

// maxEventBatch is how many facts are delivered to Config.OnNodeEvent before
// the worker of the facts goes on with the others (OnSessionDrop,
// OnHeldDrop).
const maxEventBatch = 64

// deliverEvents delivers the queued events to Config.OnNodeEvent, in order,
// maxEventBatch at a time. On the worker of the facts, with none of the
// runtime's locks held.
func (a *App) deliverEvents() {
	if a.cfg.OnNodeEvent == nil {
		return
	}
	more := true // also when OnNodeEvent ends this goroutine (runtime.Goexit)
	defer func() {
		if more {
			a.eventsDrain.Kick()
		}
	}()
	more = a.events.DeliverSome(func(e sparkplugb.NodeEvent) {
		callback.Run(a.cfg.Logger, "Config.OnNodeEvent", func() { a.cfg.OnNodeEvent(e) })
	}, maxEventBatch)
}

// nodeEvent returns an event of kind k about the message t, with the bdSeq
// of the session tracked for its edge node. Called with a.mu held.
func (a *App) nodeEvent(k sparkplugb.NodeEventKind, t topic.Topic) sparkplugb.NodeEvent {
	e := sparkplugb.NodeEvent{Kind: k, GroupID: t.GroupID, EdgeNodeID: t.EdgeNodeID, DeviceID: t.DeviceID, Type: t.Type}
	if ns := a.nodes[nodeKey(t.GroupID, t.EdgeNodeID)]; ns != nil {
		e.BdSeq, e.HasBdSeq = ns.BdSeq, true
	}
	return e
}

// eventErr queues an event of kind k about t with err.
func (a *App) eventErr(k sparkplugb.NodeEventKind, t topic.Topic, err error) {
	if a.cfg.OnNodeEvent == nil {
		return
	}
	a.mu.RLock()
	e := a.nodeEvent(k, t)
	a.mu.RUnlock()
	e.Err = err
	a.event(e)
}

// admits reports whether Config.AuthorizeNode admits the message t of
// connection gen: an NBIRTH, or a message of an edge node the runtime does
// not track (see sparkplugb.NodeRequest). The messages of a tracked edge
// node, and those that are not of an edge node, are not asked about. A
// refused NBIRTH of a tracked edge node makes the runtime forget it.
//
// In order: the message was received, its topic parsed and its payload
// decoded; then the publisher is resolved (resolve), the decision asked, and
// the message dispatched or dropped, with the event of the decision.
func (a *App) admits(gen uint64, t topic.Topic, data []byte, resolve mqtt.ResolveFunc) bool {
	switch t.Type {
	case topic.NBIRTH, topic.NDEATH, topic.DBIRTH, topic.DDEATH, topic.NDATA, topic.DDATA:
	default:
		return true
	}
	key := nodeKey(t.GroupID, t.EdgeNodeID)
	a.mu.RLock()
	tracked := a.nodes[key] != nil
	ctx := a.connCtx
	a.mu.RUnlock()
	if tracked && t.Type != topic.NBIRTH {
		return true
	}
	p, err := payload.Decode(data)
	if err != nil {
		return true // its handler reports it
	}
	req := sparkplugb.NodeRequest{
		GroupID:    t.GroupID,
		EdgeNodeID: t.EdgeNodeID,
		DeviceID:   t.DeviceID,
		Type:       t.Type,
		Tracked:    tracked,
		Seq:        p.GetSeq(),
	}
	if t.Type == topic.NBIRTH || t.Type == topic.NDEATH {
		req.BdSeq, req.HasBdSeq = bdSeqOf(p)
	}
	if t.Type == topic.NBIRTH {
		req.Metrics = cloneSlice(p.Metrics)
	}
	e := sparkplugb.NodeEvent{
		GroupID: t.GroupID, EdgeNodeID: t.EdgeNodeID, DeviceID: t.DeviceID, Type: t.Type,
		BdSeq: req.BdSeq, HasBdSeq: req.HasBdSeq, Seq: req.Seq,
	}

	returned := false
	stage := "mqtt.ResolveFunc"
	defer func() {
		if !returned { // the resolver or the decision called runtime.Goexit
			e.Kind, e.Err = sparkplugb.EventNodeDecisionFailed, fmt.Errorf("sparkplugb: %s: %w", stage, sparkplugb.ErrCallbackExited)
			a.refused(t, tracked, e)
		}
	}()
	stage = "Config.AuthorizeNode"
	var decided error
	var fail *callback.Failure
	// On a goroutine of its own, within the DecisionTimeout, from the lane
	// of the edge node (admission.go), never the transport's goroutine. The
	// transport's resolver (mqtt.ResolveFunc) is part of the decision: it
	// runs within the same deadline and budget (since v0.13.0).
	resolving := true // read only once f has returned or exited
	derr := a.decider.Decide(ctx, a.decisionTimeout, func(dctx context.Context) {
		req.Publisher = ident.Resolve(a.cfg.Logger, resolve)
		resolving = false
		if dctx.Err() != nil { // the deadline or the connection ended meanwhile
			return
		}
		fail = callback.Try("Config.AuthorizeNode", func() { decided = a.cfg.AuthorizeNode(dctx, req) })
	})
	if derr == nil { // f has returned: what it set is ours to read
		e.Publisher = req.Publisher
	}
	returned = true
	switch {
	case errors.Is(derr, deliver.ErrBusy):
		e.Kind, e.Err = sparkplugb.EventNodeDecisionFailed, sparkplugb.ErrDecisionBusy
	case errors.Is(derr, deliver.ErrExited):
		stage := "Config.AuthorizeNode"
		if resolving {
			stage = "mqtt.ResolveFunc"
		}
		e.Kind, e.Err = sparkplugb.EventNodeDecisionFailed, fmt.Errorf("sparkplugb: %s: %w", stage, sparkplugb.ErrCallbackExited)
	case derr != nil:
		e.Kind, e.Err = sparkplugb.EventNodeDecisionEnded, fmt.Errorf("%w: %w", sparkplugb.ErrDecisionEnded, derr)
	case fail != nil:
		callback.Report(a.cfg.Logger, fail)
		e.Kind, e.Err = sparkplugb.EventNodeDecisionFailed, fail
	case decided != nil:
		e.Kind, e.Err = sparkplugb.EventNodeRefused, decided
	default:
		a.mu.RLock()
		ended := a.gen != gen || a.state == Disconnected || a.state == Closed || ctx.Err() != nil
		a.mu.RUnlock()
		if !ended {
			e.Kind = sparkplugb.EventNodeAllowed
			a.event(e)
			return true
		}
		e.Kind, e.Err = sparkplugb.EventNodeDecisionEnded, sparkplugb.ErrDecisionEnded
	}
	a.refused(t, tracked, e)
	return false
}

// refused reports the refusal e of the message t, and forgets the edge node
// of a refused NBIRTH that the runtime tracked. An NBIRTH that found no room
// for its decision (sparkplugb.ErrDecisionBusy) is not a refusal of the
// application: the edge node it would replace is kept, with its session,
// only the NBIRTH is discarded, and a rebirth is requested from the edge
// node once there is room (askRebirthsWithRoom; since v0.16.0).
func (a *App) refused(t topic.Topic, tracked bool, e sparkplugb.NodeEvent) {
	if tracked && t.Type == topic.NBIRTH && errors.Is(e.Err, sparkplugb.ErrDecisionBusy) {
		a.cfg.Logger.Infof("%s from %s not admitted: %v: the edge node is kept, and asked for a rebirth once there is room",
			t.Type, logNode(t), e.Err)
		key := nodeKey(t.GroupID, t.EdgeNodeID)
		a.mu.Lock()
		if a.nodes[key] != nil {
			if a.rebirthOnRoom == nil {
				a.rebirthOnRoom = make(map[string]topic.Topic)
			}
			// The request is made as any other (askRebirth): at most one
			// per rebirthInterval to an edge node.
			a.rebirthOnRoom[key] = topic.Topic{GroupID: t.GroupID, EdgeNodeID: t.EdgeNodeID, Type: topic.NBIRTH}
		}
		a.unlock()
		a.event(e)
		a.askRebirthsWithRoom() // there may be room again already
		return
	}
	a.cfg.Logger.Infof("%s from %s refused: %v", t.Type, logNode(t), e.Err)
	if tracked && t.Type == topic.NBIRTH {
		a.mu.Lock()
		a.forget(nodeKey(t.GroupID, t.EdgeNodeID))
		a.unlock()
	}
	a.event(e)
}

// forget drops everything the runtime keeps of the edge node key: its state,
// the messages it holds of it, its session and templates, its pending
// rebirth requests and timers. Called with a.mu held.
func (a *App) forget(key string) {
	delete(a.nodes, key)
	a.setHeld(key, nil)
	delete(a.sessions, key)
	delete(a.templates, key)
	delete(a.deaths, key)
	delete(a.rebirthAsked, key)
	delete(a.rebirthMissed, key)
	delete(a.rebirthOnRoom, key)
	if t, ok := a.reorderTimers[key]; ok {
		t.Stop()
		delete(a.reorderTimers, key)
	}
	if t, ok := a.sessionTimers[key]; ok {
		t.Stop()
		delete(a.sessionTimers, key)
	}
}
