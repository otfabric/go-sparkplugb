// SPDX-License-Identifier: MIT

package app

import (
	"context"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/internal/callback"
	"github.com/otfabric/go-sparkplugb/internal/deliver"
	"github.com/otfabric/go-sparkplugb/internal/routine"
	"github.com/otfabric/go-sparkplugb/topic"
)

// testNew, set by the tests of the package only, is called with each new
// runtime.
var testNew func(*Application)

// initDelivery sets up the delivery workers and the decisions of a new
// application (policy 1.8; the
// worker of the facts, policy 1.11).
func (a *Application) initDelivery() {
	a.worker = deliver.New(&a.owned, sparkplugb.MaxQueuedNotifications, sparkplugb.MaxQueuedNotificationBytes, func(name string, f func()) {
		callback.Run(a.cfg.Logger, name, f)
	})
	a.facts = deliver.NewFacts(&a.owned, sparkplugb.MaxQueuedNotifications, sparkplugb.MaxQueuedFactBytes, func(name string, f func()) {
		callback.Run(a.cfg.Logger, name, f)
	})
	a.decider = deliver.NewDecider(&a.owned, sparkplugb.MaxAbandonedDecisions)
	a.decider.OnRoom(a.askRebirthsWithRoom)
	a.decisionTimeout = a.cfg.DecisionTimeout
	if a.decisionTimeout <= 0 {
		a.decisionTimeout = sparkplugb.DefaultDecisionTimeout
	}
	a.eventsDrain = a.facts.Drain(a.deliverEvents)
	a.stateDrain = a.worker.Drain(a.notify)
	if a.cfg.Logger != sparkplugb.NopLogger() {
		a.logq = deliver.NewLogger(a.worker, a.cfg.Logger, sparkplugb.MaxQueuedLogEntries)
		a.cfg.Logger = a.logq
	}
	_, a.nopMetrics = a.cfg.Metrics.(NopMetrics)
}

// post queues f, the callback name of the message t, whose payload has
// size bytes, for the delivery worker. One that does not fit, in number
// (MaxQueuedNotifications) or in bytes (MaxQueuedNotificationBytes), is
// dropped and counted, and the edge node of t asked for a rebirth
// (RebirthDeliveryOverflow): its NBIRTH gives the application its state
// again.
func (a *Application) post(t topic.Topic, size int, name string, f func()) {
	if a.worker.PushSized(name, size, f) {
		return
	}
	a.mu.Lock()
	a.askRebirth(t, sparkplugb.RebirthDeliveryOverflow, "a callback of its messages was not called: the delivery worker is full")
	a.unlock()
}

// observe queues f, the Metrics method name, for the delivery worker; one
// that does not fit is dropped and counted. Not called for NopMetrics
// (nopMetrics), which has nothing to observe: the caller checks, so that a
// message makes no closure for it.
func (a *Application) observe(name string, f func()) {
	a.worker.Push(name, f)
}

// observeDrop queues f, the Metrics method name that reports a message of t
// dropped, a security-relevant fact, for the worker of the facts; one that
// does not fit is dropped and counted (SecurityEventsDropped).
func (a *Application) observeDrop(name string, t topic.Topic, f func()) {
	a.facts.PushSized(name, deliver.FactSize(t.GroupID, t.EdgeNodeID, t.DeviceID), f)
}

// kickEvents has the worker of the facts deliver those queued for
// Config.OnNodeEvent, from the transport's goroutine. Once Close has stopped
// the worker, nothing delivers them: they are dropped and counted
// (NodeEventsDropped), never delivered on the transport's goroutine.
func (a *Application) kickEvents() {
	if a.cfg.OnNodeEvent != nil && !a.eventsDrain.Kick() {
		a.eventsDropped.Add(uint64(a.events.Discard()))
	}
}

// notifyFrom delivers the queued transitions: on the caller's goroutine, or
// through the delivery worker when ctx is of a goroutine of the application's
// own (routine.Owned), which runs no application code, or of Close
// (routine.Queued), which waits for it within MaxCloseDrain only.
func (a *Application) notifyFrom(ctx context.Context) {
	if routine.Queues(ctx) {
		a.stateDrain.Kick()
		return
	}
	a.notify()
}

// DeliveryStats returns the counters of the application's delivery of the
// application's code (since v0.11.0).
func (a *Application) DeliveryStats() sparkplugb.DeliveryStats {
	running, abandoned, notAsked := a.decider.Stats()
	s := sparkplugb.DeliveryStats{
		NotificationsDropped:    a.worker.Dropped(),
		SecurityEventsDropped:   a.facts.Dropped() + a.eventsDropped.Load(),
		StateTransitionsDropped: a.transitionsDropped.Load(),
		DecisionsAbandoned:      abandoned,
		DecisionsRunning:        running,
		DecisionsNotAsked:       notAsked,
	}
	s.CallbacksLeftRunning, s.CallbacksAbandoned = a.owned.Account()
	if a.logq != nil {
		s.LogEntriesDropped = a.logq.Dropped()
	}
	return s
}
