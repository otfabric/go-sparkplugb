// SPDX-License-Identifier: MIT

package edge

import (
	"context"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/internal/callback"
	"github.com/otfabric/go-sparkplugb/internal/deliver"
	"github.com/otfabric/go-sparkplugb/internal/routine"
)

// testNew, set by the tests of the package only, is called with each new
// node.
var testNew func(*Node)

// initDelivery sets up the delivery workers and the decisions of a new node
// (policy 1.8; the worker of the facts, policy 1.11).
func (n *Node) initDelivery() {
	n.worker = deliver.New(&n.owned, sparkplugb.MaxQueuedNotifications, sparkplugb.MaxQueuedNotificationBytes, func(name string, f func()) {
		callback.Run(n.cfg.Logger, name, f)
	})
	n.facts = deliver.NewFacts(&n.owned, sparkplugb.MaxQueuedNotifications, sparkplugb.MaxQueuedFactBytes, func(name string, f func()) {
		callback.Run(n.cfg.Logger, name, f)
	})
	n.decider = deliver.NewDecider(&n.owned, sparkplugb.MaxAbandonedDecisions)
	n.retryDecider = deliver.NewDecider(&n.owned, sparkplugb.MaxAbandonedDecisions)
	n.decisionTimeout = n.cfg.DecisionTimeout
	if n.decisionTimeout <= 0 {
		n.decisionTimeout = sparkplugb.DefaultDecisionTimeout
	}
	n.stateDrain = n.worker.Drain(n.deliverTransitions)
	if n.cfg.Logger != sparkplugb.NopLogger() {
		n.logq = deliver.NewLogger(n.worker, n.cfg.Logger, sparkplugb.MaxQueuedLogEntries)
		n.cfg.Logger = n.logq
	}
	_, n.nopMetrics = n.cfg.Metrics.(NopMetrics)
}

// observe queues f, the Metrics method name, for the delivery worker; one
// that does not fit is dropped and counted. Not called for NopMetrics
// (nopMetrics), which has nothing to observe: the caller checks, so that a
// message makes no closure for it.
func (n *Node) observe(name string, f func()) {
	n.worker.Push(name, f)
}

// notify delivers the queued state transitions: on the caller's goroutine,
// as the application's code of its run, or through the delivery worker when
// ctx is of a goroutine of the node's own (routine.Owned) or of Close
// (routine.Queued), which then goes on at once.
func (n *Node) notify(ctx context.Context) {
	if routine.Queues(ctx) {
		n.stateDrain.Kick()
		return
	}
	n.deliverTransitions()
}

// DeliveryStats returns the counters of the node's delivery of the
// application's code (since v0.11.0).
func (n *Node) DeliveryStats() sparkplugb.DeliveryStats {
	running, abandoned, notAsked := n.decider.Stats()
	s := sparkplugb.DeliveryStats{
		NotificationsDropped:    n.worker.Dropped(),
		SecurityEventsDropped:   n.facts.Dropped() + n.worker.ReportsLost(),
		StateTransitionsDropped: n.transitionsDropped.Load(),
		DecisionsAbandoned:      abandoned,
		DecisionsRunning:        running,
		DecisionsNotAsked:       notAsked,
	}
	s.TransportWaitsAbandoned = n.transportWaits.Load()
	s.RetryDecisionsRunning, s.RetryDecisionsAbandoned, s.RetryDecisionsNotAsked = n.retryDecider.Stats()
	s.RetryDecisionsLate = n.retryDecider.Late()
	s.RetryDecisionsFailed = n.retryFailed.Load()
	s.CallbacksLeftRunning, s.CallbacksAbandoned = n.owned.Account()
	if n.logq != nil {
		s.LogEntriesDropped = n.logq.Dropped()
	}
	return s
}
