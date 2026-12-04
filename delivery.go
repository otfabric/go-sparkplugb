// SPDX-License-Identifier: MIT

package sparkplugb

import (
	"errors"
	"time"
)

// ErrDecisionBusy is the error of a decision that the runtime did not ask:
// the decisions that did not return within DecisionTimeout and still run
// are at the runtime's bound (MaxAbandonedDecisions). Such a decision has
// refused. It is the Err of the CommandReport of package edge and of the
// NodeEvent of packages host and app that report it.
var ErrDecisionBusy = errors.New("sparkplugb: decision not asked: too many earlier decisions did not return")

// DefaultDecisionTimeout is how long a runtime waits for a decision
// (edge.Config.AuthorizeCommand, the AuthorizeNode and SessionChecksFor of
// host and app) when its Config sets no DecisionTimeout.
const DefaultDecisionTimeout = 2 * time.Second

// MaxAbandonedDecisions is how many decisions that did not return within
// the DecisionTimeout a runtime lets run at once, over all its connections.
// While that many run, the next decision is not asked: it refuses at once
// with ErrDecisionBusy, so the transport's goroutine is never held by them.
const MaxAbandonedDecisions = 4

// MaxQueuedNotifications is how many notifications a runtime's delivery
// worker holds: calls of the callbacks of the messages it received
// (OnNodeData, OnNodeCmd, Metrics.OnMessage, say) that wait for the
// callbacks before them. A notification beyond it is not delivered, and
// counted in DeliveryStats.NotificationsDropped.
const MaxQueuedNotifications = 1024

// MaxQueuedLogEntries is how many entries a runtime holds for its Logger,
// written by its delivery worker. An entry beyond it is dropped, and counted
// in DeliveryStats.LogEntriesDropped.
const MaxQueuedLogEntries = 1024

// DeliveryStats are the counters of a runtime's delivery of the
// application's code (since v0.11.0).
type DeliveryStats struct {
	// NotificationsDropped counts the callbacks not called: the delivery
	// worker held MaxQueuedNotifications, or Close dropped them.
	NotificationsDropped uint64
	// LogEntriesDropped counts the log entries not written: the Logger's
	// queue held MaxQueuedLogEntries.
	LogEntriesDropped uint64
	// DecisionsAbandoned counts the decisions that did not return within
	// the DecisionTimeout; DecisionsRunning those of them still running.
	DecisionsAbandoned uint64
	DecisionsRunning   int
	// DecisionsNotAsked counts the decisions refused with ErrDecisionBusy.
	DecisionsNotAsked uint64
}
