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

// MaxDecisionTimeout is the largest DecisionTimeout a runtime's Config may
// set: New rejects a larger one with ErrInvalidConfig (since v0.15.0;
// before, any duration was taken, and a decision, or an edge node's
// RetryPolicy, could hold its lane or walk for as long).
const MaxDecisionTimeout = time.Minute

// ErrInvalidConfig is the error of the New of edge, host and app for a
// Config value outside its range (since v0.15.0): a DecisionTimeout above
// MaxDecisionTimeout.
var ErrInvalidConfig = errors.New("sparkplugb: invalid config")

// MaxAbandonedDecisions is how many decisions that did not return within
// the DecisionTimeout a runtime lets run at once, over all its connections.
// While that many run, the next decision is not asked: it refuses at once
// with ErrDecisionBusy, so the lanes that ask them are never held by them.
const MaxAbandonedDecisions = 4

// MaxDecisionLanes is how many edge nodes may have messages waiting for a
// decision of the application at once in a host or app runtime (since
// v0.13.0). A message that needs a decision (AuthorizeNode for an NBIRTH or
// a message of an edge node the runtime does not track, SessionChecksFor for
// an NBIRTH) waits in the lane of its edge node, off the transport's
// goroutine, with the messages of that edge node after it; the transport's
// goroutine goes on with the messages of the other edge nodes. While this
// many edge nodes have a lane, a message of another one that needs
// AuthorizeNode is refused unasked (ErrDecisionBusy), and an NBIRTH that
// needs only SessionChecksFor is applied with the default SessionChecks.
const MaxDecisionLanes = 16

// MaxQueuedForDecision is how many messages the lane of one edge node holds
// (see MaxDecisionLanes); MaxQueuedForDecisionBytes how many bytes of
// payload all the lanes of a runtime hold, and the queue of the edge node's
// commands that wait for AuthorizeCommand. A message beyond either is
// refused unasked (ErrDecisionBusy) (since v0.13.0).
const (
	MaxQueuedForDecision      = 64
	MaxQueuedForDecisionBytes = 4 << 20
)

// MaxQueuedNotifications is how many notifications a runtime's delivery
// worker holds: calls of the callbacks of the messages it received
// (OnNodeData, OnNodeCmd, Metrics.OnMessage, say) that wait for the
// callbacks before them. A notification beyond it is not delivered, and
// counted in DeliveryStats.NotificationsDropped.
const MaxQueuedNotifications = 1024

// MaxQueuedNotificationBytes is how many bytes of message payloads the
// notifications a runtime's delivery worker holds may keep: a callback of a
// message (OnNodeData, OnNodeCmd, say) keeps what was decoded from its
// payload until it is called. A notification that would take the queue
// beyond it is not delivered, and counted in
// DeliveryStats.NotificationsDropped, as one beyond MaxQueuedNotifications
// is, unless nothing is queued: a message larger than this on its own is
// still delivered (since v0.13.0; before, only the number was bounded). A
// command that keeps the transport's mqtt.ResolveFunc too, for its report,
// counts twice: what was decoded, and the message (since v0.17.0).
const MaxQueuedNotificationBytes = 16 << 20

// MaxQueuedFactBytes is about how many bytes the security-relevant facts
// that wait for one consumer may hold, their IDs and the errors the library
// made for them: the facts for OnNodeEvent (host, app; besides their
// MaxQueuedNodeEvents), those for the Metrics (OnSessionDrop, OnHeldDrop) and
// the reports of an edge node (OnCommand, OnHostState, the Metrics.OnConnect
// of a walk), these two at most MaxQueuedNotifications in number too. One
// beyond it is not delivered, and counted in
// DeliveryStats.SecurityEventsDropped, unless none waits (since v0.17.0).
//
// A report of an edge node whose publisher is resolved when it is delivered
// (OnHostState, and OnCommand for a command with no AuthorizeCommand and no
// handler) keeps the transport's mqtt.ResolveFunc until then, and counts as
// holding the message, payload included. What a transport's ResolveFunc
// keeps beyond that is not seen here: package mqtt5 bounds it
// (MaxPublisherMetadataBytes).
const MaxQueuedFactBytes = 4 << 20

// MaxQueuedTransitions is how many state transitions of a runtime wait for
// Metrics.OnStateChange and OnState. Beyond it the oldest is dropped, and
// counted in DeliveryStats.StateTransitionsDropped: the newest, the state the
// runtime is in, is always delivered (since v0.17.0; before, they had no
// bound).
const MaxQueuedTransitions = 1024

// MaxCloseDrain bounds how long the Close of a runtime waits for its two
// delivery workers, together, to call what is queued for them: the callbacks of the
// messages received before Close, the transitions Close makes (OnState,
// Metrics.OnStateChange with Disconnected and Closed), the facts for
// OnNodeEvent and the Logger's entries. What is still queued then is
// dropped and counted, and a callback still running is left running,
// counted (since v0.12.0). Close also returns when its context ends first.
const MaxCloseDrain = time.Second

// MaxQueuedLogEntries is how many entries a runtime holds for its Logger,
// written by its delivery worker. An entry beyond it is dropped, and counted
// in DeliveryStats.LogEntriesDropped.
const MaxQueuedLogEntries = 1024

// DeliveryStats are the counters of a runtime's delivery of the
// application's code (since v0.11.0).
type DeliveryStats struct {
	// NotificationsDropped counts the callbacks not called, those of
	// security-relevant facts apart (SecurityEventsDropped; since v0.17.0,
	// before, they were counted here): the delivery worker held MaxQueuedNotifications, or MaxQueuedNotificationBytes
	// with it, or Close dropped them once
	// MaxCloseDrain had passed, or they came after Close.
	NotificationsDropped uint64
	// SecurityEventsDropped counts the security-relevant facts not
	// delivered (since v0.17.0): of an edge node, the reports for OnCommand
	// and OnHostState and the Metrics.OnConnect of a walk; of a host or
	// application, the facts for OnNodeEvent (NodeEventsDropped, which this
	// includes) and the calls of OnSessionDrop and OnHeldDrop. The worker of
	// the facts held its bound (MaxQueuedNotifications, MaxQueuedNodeEvents,
	// MaxQueuedFactBytes), or Close dropped them once MaxCloseDrain had
	// passed, or they came after Close. The report of a command whose
	// handler Close dropped is counted here, its handler in
	// NotificationsDropped.
	SecurityEventsDropped uint64
	// StateTransitionsDropped counts the state transitions not delivered to
	// Metrics.OnStateChange and OnState (since v0.17.0): MaxQueuedTransitions
	// waited, or Close dropped them once MaxCloseDrain had passed.
	StateTransitionsDropped uint64
	// LogEntriesDropped counts the log entries not written: the Logger's
	// queue held MaxQueuedLogEntries, or Close dropped them once
	// MaxCloseDrain had passed, or they were made after Close.
	LogEntriesDropped uint64
	// DecisionsAbandoned counts the decisions that did not return within
	// the DecisionTimeout; DecisionsRunning those of them still running.
	DecisionsAbandoned uint64
	DecisionsRunning   int
	// DecisionsNotAsked counts the decisions refused with ErrDecisionBusy.
	DecisionsNotAsked uint64
	// TransportWaitsAbandoned counts the waits for a call of the transport
	// on another goroutine that the runtime gave up after
	// MaxTransportWait or the end of its context, and went on without
	// (since v0.13.0): a transport that does not return when its context
	// ends.
	TransportWaitsAbandoned uint64
	// RetryDecisionsAbandoned counts the calls of an edge node's
	// RetryPolicy.ShouldRetry that did not return within the
	// DecisionTimeout, after which the walk stopped (since v0.15.0; before,
	// the default policy decided);
	// RetryDecisionsRunning those of them still running;
	// RetryDecisionsNotAsked the calls not made, the walk stopping (before
	// v0.15.0, the default policy deciding), while MaxAbandonedDecisions of
	// them ran (since v0.14.0). Zero for host and app, which take no
	// RetryPolicy.
	RetryDecisionsAbandoned uint64
	RetryDecisionsRunning   int
	RetryDecisionsNotAsked  uint64
	// RetryDecisionsLate counts the calls of RetryDecisionsAbandoned that
	// have returned since: whatever they answered came after the walk had
	// stopped, and was ignored. RetryDecisionsFailed counts the calls that
	// panicked or called runtime.Goexit within the DecisionTimeout (both
	// since v0.15.0). A configured RetryPolicy that does not answer
	// (abandoned, not asked, failed) stops the walk: the default policy
	// decides only for an edge node that configures none (since v0.15.0;
	// before, it decided in place of the configured one). Zero for host
	// and app.
	RetryDecisionsLate   uint64
	RetryDecisionsFailed uint64
	// CallbacksAbandoned counts the goroutines of the runtime that its
	// Close returned without: those in the application's code then (a
	// callback or Metrics method on the delivery worker, the Logger, a
	// decision, a RetryPolicy or BdSeqStore call, the callback that called
	// Close among them), and, when the context of Close ended first, every
	// other one left. It never decreases. CallbacksLeftRunning counts those
	// of them that have not returned yet; it is never above
	// CallbacksAbandoned, and goes back to 0 once they all have (since
	// v0.15.0; before, Close wrote their number to the Logger only, through
	// the delivery worker, which dropped the entry when the worker was the
	// goroutine left running).
	CallbacksAbandoned   uint64
	CallbacksLeftRunning int
}

// MaxTransportWait bounds how long a runtime waits for a call of its
// transport that another goroutine made, a publish of the edge node before
// its Disconnect or a STATE of the host before its next one, when the
// transport does not return when its context ends (since v0.13.0). The
// runtime then goes on without it, counted
// (DeliveryStats.TransportWaitsAbandoned). PahoTransport returns within
// its PublishTimeout, 5 seconds by default.
const MaxTransportWait = 10 * time.Second
