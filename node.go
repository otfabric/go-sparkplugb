// SPDX-License-Identifier: MIT

package sparkplugb

import (
	"context"
	"errors"

	pb "github.com/otfabric/go-sparkplugb/proto"
	"github.com/otfabric/go-sparkplugb/topic"
)

var (
	// ErrDecisionEnded is the error of a decision that allowed after the
	// event that ends it: Close, the end of the connection the message
	// arrived on, or the DecisionTimeout (since v0.11.0). Such a decision has
	// refused. It is the Err of the
	// CommandReport of package edge and of the NodeEvent of packages host and
	// app that report it.
	ErrDecisionEnded = errors.New("sparkplugb: decision returned after it ended")

	// ErrCallbackExited is the error of a callback of the application that
	// called runtime.Goexit, which ends the goroutine it runs on and which
	// nothing can prevent. A decision that exits refuses, and a command
	// handler that does fails; the connection goes on (since v0.11.0). Only
	// the transport's resolver (mqtt.ResolveFunc) runs on the transport's
	// goroutine, whose delivery of messages it ends with it, as far as the
	// runtime can tell: the runtime then ends that connection (see API.md,
	// "Callbacks").
	ErrCallbackExited = errors.New("sparkplugb: a callback called runtime.Goexit")
)

// NodeAuthorizer decides whether a host application (package host) or an
// application (package app) admits an edge node: nil admits, any error
// refuses. It is supplemental: it is asked after the checks of Sparkplug the
// runtime makes, and can only refuse what they let through. Its input is a
// description: changing it changes nothing the runtime does.
//
// It is called on a goroutine of its own, with none of the runtime's locks
// held, after the publisher's resolution (mqtt.ResolveFunc), within one
// DecisionTimeout of the runtime's Config for both. The transport's
// goroutine does not wait for it (since v0.13.0): the message waits in the
// lane of its edge node, with the messages of that edge node that arrive
// after it (MaxDecisionLanes, MaxQueuedForDecision,
// MaxQueuedForDecisionBytes); the other edge nodes go on. It should return
// quickly, and may call the runtime. ctx ends when Close is called,
// the connection the message arrived on ends, or the DecisionTimeout has
// passed. A decision that has not returned by then has refused
// (ErrDecisionEnded), and goes on unwaited for; while MaxAbandonedDecisions
// of them run, the next is not asked and refuses (ErrDecisionBusy). One that
// panics or calls runtime.Goexit refuses too (ErrCallbackExited); since
// v0.11.0 Goexit no longer ends the connection, and the deadline is new.
//
// See NodeRequest for when it is asked and what a refusal does.
type NodeAuthorizer func(ctx context.Context, req NodeRequest) error

// NodeRequest describes the message for which a NodeAuthorizer is asked:
//
//   - every NBIRTH, before it is applied. Allowed, the NBIRTH starts the
//     session of the edge node, which lasts until its NDEATH or its next
//     NBIRTH, which is asked again; the messages of that session are not
//     asked. Refused, the NBIRTH is discarded and the runtime forgets the
//     edge node: its state, the messages it holds of it and its timers. No
//     handler is called for it.
//   - a message of an edge node the runtime does not track (no NBIRTH
//     admitted, or forgotten after a refusal): NDEATH, DBIRTH, DDEATH, NDATA
//     or DDATA, before the runtime keeps anything of it or requests a rebirth
//     from it. Allowed, the message is handled as Sparkplug says for an
//     unknown edge node: held for its NBIRTH, and a rebirth requested.
//     Refused, it is discarded, and nothing is kept or sent.
//
// Sparkplug has no message that refuses an edge node: a refusal is not sent,
// and the edge node goes on publishing. Bound what an edge node may publish
// with the broker's access control.
type NodeRequest struct {
	// GroupID, EdgeNodeID and DeviceID are the IDs of the topic. They are
	// claimed by whoever published the message: neither Sparkplug nor this
	// library authenticates them. Which client may publish under which IDs is
	// the broker's access control.
	GroupID    string
	EdgeNodeID string
	DeviceID   string
	// Type is the message type: topic.NBIRTH, or the type of a message of an
	// edge node the runtime does not track.
	Type topic.MessageType
	// Tracked reports that the runtime tracks the edge node: an NBIRTH of an
	// edge node it admitted before.
	Tracked bool
	// BdSeq is the bdSeq metric of an NBIRTH or NDEATH, when HasBdSeq.
	BdSeq    uint64
	HasBdSeq bool
	// Seq is the seq of the payload, as received.
	Seq uint64
	// Metrics are copies of the metrics of an NBIRTH, nil for any other
	// message.
	Metrics []*pb.Payload_Metric
	// Publisher is the resolved identity of the publisher of the message,
	// next to the IDs its topic claims: resolved once the payload decoded,
	// before the decision. It is IdentityUnresolved with a transport that
	// cannot tell (mqtt.IdentitySubscriber), and never stands for an
	// authenticated publisher then. To require an identity, return the
	// error of Publisher.Require.
	Publisher PublisherIdentity
}

// NodeEventKind is the kind of a NodeEvent.
type NodeEventKind uint8

const (
	// EventNodeAllowed: the NodeAuthorizer admitted the message (stage:
	// decided).
	EventNodeAllowed NodeEventKind = iota + 1
	// EventNodeRefused: the NodeAuthorizer returned Err; the message was
	// discarded.
	EventNodeRefused
	// EventNodeDecisionFailed: the NodeAuthorizer panicked or called
	// runtime.Goexit (Err wraps ErrCallbackExited); the message was
	// discarded.
	EventNodeDecisionFailed
	// EventNodeDecisionEnded: the NodeAuthorizer allowed after Close or the
	// end of the connection (Err is ErrDecisionEnded); the message was
	// discarded.
	EventNodeDecisionEnded
	// EventMalformed: a message whose topic or payload did not decode was
	// ignored (Err). For a topic that did not parse, the IDs and Type are
	// zero.
	EventMalformed
	// EventInvalidTemplate: a template of the message breaks Sparkplug
	// (Err); the message was applied nonetheless.
	EventInvalidTemplate
	// EventSeqGap: a DBIRTH, DDEATH, NDATA or DDATA arrived with Seq while
	// the session expected Expected. It is held for reordering, or the
	// sequence is broken; either way a rebirth follows unless the gap fills.
	EventSeqGap
	// EventBdSeqMismatch: an NDEATH with BdSeq other than Expected, the bdSeq
	// of the session the runtime tracks, was ignored.
	EventBdSeqMismatch
	// EventLateBirth: an NBIRTH with BdSeq, of a session whose NDEATH arrived
	// just before it, was discarded.
	EventLateBirth
	// EventSessionDrop: a message of a session that has ended was dropped,
	// as reported to SessionDropMetrics.
	EventSessionDrop
	// EventHeldDrop: a message held for reordering was dropped to keep the
	// held messages within their bounds, as reported to HeldDropMetrics.
	EventHeldDrop
	// EventRebirthRequested: the runtime handed a rebirth request (an NCMD
	// with Node Control/Rebirth) to the transport for Reason; Err is what the
	// transport returned. It does not say that the edge node received it.
	EventRebirthRequested
	// EventRebirthNotRequested: a rebirth request for Reason was not made:
	// one is pending for the edge node, or too many are on their way.
	EventRebirthNotRequested
)

var nodeEventKindStrings = [...]string{
	"", "node_allowed", "node_refused", "node_decision_failed", "node_decision_ended",
	"malformed", "invalid_template", "seq_gap", "bdseq_mismatch", "late_birth",
	"session_drop", "held_drop", "rebirth_requested", "rebirth_not_requested",
}

func (k NodeEventKind) String() string {
	if int(k) < len(nodeEventKindStrings) && k != 0 {
		return nodeEventKindStrings[k]
	}
	return "unknown"
}

// RebirthReason is why a host application or an application requests a
// rebirth on its own.
type RebirthReason uint8

const (
	// RebirthSeqGap: a message out of sequence, without ReorderTimeout.
	RebirthSeqGap RebirthReason = iota + 1
	// RebirthReorderTimeout: a gap in the sequence that ReorderTimeout did
	// not see filled.
	RebirthReorderTimeout
	// RebirthUnknownNode: a message of an edge node before its NBIRTH.
	RebirthUnknownNode
	// RebirthNoBirth: a message behind the sequence, or an NBIRTH taken for
	// a late one, that no NBIRTH followed.
	RebirthNoBirth
	// RebirthMissed: a request held back while one was pending, made when
	// the NBIRTH that answered that one arrived.
	RebirthMissed
	// RebirthDeliveryOverflow: a callback of a message of the edge node was
	// not called, the delivery worker holding its bound (see DeliveryStats);
	// the rebirth gives the application the state of the node again.
	RebirthDeliveryOverflow
	// RebirthDecisionBusy: an NBIRTH of the edge node, which the runtime
	// tracks, found no room for its decision (ErrDecisionBusy) and was
	// discarded, the edge node kept; the request is made once there is room
	// (since v0.16.0).
	RebirthDecisionBusy
)

var rebirthReasonStrings = [...]string{"", "seq_gap", "reorder_timeout", "unknown_node", "no_birth", "missed", "delivery_overflow", "decision_busy"}

func (r RebirthReason) String() string {
	if int(r) < len(rebirthReasonStrings) && r != 0 {
		return rebirthReasonStrings[r]
	}
	return "unknown"
}

// NodeEvent is a security-relevant fact that a host application or an
// application reports about the edge nodes it receives from, through
// host.Config.OnNodeEvent and app.Config.OnNodeEvent. It is keyed by the edge
// node (GroupID, EdgeNodeID: claimed IDs, see NodeRequest) and, where the
// runtime tracks one, the bdSeq of its session; Type and Seq name the message.
// The IDs have the cardinality of the fleet, and of whatever a publisher
// sends: do not make them metric labels.
type NodeEvent struct {
	Kind       NodeEventKind
	GroupID    string
	EdgeNodeID string
	DeviceID   string
	// Type is the type of the message the event is about; topic.NCMD for a
	// rebirth request.
	Type topic.MessageType
	// BdSeq is the bdSeq of the message (EventBdSeqMismatch,
	// EventLateBirth, an NBIRTH decision) or, otherwise, of the session the
	// runtime tracks for the edge node, when HasBdSeq.
	BdSeq    uint64
	HasBdSeq bool
	// Seq is the seq of the message; Expected the seq the session expected
	// (EventSeqGap) or the bdSeq of the tracked session (EventBdSeqMismatch).
	Seq      uint64
	Expected uint64
	// Reason is set for EventRebirthRequested and EventRebirthNotRequested.
	Reason RebirthReason
	// Err is the error of the event, nil where it has none.
	Err error
	// Publisher is the identity of the publisher that the NodeRequest of a
	// decision had (EventNodeAllowed, EventNodeRefused,
	// EventNodeDecisionFailed, EventNodeDecisionEnded); unresolved for the
	// other kinds, for which the runtime resolves no identity.
	Publisher PublisherIdentity
}
