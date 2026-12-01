// SPDX-License-Identifier: MIT

package sparkplugb

import (
	"errors"
	"fmt"
	"slices"
)

// Trust says on whose authority a piece of identity rests. Sparkplug B
// authenticates no publisher, and MQTT 3.1.1 tells a subscriber nothing about
// one; MQTT 5 carries User Properties, which are the publisher's word unless
// the broker is configured to set them. The values are ordered by how much a
// subscriber can rely on them, from TrustNone to TrustVerified.
//
// Module mqtt5 classifies the claims of a message with this type and checks
// the Trust its application's resolver returns against them.
type Trust uint8

const (
	// TrustNone is the zero value: no identity, or an identity that could
	// not be established.
	TrustNone Trust = iota
	// TrustClaimed is the logical identity of the Sparkplug topic: the
	// group, edge node, device or host ID the publisher wrote. Which client
	// may publish under which IDs is the broker's access control.
	TrustClaimed
	// TrustUnverifiedClaim is an MQTT 5 User Property supplied by the
	// publisher. Any client can send any key and value, and brokers forward
	// them unchanged (MQTT 5.0, 3.3.2.3.7).
	TrustUnverifiedClaim
	// TrustBrokerAttested is an MQTT 5 User Property the broker sets, under
	// a contract the application configured, after removing any of the same
	// key the publisher sent. It is as good as the broker's configuration.
	TrustBrokerAttested
	// TrustVerified is an identity proven by a separately defined
	// mechanism, such as a payload signature. Neither Sparkplug B 3.0 nor
	// this module defines one.
	TrustVerified
)

// String returns "none", "claimed", "unverified-claim", "broker-attested" or
// "verified".
func (t Trust) String() string {
	switch t {
	case TrustNone:
		return "none"
	case TrustClaimed:
		return "claimed"
	case TrustUnverifiedClaim:
		return "unverified-claim"
	case TrustBrokerAttested:
		return "broker-attested"
	case TrustVerified:
		return "verified"
	}
	return fmt.Sprintf("Trust(%d)", uint8(t))
}

// ClaimSource is where a claim of identity was found.
type ClaimSource uint8

const (
	// SourceTopic is an ID of the Sparkplug topic.
	SourceTopic ClaimSource = iota + 1
	// SourceUserProperty is an MQTT 5 User Property.
	SourceUserProperty
)

// String returns "topic" or "user-property".
func (s ClaimSource) String() string {
	switch s {
	case SourceTopic:
		return "topic"
	case SourceUserProperty:
		return "user-property"
	}
	return fmt.Sprintf("ClaimSource(%d)", uint8(s))
}

// Identity is who the application resolved the publisher of a message to
// be, and on what authority.
type Identity struct {
	// Name is the application's name for the publisher.
	Name string
	// Trust is the authority the name rests on.
	Trust Trust
}

// IdentityResult is the result of the resolution of the publisher of a
// message.
type IdentityResult uint8

const (
	// IdentityUnresolved is the zero value: nothing resolved the publisher.
	// The transport cannot (MQTT 3.1.1, mqtt.PahoTransport), has no
	// resolver, or the runtime asked for none (a message it does not decide
	// on, or one that did not decode). It is not a failure, and it never
	// stands for an authenticated publisher.
	IdentityUnresolved IdentityResult = iota
	// IdentityResolved: the transport's resolver named the publisher, with
	// a Trust the message's claims support.
	IdentityResolved
	// IdentityFailed: the resolver failed, panicked, or returned a Trust the
	// message's claims do not support (Err).
	IdentityFailed
)

// String returns "unresolved", "resolved" or "failed".
func (r IdentityResult) String() string {
	switch r {
	case IdentityUnresolved:
		return "unresolved"
	case IdentityResolved:
		return "resolved"
	case IdentityFailed:
		return "failed"
	}
	return fmt.Sprintf("IdentityResult(%d)", uint8(r))
}

// PublisherIdentity is the resolved identity of the publisher of a message,
// next to the IDs its topic claims, at the decision points of the runtimes:
// edge.Command, edge.CommandReport, edge.HostStateReport, NodeRequest and the
// decision events of NodeEvent. A transport that implements
// mqtt.IdentitySubscriber resolves it when the runtime asks, after the
// runtime validated the topic and the payload and before it asks the
// decision; any other transport leaves it unresolved. It is comparable.
type PublisherIdentity struct {
	// Result is the result of the resolution. Identity and Source are set
	// only when it is IdentityResolved, Err only when it is IdentityFailed.
	Result IdentityResult
	// Identity is the resolver's answer.
	Identity Identity
	// Source is the kind of claim Identity.Trust rests on: SourceTopic for
	// TrustClaimed, SourceUserProperty for TrustUnverifiedClaim and
	// TrustBrokerAttested; zero for TrustNone and TrustVerified, which rest
	// on no claim of the message.
	Source ClaimSource
	// Err is why the resolution failed.
	Err error
}

// ErrIdentityRequired is the error of PublisherIdentity.Require for a
// publisher whose identity is unresolved, failed, or rests on a Trust the
// policy does not accept.
var ErrIdentityRequired = errors.New("sparkplugb: publisher identity required")

// Require returns nil when the publisher's identity is resolved with one of
// the Trust levels accept, and an error that wraps ErrIdentityRequired
// otherwise: unresolved, failed (wrapping Err too), or resolved with another
// Trust. TrustNone is never accepted. A decision that requires an identity
// returns this error to refuse:
//
//	AuthorizeCommand: func(_ context.Context, cmd edge.Command) error {
//		return cmd.Publisher.Require(sparkplugb.TrustBrokerAttested)
//	}
func (p PublisherIdentity) Require(accept ...Trust) error {
	switch p.Result {
	case IdentityResolved:
	case IdentityFailed:
		if p.Err == nil {
			return fmt.Errorf("%w: resolution failed", ErrIdentityRequired)
		}
		return fmt.Errorf("%w: resolution failed: %w", ErrIdentityRequired, p.Err)
	default:
		return fmt.Errorf("%w: %s", ErrIdentityRequired, p.Result)
	}
	if p.Identity.Trust == TrustNone || !slices.Contains(accept, p.Identity.Trust) {
		return fmt.Errorf("%w: trust %s not accepted", ErrIdentityRequired, p.Identity.Trust)
	}
	return nil
}
