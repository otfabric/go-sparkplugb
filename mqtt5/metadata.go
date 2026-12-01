// SPDX-License-Identifier: MIT

package mqtt5

import (
	"errors"
	"fmt"
	"slices"

	"github.com/otfabric/go-sparkplugb/topic"
)

// Trust says on whose authority a piece of identity rests. MQTT 5 gives a
// subscriber no end-to-end authentication of the publisher: the broker
// forwards the User Properties of a PUBLISH unchanged (MQTT 5.0, 3.3.2.3.7),
// and nothing in a message proves who wrote it. The levels are distinct
// kinds, not a scale that a resolver may climb.
type Trust uint8

const (
	// TrustNone is the zero value: no identity, or an identity that could
	// not be resolved.
	TrustNone Trust = iota
	// TrustClaimed is the logical identity of the Sparkplug topic: the
	// Group, Edge Node and Device IDs, or the host ID of a STATE topic.
	// The publisher chose them; the broker's ACLs may limit who can publish
	// on a topic, which this package cannot see.
	TrustClaimed
	// TrustUnverifiedClaim is a User Property supplied by the publisher. Any
	// client allowed to publish can set any User Property, with any key.
	TrustUnverifiedClaim
	// TrustBrokerAttested is a User Property the broker sets, under a
	// contract the application configured (BrokerContract): the assertion
	// of a trusted intermediary, as far as the broker's configuration holds
	// it. This package cannot check that configuration.
	TrustBrokerAttested
	// TrustVerified is an identity proven by a separately defined mechanism,
	// such as a payload signature. No such mechanism exists for Sparkplug B
	// 3.0.0 over MQTT 5 today: this package never assigns it, and a
	// resolver that returns it fails with ErrUnsupportedTrust.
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

// UserProperty is an MQTT 5 User Property: a UTF-8 key and value. A message
// may carry the same key more than once.
type UserProperty struct {
	Key, Value string
}

// ClaimSource is where a Claim was found.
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

// The keys of the claims of a Sparkplug topic (SourceTopic).
const (
	ClaimGroupID    = "group_id"
	ClaimEdgeNodeID = "edge_node_id"
	ClaimDeviceID   = "device_id"
	ClaimHostID     = "host_id"
)

// Claim is one assertion about the publisher that a message carries, with
// the authority it rests on.
type Claim struct {
	Source ClaimSource
	// Key is ClaimGroupID, ClaimEdgeNodeID, ClaimDeviceID or ClaimHostID for
	// SourceTopic, the property's key for SourceUserProperty.
	Key   string
	Value string
	// Trust is TrustClaimed for SourceTopic; TrustUnverifiedClaim for a User
	// Property, or TrustBrokerAttested when the BrokerContract names its key
	// and the message carries that key once.
	Trust Trust
}

// BrokerContract names the User Properties that the broker, by the
// application's configuration of it, sets on every message it forwards to
// this client, after removing any of the same key that the publisher sent:
// for example a broker plugin that adds the authenticated username of the
// publishing client. Neither MQTT 5 nor Sparkplug defines such a property,
// and nothing in a message shows whether the broker is configured that way:
// configure a contract only for a broker you configured to keep it. A key the
// broker does not own is a publisher's claim, whatever its name.
type BrokerContract struct {
	// AttestedKeys are the keys of the properties the broker sets. A message
	// that carries one of them more than once breaks the contract: none of
	// its occurrences is attested.
	AttestedKeys []string
}

// Metadata is what an MQTT 5 PUBLISH tells a subscriber besides its payload,
// and the identity claims in it.
type Metadata struct {
	Topic     string
	QoS       byte
	Retain    bool
	Duplicate bool

	// The PUBLISH properties of MQTT 5.0 (3.3.2.3). PayloadFormat,
	// MessageExpiry and SubscriptionIdentifier are nil when absent.
	ContentType            string
	ResponseTopic          string
	CorrelationData        []byte
	PayloadFormat          *byte
	MessageExpiry          *uint32
	SubscriptionIdentifier *int
	// UserProperties are the message's User Properties, in the order the
	// broker forwarded them.
	UserProperties []UserProperty

	// Sparkplug is the parsed topic, nil when Topic is not a Sparkplug B
	// topic.
	Sparkplug *topic.Topic
	// Claims are the IDs of the Sparkplug topic, then one per User
	// Property, in order.
	Claims []Claim
}

// Identity is who the application resolved the publisher of a message to
// be, and on what authority (ResolveIdentity).
type Identity struct {
	// Name is the application's name for the publisher.
	Name string
	// Trust is the authority the name rests on.
	Trust Trust
}

// Message is the Metadata of a received message, with the Identity the
// application's resolver gave it.
type Message struct {
	Metadata
	// Identity is the resolver's result; the zero Identity (TrustNone) when
	// no resolver is set or it failed.
	Identity Identity
	// IdentityErr is why the resolver failed: its own error, a panic, or
	// ErrUnsupportedTrust. Nil when it succeeded or is not set.
	IdentityErr error
}

// IdentityResolver resolves the publisher of a message from its Metadata.
// It runs on the transport's goroutine before the message reaches the
// runtime, and must return. The Trust it returns must be one the message's
// claims support: TrustClaimed and TrustUnverifiedClaim always,
// TrustBrokerAttested only when a claim is attested, TrustVerified never.
type IdentityResolver func(Metadata) (Identity, error)

var (
	// ErrUnsupportedTrust is the IdentityErr of a Message whose resolver
	// returned a Trust that the message's claims do not support: a
	// TrustBrokerAttested without an attested claim, a TrustVerified, or a
	// value outside the constants. The identity is discarded.
	ErrUnsupportedTrust = errors.New("sparkplugb: mqtt5: identity trust not supported by the message")
	// ErrResolverPanicked is wrapped by the IdentityErr of a Message whose
	// resolver panicked.
	ErrResolverPanicked = errors.New("sparkplugb: mqtt5: identity resolver panicked")
)

// classify builds the claims of a message: the IDs of its Sparkplug topic,
// then its User Properties, attested where contract names the key and the
// message carries it once.
func classify(sp *topic.Topic, props []UserProperty, contract *BrokerContract) []Claim {
	claims := make([]Claim, 0, 3+len(props))
	if sp != nil {
		add := func(key, value string) {
			if value != "" {
				claims = append(claims, Claim{Source: SourceTopic, Key: key, Value: value, Trust: TrustClaimed})
			}
		}
		if sp.Type == topic.STATE {
			add(ClaimHostID, sp.EdgeNodeID)
		} else {
			add(ClaimGroupID, sp.GroupID)
			add(ClaimEdgeNodeID, sp.EdgeNodeID)
			add(ClaimDeviceID, sp.DeviceID)
		}
	}
	// How often each key of the contract occurs: an attested key the
	// message carries twice was not set by the broker alone.
	var attested map[string]int
	if contract != nil && len(contract.AttestedKeys) > 0 {
		attested = make(map[string]int, len(contract.AttestedKeys))
		for _, p := range props {
			if slices.Contains(contract.AttestedKeys, p.Key) {
				attested[p.Key]++
			}
		}
	}
	for _, p := range props {
		trust := TrustUnverifiedClaim
		if attested[p.Key] == 1 {
			trust = TrustBrokerAttested
		}
		claims = append(claims, Claim{Source: SourceUserProperty, Key: p.Key, Value: p.Value, Trust: trust})
	}
	return claims
}

// supports reports whether the claims of m support an identity of trust t.
func (m *Metadata) supports(t Trust) bool {
	switch t {
	case TrustNone, TrustClaimed, TrustUnverifiedClaim:
		return true
	case TrustBrokerAttested:
		return slices.ContainsFunc(m.Claims, func(c Claim) bool { return c.Trust == TrustBrokerAttested })
	}
	return false
}
