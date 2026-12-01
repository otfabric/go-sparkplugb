// SPDX-License-Identifier: MIT

package mqtt5

import (
	"errors"
	"slices"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/topic"
)

// Trust says on whose authority a piece of identity rests: TrustNone,
// TrustClaimed, TrustUnverifiedClaim, TrustBrokerAttested or TrustVerified.
// It is sparkplugb.Trust, the identity model this transport shares with the
// decision points of the runtimes (sparkplugb.PublisherIdentity). This
// transport never assigns TrustVerified, and a resolver that returns it
// fails with ErrUnsupportedTrust.
type Trust = sparkplugb.Trust

// The Trust levels, as package sparkplugb defines them.
const (
	TrustNone            = sparkplugb.TrustNone
	TrustClaimed         = sparkplugb.TrustClaimed
	TrustUnverifiedClaim = sparkplugb.TrustUnverifiedClaim
	TrustBrokerAttested  = sparkplugb.TrustBrokerAttested
	TrustVerified        = sparkplugb.TrustVerified
)

// UserProperty is an MQTT 5 User Property: a UTF-8 key and value. A message
// may carry the same key more than once.
type UserProperty struct {
	Key, Value string
}

// ClaimSource is where a Claim was found: SourceTopic or
// SourceUserProperty. It is sparkplugb.ClaimSource.
type ClaimSource = sparkplugb.ClaimSource

// The sources of a Claim, as package sparkplugb defines them.
const (
	SourceTopic        = sparkplugb.SourceTopic
	SourceUserProperty = sparkplugb.SourceUserProperty
)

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
// be (its Name), and on what authority (its Trust): sparkplugb.Identity, as
// the decision points of the runtimes receive it.
type Identity = sparkplugb.Identity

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
