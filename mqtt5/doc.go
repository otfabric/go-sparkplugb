// SPDX-License-Identifier: MIT

// Package mqtt5 is an mqtt.Transport over MQTT 5.0 for the edge, host and
// app runtimes of go-sparkplugb, on the Eclipse Paho MQTT 5 client
// (github.com/eclipse/paho.golang). It is a module of its own, so that a
// program that does not use MQTT 5 does not depend on that client.
//
// Sparkplug does not change: the topics, the payloads and the runtimes'
// behaviour are those of Sparkplug B 3.0.0 over mqtt.PahoTransport, and
// MQTT 5 adds no conformance claim. What MQTT 5 adds is the metadata of a
// message, its properties and User Properties, which OnMessage receives as
// typed Metadata with the identity claims it carries.
//
// # Identity
//
// MQTT 5 gives a subscriber no end-to-end authentication of the publisher.
// Each claim of a message has a Trust:
//
//   - the Group, Edge Node and Device IDs of the topic (or the host ID of a
//     STATE topic) are claimed logical identity: TrustClaimed;
//   - a User Property is what the publisher chose to send: brokers forward
//     them unchanged (MQTT 5.0, 3.3.2.3.7), so it is TrustUnverifiedClaim,
//     whatever its key;
//   - a User Property that the broker sets, by a contract the application
//     configured (BrokerContract), is the assertion of a trusted
//     intermediary: TrustBrokerAttested;
//   - TrustVerified needs a separately defined mechanism, such as a payload
//     signature; none exists today, and this package never assigns it.
//
// The application resolves who the publisher is (ResolveIdentity) from the
// claims; the Trust of its answer cannot exceed what the claims support.
// Trust, ClaimSource and Identity are those of package sparkplugb, and the
// runtimes' decision points receive the answer as a
// sparkplugb.PublisherIdentity (SubscribeIdentity).
//
// # Disconnect
//
// Disconnect sends a DISCONNECT with reason code 0x00, which makes the broker
// discard the will; DisconnectWithWill sends 0x04, which makes it publish the
// will. The edge node uses DisconnectWithWill (mqtt.WillDisconnecter), as
// Sparkplug B 3.0.0 requires over MQTT 5.0; host applications and
// applications use Disconnect.
package mqtt5
