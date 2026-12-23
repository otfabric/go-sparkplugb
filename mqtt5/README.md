# go-sparkplugb/mqtt5

An `mqtt.Transport` over MQTT 5.0 for the edge node, host application and
application runtimes of [go-sparkplugb](../README.md), on the Eclipse Paho MQTT
5 client ([github.com/eclipse/paho.golang](https://github.com/eclipse/paho.golang)).
It is a module of its own: a program that does not import it does not depend on
paho.golang ([ADR 0001](../docs/adr/0001-mqtt5-transport.md)).

```sh
go get github.com/otfabric/go-sparkplugb/mqtt5
```

```go
tr := mqtt5.New()
tr.OnMessage = func(m mqtt5.Message) {
	for _, c := range m.Claims {
		log.Printf("%s %s=%s (%s)", c.Source, c.Key, c.Value, c.Trust)
	}
}
h, err := host.New(tr, host.Config{HostID: "scada", BrokerURL: "tcp://broker:1883"})
```

Sparkplug does not change with the MQTT version: same topics, same payloads,
same runtime behaviour, and no conformance claim beyond go-sparkplugb's own
([docs/CONFORMANCE.md](../docs/CONFORMANCE.md)). What MQTT 5 adds is the
metadata of each message (`Metadata`): its properties, its User Properties in
order, and the identity claims in it, each with a `Trust`:

| Trust | What |
|---|---|
| `TrustClaimed` | the Group, Edge Node and Device IDs of the topic, or the host ID of a STATE topic |
| `TrustUnverifiedClaim` | a User Property: the publisher's word, whatever its key. Brokers forward User Properties unchanged |
| `TrustBrokerAttested` | a User Property whose key the application's `BrokerContract` names, present once: the broker sets it, by a configuration the application vouches for |
| `TrustVerified` | needs a separately defined mechanism, such as a payload signature; none exists, and the transport never assigns it |

MQTT 5 gives no end-to-end authentication of a publisher. `ResolveIdentity`
lets the application decide who a message comes from; its answer cannot claim
more trust than the message's claims support (`ErrUnsupportedTrust`). The
decision points of the runtimes receive it as a `sparkplugb.PublisherIdentity`
(`edge.Command.Publisher`, `sparkplugb.NodeRequest.Publisher`): `Trust`,
`ClaimSource` and `Identity` are those of package `sparkplugb`, one model for
the transport and the runtimes. The resolver runs once per message, when the
runtime asks after validating the message, on the runtime's goroutine within
its decision's deadline, or for `OnMessage` when that is set.

A runtime may keep the resolution of a message until its consumer returns: it
then holds the message's `Metadata`, never its payload (since mqtt5/v0.7.0). A
message with more than `MaxPublisherMetadataBytes` (16 KiB) of topic,
properties and User Properties, about 128 bytes counted for each User Property
besides its strings, has the publisher `IdentityFailed` there, with
`ErrMetadataTooLarge`, and `ResolveIdentity` is not asked: keep what identifies
a publisher small, and refuse every publisher whose `Result` is not
`IdentityResolved`; an authorizer that refuses only known names lets such a
message pass, as its publisher has no name.

`OnMessage` and `ResolveIdentity` never run on the goroutine that delivers the
messages to the runtime's handlers (since mqtt5/v0.3.0): the messages wait for
`OnMessage` in one queue of the transport, in order, bounded by
`MaxQueuedObservations` and `MaxQueuedObservationBytes` across its connections
(since mqtt5/v0.6.0; before, a queue of each connection). A message that does
not fit, or whose connection ended first, is not observed and is counted
(`Stats().ObservationsDropped`); its handlers receive it either way. The
messages of a connection that ends are dropped, and counted, when it ends.
Each call of `OnMessage`, with `ResolveIdentity` for its message, is waited
for up to `ObservationTimeout` (5 s by default, at most
`MaxObservationTimeout`, 1 minute, since mqtt5/v0.6.0): one that
has not returned by then is left running, counted
(`Stats().ObservationsAbandoned`, `ObservationsRunning`), and the next message
goes to `OnMessage` on another goroutine, beside it. While
`MaxAbandonedObservations` (4) such calls run, over all the connections of the
transport, the messages are not observed, and counted. A panic or a
`runtime.Goexit` in either is logged and changes nothing else.

`OnMessage` is an ordinary observation, lossy as a whole: an `IdentityErr` seen
only there can be lost with its message. Decide on a publisher's identity in the
runtimes' `AuthorizeCommand` or `AuthorizeNode`, whose outcome is reported as a
security-relevant fact, with a queue and a count of losses of its own
([OBSERVABILITY.md](../OBSERVABILITY.md#security-event-capacity)).

The end of a connection is reported to `ConnectOpts.OnConnectionLost` first;
the `Logger`'s entry for it is written afterwards, on a goroutine of the
transport (since mqtt5/v0.4.0), so a `Logger` that blocks does not hold the
runtime's notice of the end. At most `MaxQueuedLogEntries` (64) of these
entries wait for the `Logger`; the next are dropped and counted
(`Stats().LogEntriesDropped`), and so is an entry on which the `Logger`
panics or calls `runtime.Goexit` (since mqtt5/v0.5.0).

An edge node's DISCONNECT carries reason code 0x04, "Disconnect with Will
Message", as Sparkplug B 3.0.0 requires over MQTT 5.0 (6.4.25): the broker
publishes the will, the NDEATH, after the one the node published
(`DisconnectWithWill`). Host applications and applications send 0x00.

Brokers: `tcp://` and `mqtt://` (TCP), `ssl://`, `tls://` and `mqtts://`
(TLS, `TLSConfig`, whose client-side callbacks are waited for within the
Connect and `MaxAbandonedTLSCallbacks`, since mqtt5/v0.3.0). Not supported: WebSocket brokers, a session that outlives
the connection, enhanced authentication,
outbound topic aliases ([LIMITATIONS.md](../LIMITATIONS.md#mqtt-5)).

API: [docs/api](docs/api/mqtt5.md). Errors: [ERRORS.md](ERRORS.md). Releases:
[RELEASE.md](RELEASE.md), tags `mqtt5/vX.Y.Z`. Licence: MIT ([LICENSE](LICENSE));
paho.golang is EPL-2.0 or BSD-3-Clause ([docs/LICENSING.md](../docs/LICENSING.md)).
