# go-sparkplugb/mqtt5 Releases

The releases of the module `github.com/otfabric/go-sparkplugb/mqtt5`, tagged
`mqtt5/vX.Y.Z` by the Release workflow with `module: mqtt5`. The root module's
releases are in [../RELEASE.md](../RELEASE.md).

## v0.1.0

**Date:** 2026-12-01
**Previous release:** none (first release of this module)

An MQTT 5 transport for go-sparkplugb, on github.com/eclipse/paho.golang v0.24.0, in a module of its own so that programs that do not use it do not depend on that client ([ADR 0001](../docs/adr/0001-mqtt5-transport.md)). Topics, payloads and the behaviour of the edge, host and app runtimes do not change, and MQTT 5 adds no Sparkplug conformance claim.

### Added

- **`Transport`**, an `mqtt.Transport` over MQTT 5.0: CONNECT with Clean Start and Session Expiry Interval 0, the will, DISCONNECT with reason code 0x00, TCP or TLS (`TLSConfig`), `ConnectTimeout` and `PublishTimeout`, and the contract of `mqtt.PahoTransport`: a Connect that replaces the current connection and that Disconnect aborts, publishes that keep their order, one report of each connection's end, ordered delivery on one goroutine. `New` sets the default timeouts.
- **`Transport.UserProperties`**, sent with every PUBLISH and with the will.
- **`Metadata`** of each received message: QoS, retain and duplicate flags, the PUBLISH properties, the User Properties in order, the parsed Sparkplug topic, and `Claims` (`Claim`, `ClaimSource`), each with a **`Trust`**: `TrustClaimed` for the IDs of the topic, `TrustUnverifiedClaim` for a User Property, `TrustBrokerAttested` for a User Property that a **`BrokerContract`** names and the message carries once, and `TrustVerified`, which no mechanism supports today and the transport never assigns.
- **`Transport.ResolveIdentity`** (`IdentityResolver`), the application's resolution of the publisher, and **`Transport.OnMessage`**, which receives the `Message` (`Metadata`, `Identity`, `IdentityErr`) before the runtime's handler, on the same goroutine. A resolver cannot raise trust: `ErrUnsupportedTrust`; a panic is `ErrResolverPanicked`; a `runtime.Goexit` in either callback ends the connection (`sparkplugb.ErrCallbackExited`).
- `ErrCleanSessionRequired`: Sparkplug B 3.0.0 asks MQTT 5 clients for a clean start, and the transport keeps no session across connections.

### Evidence

- Unit and end-to-end tests against an MQTT 5 broker on loopback, with the edge and host runtimes: 100 % statement coverage, `-race`, goleak; fuzz targets `FuzzMetadata` and `FuzzMatch`.
- Interop (`interop/mqtt5_test.go`, TestMQTT5) on Mosquitto 2.1.4, HiveMQ CE 2026.5, EMQX 6.3.3 and NanoMQ 0.25.7: User Properties arrive in order, a publisher's property named like a broker's is an unverified claim and a resolver that calls it broker-attested gets `ErrUnsupportedTrust`; the edge node, host application and application over MQTT 5 against the references of sparkplugb-interop v0.4.3 on the baseline fixture, with the skips of the known reordering bug of three hosts on NanoMQ and HiveMQ CE.

---
