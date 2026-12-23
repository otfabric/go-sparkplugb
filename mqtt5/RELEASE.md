# go-sparkplugb/mqtt5 Releases

The releases of the module `github.com/otfabric/go-sparkplugb/mqtt5`, tagged
`mqtt5/vX.Y.Z` by the Release workflow with `module: mqtt5`. The root module's
releases are in [../RELEASE.md](../RELEASE.md).

## v0.7.0

**Date:** 2026-12-23
**Previous release:** mqtt5/v0.6.0

What a runtime keeps to resolve a publisher no longer holds the message's payload, and is bounded. Before, the `mqtt.ResolveFunc` of a message kept the whole PUBLISH until the runtime dropped it, so while an edge node's `OnCommand` or `OnHostState` blocked, up to 1024 whole messages stayed in memory, uncounted. A minor release: a message with very large metadata has a failed publisher.

Consumers: no otfabric repository requires the module outside this repository; the root module's `interop` module uses the working tree. The module still requires go-sparkplugb v0.15.0 and works with v0.17.0, which counts the waiting messages in its bounds.

### Breaking

- **A runtime gets no identity for a message with more than `MaxPublisherMetadataBytes` (16 KiB) of metadata.** The topic, the properties and the User Properties count, with about 128 bytes for each User Property besides its strings. The publisher is `sparkplugb.IdentityFailed` with `ErrMetadataTooLarge`, and `ResolveIdentity` is not called for the runtime; before, it was called whatever the size. `OnMessage` gets the message and its `Identity` as before. Who notices: an application whose publishers put a large value, a certificate chain say, in a User Property and whose `AuthorizeCommand` or `AuthorizeNode` requires an identity, which then refuses. An authorizer that refuses only the names it knows to be bad lets such a message pass, as its publisher has no name: refuse every publisher whose `Result` is not `IdentityResolved`, or use `Require`. Migration: identify the publisher with a small value, a key ID say.
- **Each User Property counts 128 bytes more in `MaxQueuedObservationBytes`,** what it holds besides its strings; before, a message of many empty User Properties counted as nothing. Who notices: an application whose `OnMessage` blocks while messages with many User Properties arrive, which sees `Stats().ObservationsDropped` earlier. Migration: return quickly from `OnMessage`.

### Added

- `MaxPublisherMetadataBytes`, `ErrMetadataTooLarge`.

### Fixed

- The `mqtt.ResolveFunc` of a message keeps its `Metadata`, not its payload.

### Documentation

- README.md: what a runtime keeps of a message, and `OnMessage` as an ordinary observation, lossy as a whole; ERRORS.md: `ErrMetadataTooLarge`; in the root module: SECURITY.md (resource limits), OBSERVABILITY.md, docs/upgrading.md.

### Tests

- `TestResolveFuncDoesNotHoldThePayload`, `TestBlockedReportsDoNotHoldThePayloads` (an edge node over the transport, its `OnCommand` blocked) and `TestPublisherMetadataBound`. Each fails on mqtt5/v0.6.0.

---

## v0.6.0

**Date:** 2026-12-05
**Previous release:** mqtt5/v0.5.0

The observation of messages (`OnMessage`, with `ResolveIdentity`) is bounded across the connections of a transport: one queue and one goroutine per transport deliver the messages to `OnMessage`, each call is waited for up to `ObservationTimeout`, a call that does not return in time is left running and counted, at most `MaxAbandonedObservations` of them across connections, and the messages of a connection that ends are dropped, and counted, when it ends. An isolation change: `OnMessage` calls can run beside one another, and messages are dropped while calls that do not return pile up. The module requires go-sparkplugb v0.15.0, whose `ErrInvalidConfig` `Connect` returns for an `ObservationTimeout` out of range.

Consumers: no otfabric repository requires the module outside this repository (an organisation search for `go-sparkplugb/mqtt5`); the root module's `interop` module uses the working tree.

### Breaking

- **Each call of `OnMessage`, with `ResolveIdentity` for its message, is waited for up to `ObservationTimeout` (new; 5 s when zero, at most `MaxObservationTimeout`, 1 minute: `Connect` refuses a negative or larger value with `sparkplugb.ErrInvalidConfig`).** One that has not returned by then is left running, counted (`Stats().ObservationsAbandoned`, in all, and `ObservationsRunning`, still running), and the next message is handed to `OnMessage` on another goroutine, so two calls can run at once. Before, the next message waited for it without bound. Who notices: an `OnMessage` that takes longer than 5 s, or that relied on never running beside itself. Migration: return from `OnMessage` well within `ObservationTimeout` (hand slow work to a goroutine or a queue of the application), or raise `ObservationTimeout`, up to `MaxObservationTimeout`; make it safe for concurrent use. No option brings back the unbounded wait: it would let a call that does not return hold the messages of every later connection.
- **While `MaxAbandonedObservations` (new; 4) such calls run, over all the connections of the transport, the messages are not observed**, and are counted in `Stats().ObservationsDropped`; so are those that waited when the last one was left. Before, a call that did not return held its connection's queue (up to `MaxQueuedObservations` messages and `MaxQueuedObservationBytes`) and its goroutine for as long as it ran, and each later connection could add one more. Who notices: an `OnMessage` that blocks: it misses messages until one of its calls returns. Migration: as above; watch `ObservationsRunning` and `ObservationsDropped`.
- **The messages waiting for `OnMessage` are in one queue of the transport, bounded by `MaxQueuedObservations` and `MaxQueuedObservationBytes` across its connections, and those of a connection that ends are dropped, and counted, when it ends.** Before, each connection had a queue of its own, dropped only once the call in progress for it returned. Who notices: nobody who connects once at a time, which the transport does; `ObservationsDropped` counts the dropped messages at the end of the connection instead of later. Migration: none needed.

### Added

- `Transport.ObservationTimeout`, `MaxObservationTimeout`, `MaxAbandonedObservations`; `Stats.ObservationsAbandoned`, `Stats.ObservationsRunning`.

### Changed

- The module requires go-sparkplugb v0.15.0 (was v0.13.0).

### Documentation

- README.md, the doc comments of `OnMessage`, `ObservationTimeout`, `MaxQueuedObservations` and `Stats` (`LogEntriesDropped` also names the entries lost to a `Logger` panic or `runtime.Goexit`, as mqtt5/v0.5.0 counts them); in the root module: SECURITY.md (resource limits), ERRORS.md (`ErrInvalidConfig`), OBSERVABILITY.md, LIMITATIONS.md, TESTING.md (C5, C6).

### Tests

- `TestObservationsBoundedAcrossConnections`: over twelve connections that each end with an `OnMessage` call that does not return, at most `MaxAbandonedObservations` calls run, all counted as running, every other message counted as dropped; once they return the gauge goes back to zero, the total stays, and the next message is observed. It fails on mqtt5/v0.5.0 (12 calls run, none counted).
- `TestWalksDoNotAccumulateObservations`: an edge node over the transport walks from server to server eight times, made to by its primary host's STATE, while `OnMessage` does not return: at most `MaxAbandonedObservations` calls run, counted. It fails on mqtt5/v0.5.0 (8 calls run, none counted).
- `TestObservationsDroppedWhenTheConnectionEnds`: the messages waiting behind a call in progress are dropped, and counted, at `Disconnect`, while the call still runs. It fails on mqtt5/v0.5.0 (they are dropped only when the call returns).
- `TestObservationsWhileTheBudgetIsSpent`: with `MaxAbandonedObservations` calls running, the waiting and the next messages are dropped and counted. It fails on mqtt5/v0.5.0 (the second call never starts).
- `TestObservationTimeoutBounds`: `Connect` refuses a negative `ObservationTimeout` and one above `MaxObservationTimeout` with `sparkplugb.ErrInvalidConfig`; it fails without the check.
- `TestObservationTimeout`, `TestAbandonStates`, `TestObservationGoexitAfterTimeout`, `TestDropEndedKeepsTheOthers`, `TestObservationOfAnEndedConnection`.

---

## v0.5.0

**Date:** 2026-12-05
**Previous release:** mqtt5/v0.4.0

A `Logger` panic's lost entry is counted, as is one lost to `runtime.Goexit`, with the entries the queue had no room for. Two corrections to earlier notes. A minor release: what `Stats().LogEntriesDropped` counts changes.

Consumers: no otfabric repository requires the module outside this repository (an organisation search for `go-sparkplugb/mqtt5`); the root module's `interop` module uses the working tree. The module still requires go-sparkplugb v0.13.0; it works with v0.15.0, whose `DeliveryStats` it does not read.

**Correction to mqtt5/v0.3.0.** Its notes listed the move of the `TLSConfig` callbacks under "Fixed". The move changes the goroutine the callbacks run on and adds a way for the handshake to fail, so it belonged under "Breaking", as the root module's v0.13.0 lists the same change of `mqtt.PahoTransport`:

- **`TLSConfig`'s `VerifyPeerCertificate`, `VerifyConnection`, `GetClientCertificate` and `EncryptedClientHelloRejectionVerify` run on a goroutine of their own, on copies of what the handshake gives them, waited for within the Connect's `ctx` and `ConnectTimeout`** (since mqtt5/v0.3.0). One that has not returned by then fails the handshake and goes on unwaited for; at most `MaxAbandonedTLSCallbacks` (4) run so, after which the next fails at once, not called (`Stats().TLSCallbacksAbandoned`, `TLSCallbacksRunning`, `TLSCallbacksNotCalled`). A panic or a `runtime.Goexit` in one fails the handshake (`sparkplugb.ErrCallbackExited` for the latter). Before, they ran on the goroutine that called `Connect`, an edge node's walk to another server included, which waited for them without bound. Who notices: a callback that relies on the goroutine that called `Connect` (a lock that goroutine holds, state bound to it), one that keeps what it is given and expects the handshake's own values, or one slower than `ConnectTimeout`. Migration: keep no state on the calling goroutine, copy what the callback keeps, and answer within `ConnectTimeout` or raise it. No option brings back the wait without bound.

**Correction to mqtt5/v0.4.0.** The second Breaking entry, the bound of `MaxQueuedLogEntries`, had no before, no who-notices and no migration line; they are added there.

### Breaking

- **An entry on which the `Logger` panics or calls `runtime.Goexit` is counted in `Stats().LogEntriesDropped`.** Before, such an entry was lost uncounted, and `LogEntriesDropped` counted only the entries the queue had no room for. Who notices: a program that reads `LogEntriesDropped` as the number of entries that found `MaxQueuedLogEntries` waiting. Migration: none needed; both are entries the `Logger` did not write.

### Documentation

- The doc comments of `Logger` and `MaxQueuedLogEntries`, README.md; in the root module: OBSERVABILITY.md, SECURITY.md (resource limits), TESTING.md (C10 and the lifecycle matrix's `mqtt5.Transport` column).

### Tests

- `TestLoggerExits` checks that both lost entries are counted; it fails on mqtt5/v0.4.0 ("LogEntriesDropped 0, want 2").
- `TestDisconnectFromTwoGoroutines` (L2): two `Disconnect`s at once end the connection once.

---

## v0.4.0

**Date:** 2026-12-05
**Previous release:** mqtt5/v0.3.0

The end of a connection is reported to `ConnectOpts.OnConnectionLost` without waiting for the `Logger`: the entry for it is written afterwards, on a goroutine of the transport, from a bounded queue. An ordering and isolation change: an edge node, a host application or an application over the transport learns that its connection ended while its `Logger` is held.

Consumers: no otfabric repository requires the module outside this repository (an organisation search for `go-sparkplugb/mqtt5`); the root module's `interop` module uses the working tree. The module still requires go-sparkplugb v0.13.0.

### Breaking

- **`OnConnectionLost` is called before the `Logger`'s entry for the end of the connection, which is written on a goroutine of the transport, not on the one that reports the end.** Before, the entry was written first, on that goroutine, and `OnConnectionLost` waited for the `Logger` to return. Who notices: a program that relied on the "connection lost" line coming before its own reaction to `OnConnectionLost`. Migration: none needed; order such lines by their content, not by their arrival. No option brings back the old order: it would make the report of the end wait for the `Logger`.
- **At most `MaxQueuedLogEntries` (64) of these entries wait for the `Logger`**; the next are not written, and counted (`Stats().LogEntriesDropped`). A `Logger` that panics or calls `runtime.Goexit` loses its entry only. Before, every entry was written, on the goroutine that reported the end. Who notices: a program whose `Logger` is held while more than 64 connections end. Migration: read `Stats().LogEntriesDropped` for the entries not written; a `Logger` that must see every one returns at once (hands the entry to a queue of its own). No option removes the bound. (Migration line added in v0.5.0.)

### Added

- `MaxQueuedLogEntries`; `Stats.LogEntriesDropped`.

### Documentation

- README.md, the doc comment of `Logger`; in the root module: OBSERVABILITY.md, SECURITY.md (resource limits), TESTING.md (C1, C5, C8, C10).

### Tests

- `TestConnectionLostDoesNotWaitForTheLogger`: `OnConnectionLost` is called while the `Logger` blocks; it fails on mqtt5/v0.3.0.
- `TestRuntimesLearnOfTheEndWhileTheLoggerBlocks`: an edge node, a host application and an application over the transport each go through `Disconnected` while its `Logger` blocks; it fails on mqtt5/v0.3.0.
- `TestLogEntriesBounded`, `TestLoggerExits`.
- `TestWalkWithHungTLSCallback` publishes the primary host's STATE once the fake broker holds the node's subscription to it: the node waits for its primary host before it subscribes, and a STATE sent in between was not delivered (CI run 47532520200).

---

## v0.3.0

**Date:** 2026-12-05
**Previous release:** mqtt5/v0.2.0

No application code runs on the goroutine that delivers a connection's messages to the runtime's handlers: `OnMessage`, `ResolveIdentity` and the `Logger` run elsewhere, and the messages waiting for `OnMessage` are bounded by count and by bytes, the rest counted. The callbacks of `TLSConfig` are waited for within the Connect, with a bound on those that do not return. The module requires go-sparkplugb v0.13.0, whose runtimes call the resolver within their decisions.

### Breaking

- **`OnMessage` runs on a goroutine of the transport, after the message was handed to the handlers or beside them**, in the order the messages arrived, not before the handlers on the same goroutine. The messages wait for it in a queue of each connection bounded by `MaxQueuedObservations` and `MaxQueuedObservationBytes`; one that does not fit, or whose connection ended first, is not observed and is counted (`Stats().ObservationsDropped`). Its handlers receive it either way.
- **`ResolveIdentity` runs on `OnMessage`'s goroutine or on the goroutine of the runtime that asks** (`mqtt.ResolveFunc`), at most once per message, possibly after the handler returned; a second caller waits for the first answer. Before, it ran on the goroutine that delivers the messages.
- **A `runtime.Goexit` in `OnMessage` or `ResolveIdentity` no longer ends the connection.** It is logged and ends the observation of that message only: `OnMessage` receives the next ones, on a new goroutine, and a runtime that asks for the publisher of that message gets `IdentityFailed` with `sparkplugb.ErrCallbackExited`.
- **The `Logger` is never called on the goroutine that delivers the messages.**

### Added

- `MaxQueuedObservations` (1024), `MaxQueuedObservationBytes` (16 MiB).
- `Stats` and `Transport.Stats`: `ObservationsDropped`.

### Fixed

- The `TLSConfig` callbacks are waited for within the Connect: moved to **Correction to mqtt5/v0.3.0** under [v0.5.0](#v050), as a Breaking entry; it changes the goroutine they run on and adds a failure mode.

### Changed

- Requires go-sparkplugb v0.13.0 (was v0.10.0).

### Documentation

- README.md, ERRORS.md (`sparkplugb.ErrCallbackExited`), the doc comments of `OnMessage`, `ResolveIdentity`, `Logger`, `SubscribeIdentity` and `TLSConfig`.

### Tests

- `TestHandlersDoNotWaitForTheObserver`: an `OnMessage` and a `ResolveIdentity` that block hold no handler; it fails on mqtt5/v0.2.0.
- `TestResolveFuncOffTheHandler`, `TestResolveFuncGoexit`, `TestObserverGoexit` (replaces `TestGoexitEndsTheConnection`), `TestObservationsBoundedByCount`, `TestObservationsBoundedBySize`, `TestObservationsEndWithTheConnection`.
- `TestConnectWithHungTLSCallback` and `TestWalkWithHungTLSCallback` (an edge node's walk whose TLS callback does not return; its Disconnect, Connect and Close go on): they fail on mqtt5/v0.2.0. `TestTLSCallbackBudget`, `TestTLSCallbackFails`, `TestConnectWithTLSCallbacks`.

---

## v0.2.0

**Date:** 2026-12-01
**Previous release:** v0.1.0

The transport implements the two optional capabilities of go-sparkplugb v0.10.0, which it now requires: the edge node's DISCONNECT asks the broker to publish its will (reason code 0x04), and the runtimes' decision points receive the identity `ResolveIdentity` gives. The identity types are those of the root package.

### Breaking

- **`Trust`, `ClaimSource` and `Identity` are aliases of `sparkplugb.Trust`, `sparkplugb.ClaimSource` and `sparkplugb.Identity`,** with the same constants, values and strings, so that the transport and the runtimes' decision points share one identity model. Who notices: code that converts between them and another type of its own, or declares methods on them; a composite literal of `Identity` without field names fails `go vet` (it is a type of another package now).
- **An edge node's DISCONNECT carries reason code 0x04,** "Disconnect with Will Message": the broker publishes the edge node's will, the NDEATH, after the one the node published. Who notices: a subscriber that counts NDEATHs; go-sparkplugb's `host` and `app` report one death (v0.10.0). Host applications and applications still send 0x00.

### Added

- **`Transport.DisconnectWithWill`** (`mqtt.WillDisconnecter`): `Disconnect` with reason code 0x04 (MQTT 5.0, 3.14.2.1). It never returns `errors.ErrUnsupported`. A nil error says the DISCONNECT was written, not that the broker published the will.
- **`Transport.SubscribeIdentity`** (`mqtt.IdentitySubscriber`): each message comes with an `mqtt.ResolveFunc` when `ResolveIdentity` is set, which resolves the publisher once, when the runtime asks after validating the message or when `OnMessage` is set, and gives both the same answer: `sparkplugb.IdentityResolved` with the `Identity` and the `ClaimSource` its `Trust` rests on, or `sparkplugb.IdentityFailed` with the resolver's error, `ErrResolverPanicked` or `ErrUnsupportedTrust`. Without `ResolveIdentity`, the runtimes see the publisher `IdentityUnresolved`. `Subscribe` is unchanged.

### Changed

- `ResolveIdentity` is called when `OnMessage` is set or a runtime asks for the publisher of a message, once per message; before, only when `OnMessage` was set.

### Evidence

- Unit tests against the loopback MQTT 5 broker: the DISCONNECT with 0x04 and the will it publishes, the resolution once per message shared with `OnMessage`, its mapping to `sparkplugb.PublisherIdentity`, no resolution for a handler that does not ask; the end-to-end test with the edge and host runtimes (0x04, one death at the host, the host's decision told the resolved identity). 100 % statement coverage, `-race`, goleak.
- gorelease against mqtt5/v0.1.0: `DisconnectWithWill` and `SubscribeIdentity` added; the move of `Trust`, `ClaimSource`, `Identity` and their constants to package `sparkplugb` is reported as incompatible (the types are now those of another package), and v0.2.0 is a valid version for it.

---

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
