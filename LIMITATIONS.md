# Limitations

What go-sparkplugb does not do, and what has not been verified. The status of
each requirement is in [docs/CONFORMANCE.md](docs/CONFORMANCE.md), the test
evidence in [INTEROPERABILITY.md](INTEROPERABILITY.md).

## Scope not implemented

- MQTT 5 is in the optional module `mqtt5` only ([MQTT 5](#mqtt-5)); the Paho
  adapter of `mqtt` asks for MQTT 3.1.1 and falls back to 3.1 if the broker
  refuses it.
- Host Application multi-broker support is partial: `ServerURLs`, one broker at a
  time.
- The library does not enforce that NDATA and DDATA metrics are a subset of the
  birth, nor that metric names appear in births only: that is left to the
  caller. The template rules of Sparkplug are enforced
  ([CONFORMANCE.md](docs/CONFORMANCE.md#templates)): the edge node refuses to
  publish a template that breaks them, and `host` and `app` log a warning and
  still apply the message.

## Connection lifecycle

- `State()` reports `Disconnected` while the runtime still retires the
  connection that ended (its NDEATH or STATE death, the transport's
  `Disconnect`). `Connect` waits for that, within its context, and
  `WaitDisconnected` tells when it is done; `State()` itself does not change
  meaning (API.md, "Lifecycle").
- A `Connect` called on a goroutine that is inside the edge node's publish
  (a transport that reports a lost connection from within `Publish`, and an
  `OnState` that connects again) waits for that publish until its context
  ends. `PahoTransport` and the `mqtt5` transport report a lost connection on
  a goroutine of their own.
- The commands of `host` and `app` (`SendNodeCommand`, `SendDeviceCommand`,
  `RequestRebirth`) are not bound to a connection: one on its way when the
  connection is replaced may go out on the next. They are not part of a
  Sparkplug session of the host.
- An edge node with a `PrimaryHostID` relies on the host's STATE being
  retained, as Sparkplug B 3.0 requires: with a host that publishes it
  non-retained, an online STATE sent before the node subscribes (after a
  connect or a walk to another server) is not seen, and the node waits in
  `WaitingForPrimaryHost` for the next one.

## Decisions and facts

The decision points and facts are in [SECURITY.md](SECURITY.md#decision-points)
and [OBSERVABILITY.md](OBSERVABILITY.md#facts). What they do not cover:

- No decision point for the STATE of the primary host, which Sparkplug
  requires an edge node to act on, nor per data message of an admitted edge
  node; none for the commands the application sends itself.
- No identity of a publisher over MQTT 3.1.1, which tells a subscriber neither
  the client nor the login that published a message: the IDs of a topic are
  claimed, and `PublisherIdentity` is `IdentityUnresolved`. The decision points
  see a resolved identity only through a transport that implements
  `mqtt.IdentitySubscriber`; this module's `PahoTransport` does not, and the
  `mqtt5` module does since mqtt5/v0.2.0 ([MQTT 5](#mqtt-5)). The runtimes
  resolve only for their decisions, within the decision's deadline (and, for
  the reports, every command and STATE of an edge node): the messages of an
  admitted edge node's session carry no identity.
- No refusal on the wire: Sparkplug acknowledges neither a command nor a
  birth. A refused command, or a refused edge node, learns nothing.
- A decision refuses a command or a message whole: Sparkplug has no partial
  acknowledgement, and a command whose metrics are allowed in part is not
  split.
- A message that needs a decision waits in a lane (since v0.13.0): the
  messages of the same edge node (in the edge node, every command) wait behind
  it, up to `sparkplugb.MaxQueuedForDecision` and
  `sparkplugb.MaxQueuedForDecisionBytes`, and at most
  `sparkplugb.MaxDecisionLanes` edge nodes wait at once. Beyond that, a
  message is refused unasked (`sparkplugb.ErrDecisionBusy`): many edge nodes
  that need a decision at once, a node's birth storm, can be refused while
  the decisions are slow, and are asked again with their next NBIRTH (a host
  requests one). An NBIRTH of an edge node the runtime tracks that is refused
  so is discarded, the edge node kept with its session, and a rebirth is
  requested from it once there is room (since v0.16.0): until its next NBIRTH
  is admitted, the runtime holds the session it had.
- A transport that does not return when the context of its call ends cannot
  be stopped: since v0.13.0 the runtimes wait for its calls on other
  goroutines at most `sparkplugb.MaxTransportWait` and go on without them,
  counted, and a message it sends late may follow the NDEATH or the STATE
  death. `PahoTransport` returns within its `PublishTimeout`.
- `PahoTransport` waits for a callback of its `TLSConfig` within the
  `ConnectTimeout` (since v0.13.0); one that does not return runs on, and while
  `mqtt.MaxAbandonedTLSCallbacks` run, the handshakes fail. `Time` and
  `ClientSessionCache` are called as they are, on Paho's goroutine.
  `mqtt5.Transport` does the same within its Connect (since mqtt5/v0.3.0,
  `mqtt5.MaxAbandonedTLSCallbacks`); `Time` and `ClientSessionCache` are
  called on the goroutine that called `Connect`, an edge node's walk
  included.
- `Close` does not wait for application code (since v0.11.0): a callback
  running on a goroutine of the runtime when `Close` returns, and a `BdSeqStore`
  call that ignores its context, go on until they return; Go cannot stop them.
  The runtime counts them and does nothing more for them once they return. A
  `BdSeqStore` that never returns keeps the edge node from connecting again
  (`ErrBdSeqUncertain`): restart the process, whose next `Connect` loads what
  the store holds.
- The callbacks run on one delivery worker per runtime, in order (since
  v0.11.0; policy 1.8 finding SPB-2), the security-relevant facts on another
  (since v0.17.0): one that blocks holds the callbacks of its worker after it,
  not the other worker nor the connection. The report of a command comes once
  its handler has returned, so a handler that blocks holds its own report and
  those of the commands queued behind it. The facts are not lossless:
  `DeliveryStats().SecurityEventsDropped` counts those that did not fit, or
  that `Close` dropped. Once `sparkplugb.MaxQueuedNotifications` wait,
  the next are not called: `host` and `app` request a rebirth of the edge node
  concerned, and an edge node drops the command (`CommandDropped`); a burst
  that a slow callback lets pile up costs rebirths, not the connection. A
  decision holds its lane for up to `DecisionTimeout`, not the transport's
  goroutine (since v0.13.0; before, it held the connection), and the messages
  of its edge node behind it wait that long. A decision or callback that does not return
  goes on running after it was abandoned: Go cannot stop it; at most
  `sparkplugb.MaxAbandonedDecisions` decisions run so, after which the next
  are refused without being asked.
- Facts are keyed by the edge node and the bdSeq of its session, which repeats
  every 256 sessions, and an edge node's command reports by the node's
  connection and a command number: Sparkplug has no session identifier of its
  own, and MQTT 3.1.1 no message identifier at QoS 0.
- The stage a fact names is the one the runtime can establish: a command
  handed to the handler, not a value a device wrote; a rebirth request handed
  to the transport, not one the edge node received.

## MQTT 5

The module `github.com/otfabric/go-sparkplugb/mqtt5`
([ADR 0001](docs/adr/0001-mqtt5-transport.md)) is an `mqtt.Transport` over
MQTT 5.0. What it does not do:

- No end-to-end authentication of a publisher. A User Property is the
  publisher's word (`TrustUnverifiedClaim`), whatever its key; brokers forward
  User Properties unchanged. `TrustBrokerAttested` holds only under a
  `BrokerContract` the application configures, and only as far as the broker
  really sets, and strips, those keys. `TrustVerified` needs a separately
  defined mechanism, such as a payload signature: none exists, and the
  transport never assigns it.
- No change to Sparkplug: the same topics and payloads, and no conformance
  claim beyond [docs/CONFORMANCE.md](docs/CONFORMANCE.md).
- DISCONNECT with reason code 0x04: the edge node sends it through
  `mqtt5.Transport` (since mqtt5/v0.2.0, `mqtt.WillDisconnecter`), after its
  NDEATH, and before its NBIRTH too, without one (INTEROPERABILITY.md,
  "Disconnect and the will"). Asking for the will does not prove the broker
  published it: the edge node cannot tell, and a host application learns it
  only by receiving it. With mqtt5/v0.1.0 the DISCONNECT carries 0x00.
- No WebSocket brokers, no session that outlives the connection (Clean Start
  with Session Expiry Interval 0, which Sparkplug asks of MQTT 5 clients;
  `CleanSession: false` is refused), no enhanced authentication, no outbound
  topic aliases, no Maximum Packet Size of its own toward the broker.
- The runtimes do not see the metadata: an application reads it in
  `mqtt5.Transport.OnMessage`, which runs on a goroutine of the transport, in
  the order of the messages but not in step with the runtime's handler (since
  mqtt5/v0.3.0); a message that does not fit its queue is not observed
  (`Stats().ObservationsDropped`). A call that does not return within
  `ObservationTimeout` is left running, and the next calls run beside it;
  while `mqtt5.MaxAbandonedObservations` of them run, no message is observed
  (since mqtt5/v0.6.0). The decision points receive the resolved identity
  (`sparkplugb.PublisherIdentity`, since mqtt5/v0.2.0) when
  `ResolveIdentity` is set, and not the metadata itself.

## Verification

- Run against six independent implementations (Eclipse Tahu Java and JavaScript,
  pysparkplug, SparkplugNet, srad, sparkplughost) through
  [sparkplugb-interop](https://github.com/otfabric/sparkplugb-interop) v0.4.3,
  on Mosquitto, HiveMQ CE, EMQX and NanoMQ. Roles, exclusions and upstream
  defects are in [INTEROPERABILITY.md](INTEROPERABILITY.md#verification-status).
  Over MQTT 5 (module `mqtt5`) on the baseline fixture only.
- Arrays are covered by this repository's codec tests only: no fixture of the
  reference images has them. DataSets, templates and properties are run with
  integers, against Tahu, tahu-js and SparkplugNet edges and Tahu, SparkplugNet and
  sparkplughost hosts; pysparkplug and srad do not run them.
- Not run against the Sparkplug TCK, or against commercial implementations.
- Certification: none. Eclipse Sparkplug compatibility certification has not been attempted.

## Known deviations

Interpretations where the specification leaves room, and how they differ between
stacks, are in [INTEROPERABILITY.md](INTEROPERABILITY.md#on-the-wire).

- Negative Int8 and Int16: go-sparkplugb sign-extends on encoding, which the
  pysparkplug host cannot decode, and accepts both forms on decoding
  ([specification ambiguity](INTEROPERABILITY.md#negative-int8-and-int16)).
- A value out of its datatype's range is rejected on decoding, in metrics,
  DataSet cells, template parameters and properties
  ([Integers](INTEROPERABILITY.md#integers)). The specification does not say what
  a receiver does with one: this library's reading. A stack that truncates accepts
  what this library refuses.
- An Int64 or UInt64 in `int_value`, against the specification's `uint64`, is read
  zero-extended: a negative Int64 sent that way reads as a large positive value.
- Templates are checked by member and parameter name. A template member sent by
  alias only is not checked against its definition, since the `payload` package
  has no alias map. An instance is matched to its definition by `template_ref`
  alone: Sparkplug gives the template version no matching rule, so an instance
  with another version than its definition is accepted.
- `host` and `app` report a template that breaks Sparkplug on the `Logger` and
  apply the message: an edge node's error is not a reason to lose its data, and a
  rebirth would bring the same NBIRTH.
- An edge node that sends an empty `template_ref` with its template
  definitions, as SparkplugNet 1.4.1 and earlier do, makes `host` and `app` log a
  warning for every NBIRTH of that node
  ([INTEROPERABILITY.md](INTEROPERABILITY.md#verification-status)).
- The member of a template instance without a datatype, which data messages may
  have, is `ErrUnknownType` from `GetValue`: the caller has the definition, the
  `payload` package does not. Set its datatype from the definition first.
- `GetQuality`, `bdSeq` and `seq` take the types the specification gives them;
  `host` and `app` read `bdSeq` from `long_value` only.
- A session is told from another by payload timestamps, in milliseconds, of the edge node's clock. Two rebirths in the same millisecond, or an edge node that stamps a message earlier than the NBIRTH before it and has it reordered, cost a rebirth to recover. An NBIRTH that a broker delivers more than 250 ms after the NDEATH of the same `bdSeq` cannot be told from a restart, so such a node stays online until its next death. Within those 250 ms it is dropped: an edge node that restarts that fast with the `bdSeq` of its NDEATH, which breaks the increment Sparkplug requires, comes online only if it answers the rebirth that follows.
- Sparkplug carries no session in a data message, and MQTT orders messages per topic only, so a broker may deliver a message of the ending session among those of the new one. `host` and `app` tell it apart by its timestamp, and in two cases cannot (go-sparkplugb#24):
  - it is stamped in the millisecond of the next NBIRTH and delivered before that NBIRTH: births and the data right after them share a millisecond too, so it is taken for the new session's;
  - it is older than the NBIRTH, but delivered after it with the `seq` the new session expects next: a message in sequence is applied whatever its timestamp, because an edge node may stamp a DBIRTH before its NBIRTH, and dropping such a DBIRTH would drop it at every rebirth.

  Either way its value is delivered, and the new session's message with that `seq` is then behind the sequence and not delivered. When no NBIRTH follows within 2 s of it, a rebirth is requested: if the edge node answers it, that restores the current state, never the value delivered meanwhile.

  `Config.SessionChecks` of `host` and `app` closes both cases on request: `CheckBirthMillisecond` drops the first, `CheckOlderInSequence` the second, and the new session's message with that `seq` is then applied without a rebirth. Neither is on by default: they go beyond the specification and drop valid data of edge nodes that do not meet their assumptions, a new-session message in the NBIRTH's millisecond delivered before it, or data stamped before the NBIRTH because the edge node stamps the sample time or its clock went back, and each such drop costs a rebirth ([API.md](API.md#session-checks)). They never drop a birth or a death.

  The `edge` node of this library rules out two things: a message of the ending session published after the NBIRTH, since data published during a rebirth waits for it and its messages reach the broker in `seq` order (given a transport that keeps the ordering `mqtt.Transport.Publish` documents); and the first case, since it stamps an NBIRTH in a later millisecond than the message before it, as long as its clock does not go back. After a step back it stamps the NBIRTH by the clock, earlier than the message before it, rather than hold every publish until the clock catches up, so the first case is possible again around that step. The second case remains with any edge node, this library's included: a message published just before the NBIRTH can still be delivered after it, with the `seq` the new session expects.
