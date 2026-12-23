# Security policy

## Reporting a vulnerability

Do not open a public issue. Email **security@otfabric.io**, or open a private
advisory on GitHub (<https://github.com/otfabric/go-sparkplugb/security/advisories/new>),
with a description, the steps to reproduce and the affected version.

## Supported versions

| Version | Supported |
|---|---|
| Latest release | Yes |
| Older releases | No |

## Threat model

Sparkplug B has no security of its own: payloads are neither signed nor
encrypted, and every client of a broker that may publish to `spBv1.0/#` can
issue NCMD and DCMD, forge births and deaths, or publish a STATE. Confidentiality,
authentication and authorization are those of the MQTT connection and the
broker's access control.

Anything received from the broker is untrusted: topics, Protobuf payloads and
the JSON of STATE messages. The decoders, the getters of `payload`, the
template checks, `topic.Parse` and the message handling of the three runtimes
have fuzz targets (`make fuzz`, [TESTING.md](TESTING.md#fuzz-targets-and-budgets)).
Application code that the runtimes call and that does not return normally is
logged and does not stop them ([API.md](API.md#callbacks)).

## Decision points

The broker decides first. It authenticates every client (`Username` and
`Password`, a TLS client certificate through `mqtt.PahoTransport.TLSConfig`),
and its access control decides which client may publish to and subscribe to
which topic: who may command an edge node (`spBv1.0/<group>/NCMD/<node>`,
`.../DCMD/<node>/+`), publish the births and data of an edge node, or the
STATE of a host (`spBv1.0/STATE/<host_id>`). It cannot see a payload: which
metrics a command writes, which bdSeq a birth carries. The decision points of
this library are supplemental to the broker's: they run after the checks the
runtime makes, on what the broker let through, and can only refuse. None is
set by default; unset, the runtimes behave as Sparkplug B 3.0 and the rest of
this documentation say.

| Decision point | Asked for | Grants | A refusal |
|---|---|---|---|
| `edge.Config.AuthorizeCommand` (`edge.CommandAuthorizer`) | Every NCMD and DCMD that arrives on the connection of the node's session, before the node's own effect (the rebirth of `Node Control/Rebirth`) and before `OnNodeCmd` or `OnDeviceCmd` | One command: the rebirth it asks for and the handler call | Sparkplug has no negative acknowledgement of a command: the command is discarded, nothing is sent, and `OnCommand` reports `CommandRefused`. A refused `Node Control/Rebirth` is a deviation from tck-id-message-flow-edge-node-rebirth-action that the application chose |
| `host.Config.AuthorizeNode`, `app.Config.AuthorizeNode` (`sparkplugb.NodeAuthorizer`) | Every NBIRTH, before it is applied; every message of an edge node the runtime does not track, before it keeps anything of it, calls a handler or requests a rebirth from it | The session of the edge node, from its NBIRTH to its NDEATH or next NBIRTH, which is asked again; the messages of that session are not asked | Sparkplug has no message that refuses an edge node: the message is discarded, `OnNodeEvent` reports `EventNodeRefused`, and the edge node goes on publishing. A refused NBIRTH of a tracked edge node makes the runtime forget it: its state, held messages, session and timers, without `OnNodeDeath`. No rebirth is requested from a refused edge node |

For both:

- **Where it runs and what it holds.** On a goroutine of its own, with none
  of the runtime's locks held, waited for by a lane of the runtime, not by
  the transport's goroutine (since v0.13.0; [API.md](API.md#callbacks)). The
  edge node has one command lane: its commands wait for the decision before
  them, its primary host's STATE does not. `host` and `app` have a lane per
  edge node with a message waiting for a decision: that edge node's later
  messages wait behind it, the other edge nodes' messages do not. The lanes
  are bounded (`sparkplugb.MaxDecisionLanes`, `MaxQueuedForDecision`,
  `MaxQueuedForDecisionBytes`); a message that finds no room is refused
  unasked (`sparkplugb.ErrDecisionBusy`). Such a refusal is the runtime's,
  not the application's: an NBIRTH of a tracked edge node refused so is
  discarded, and the edge node kept with its session, and asked for a
  rebirth once there is room (`sparkplugb.RebirthDecisionBusy`, since
  v0.16.0). It holds the payload of the message
  it decides, nothing else of the runtime.
- **Its context and its time.** It ends when `Close` is called, the
  connection the message arrived on ends (`Disconnect`, a lost connection, an
  edge node's walk to another server), or `Config.DecisionTimeout` passes. A
  decision that has not returned by then has refused; one that returns nil
  after that has refused, with `sparkplugb.ErrDecisionEnded`. While
  `sparkplugb.MaxAbandonedDecisions` decisions run past their deadline, over
  all connections, the next is refused without being asked. The publisher is
  resolved (`mqtt.ResolveFunc`) within the decision, on its goroutine and
  within its time and budget (since v0.13.0).
- **Its input** is a description: copies of the metrics (an NBIRTH's, a
  command's, with the values to be written), and the IDs of the topic.
  Changing it changes nothing the runtime does. `edge.Command` says whether the
  node and the device are born on this connection and whether each metric is
  in their birth; `sparkplugb.NodeRequest` says whether the runtime tracks the
  edge node.
- **A failure never grants.** An error refuses; so does a panic
  (`CommandDecisionFailed`, `EventNodeDecisionFailed`), `runtime.Goexit` (in the
  decision or in its resolver), and a
  decision that has not returned within `DecisionTimeout`
  (`CommandDecisionEnded`, `EventNodeDecisionEnded`); the connection goes on
  (since v0.11.0; [API.md](API.md#callbacks)).
- **`Close` during a decision.** The decision's context ends; whatever it
  returns, the operation does not start. A command or message allowed before
  `Close` whose handler is running finishes after `Close` returned, as any
  callback the transport is running.

### Identity

- Each decision is told who published its message as far as the transport can
  tell (since v0.10.0): `edge.Command.Publisher` and
  `sparkplugb.NodeRequest.Publisher`, a `sparkplugb.PublisherIdentity` next to
  the claimed IDs of the topic, with the `Identity` the transport resolved, its
  `Trust`, the `Source` of the claim it rests on, and the `Result`:
  `IdentityResolved`, `IdentityFailed` (with `Err`) or `IdentityUnresolved`.
  The runtime asks for it in this order: message received, topic and payload
  validated, publisher resolved, decision asked, message dispatched or dropped,
  report with the same identity (`CommandReport.Publisher`,
  `NodeEvent.Publisher`, `HostStateReport.Publisher`). A message that does not
  validate, or that no decision is asked for, is not resolved.
- Unresolved is the normal result over MQTT 3.1.1, which does not tell a
  subscriber who published, and with any transport that does not implement
  `mqtt.IdentitySubscriber` (`mqtt.PahoTransport`; `mqtt5.Transport` implements
  it since mqtt5/v0.2.0, and resolves when its `ResolveIdentity` is set; since
  mqtt5/v0.3.0 it resolves on the goroutine that asks, never on the goroutine
  that receives the connection's messages). Unresolved is not a failure and never
  stands for an authenticated publisher. A decision that requires an identity
  returns `Publisher.Require(levels...)`: it refuses an unresolved or failed
  identity and one with a `Trust` not listed (`sparkplugb.ErrIdentityRequired`).
- The device ID of a DCMD topic is as the publisher wrote it, also one the node
  never published a DBIRTH for.
- The group, edge node and device IDs a host or an application receives are
  those of the topic: claimed by whoever published the message, authenticated
  by nothing in Sparkplug or this library. The username the broker
  authenticated the publisher with is not known to a subscriber. Admit by ID
  only what the broker's access control already ties to a client.
- Toward the broker, each runtime is its `ClientID` (claimed; a broker may tie
  it to the login) and its login: `Username` and `Password`, or a TLS client
  certificate, which the broker validates.
- Over MQTT 5 (module `mqtt5`, [ADR 0001](docs/adr/0001-mqtt5-transport.md)),
  `mqtt5.Metadata.Claims` classifies each identity claim of a message with a
  typed `mqtt5.Trust`: the IDs of the topic are `TrustClaimed`, a logical
  identity; a User Property is `TrustUnverifiedClaim`, the publisher's word
  whatever its key, since brokers forward User Properties unchanged;
  `TrustBrokerAttested` is only a User Property whose key the application's
  `BrokerContract` names, present once, and is as good as the broker's
  configuration that sets those keys and strips them from what clients
  publish; `TrustVerified` needs a separately defined mechanism, such as a
  payload signature, and none exists. `mqtt5.Transport.ResolveIdentity` is the
  application's: it cannot return more trust than the message's claims
  support (`mqtt5.ErrUnsupportedTrust`). `Trust`, `ClaimSource` and `Identity`
  are those of the root package (since v0.10.0), so that the runtimes and the
  MQTT 5 transport share one model. Nothing here authenticates a publisher end
  to end, over MQTT 5 or 3.1.1.

### What has no decision point

- The STATE of the primary host. Sparkplug requires an edge node to leave its
  server when its primary host goes offline
  (tck-id-message-flow-edge-node-birth-primary-host-offline) and to wait for
  it online: anyone the broker lets publish to `spBv1.0/STATE/<host_id>` can
  make an edge node disconnect and walk to its next server, or come online
  while the host is not. Restrict that topic to the host's login.
  `edge.Config.OnHostState` reports each STATE and what the node did.
- NDATA, DDATA, DBIRTH and DDEATH of an admitted edge node: the session was
  decided at its NBIRTH, and per message the runtime applies what Sparkplug
  defines (seq, bdSeq, aliases, templates) and reports what breaks it
  (`OnNodeEvent`). A decision per data message would put the application on
  the path of every value.
- The commands the application sends itself (`SendNodeCommand`,
  `SendDeviceCommand`, `RequestRebirth`): the application calls them. The
  rebirth requests a host or an application makes on its own go only to
  admitted edge nodes when `AuthorizeNode` is set.

## Secure defaults

- The transport is chosen by the scheme of the broker URL. `tcp://` is plaintext:
  use `ssl://` outside a closed network.
- `mqtt.PahoTransport.TLSConfig` is passed to Paho as a copy (since v0.13.0)
  whose client-side verification and certificate callbacks are waited for
  within `ConnectTimeout` and `Connect`'s `ctx`, on copies of what the
  handshake gives them; one that has not returned by then fails the handshake,
  and at most `mqtt.MaxAbandonedTLSCallbacks` run past it. The library never
  sets `InsecureSkipVerify`.
- The runtimes log nothing unless a `Logger` is set.
- `Config.Username` and `Config.Password` of `edge`, `host` and `app` reach the
  transport only. They are never logged. A `Config`, or an `mqtt.ConnectOpts`,
  printed with package `fmt` shows the password as `[redacted]` (since v0.9.0);
  another encoder of the struct shows it. MQTT carries them in clear: use
  `ssl://`. Do not put them in a broker URL, which does get logged.
- TLS is Paho's with the `tls.Config` given: certificate verification on, and
  Go's minimum of TLS 1.2 for a client, unless that `tls.Config` says
  otherwise. Without one, an `ssl://` URL uses Go's defaults.
- `mqtt5.Transport` dials TLS itself for `ssl://`, `tls://` and `mqtts://`,
  with a copy of `TLSConfig` (Go's defaults without one) whose `ServerName` is
  the broker's host when unset. Its client-side callbacks are waited for
  within the Connect, as `PahoTransport`'s are (since mqtt5/v0.3.0). It never
  sets `InsecureSkipVerify` and logs neither the password nor the User
  Properties.

## Resource limits

| Limit | Default | Option |
|---|---|---|
| Elements of an array, of any array datatype (`payload.GetValue`) | `payload.MaxArrayElements` (1 << 20) | none |
| Bytes of a string or StringArray element (`payload.GetValue`); of a string (`payload.GetPropertyValue`, `payload.GetTemplateParameterValue`) | `payload.MaxStringBytes` (1 << 24) | none |
| Template nesting (`payload.NewTemplateDefs`, `TemplateDefs.Check`, and so `host` and `app` on receipt) | 32 levels: deeper is `ErrInvalidTemplate` | none |
| Messages held for reordering (`host`, `app`) | 256 per edge node; 4096, and 8 MiB of payload, over all edge nodes, the oldest dropped first (each drop reported to a `Metrics` that implements `sparkplugb.HeldDropMetrics`); a message above 8 MiB is not held; every held message at most 30 seconds (30 s + 1 s), of every edge node, also when no further message arrives. The last 32 applied messages of each edge node, each at most 8 MiB, are kept for its next NBIRTH, held again within the bounds above, and cleared on NDEATH | none |
| Pending rebirth requests (`host`, `app`) | one per node, for the next NBIRTH or 2 seconds; 16 on their way over all nodes | none |
| What `host` and `app` keep of an edge node they do not track (its last NDEATH, its last rebirth request) | forgotten after 250 ms and 2 s, at the next sweep (at most once a second, with a message); nothing with `AuthorizeNode` refusing it | none |
| Connect timeout (`PahoTransport`) | 10 s | `ConnectTimeout` |
| Publish and subscribe timeout (`PahoTransport`) | 5 s | `PublishTimeout` |
| Connect timeout, publish and subscribe timeout (`mqtt5.Transport`) | 10 s, 5 s | `ConnectTimeout`, `PublishTimeout` |
| Callbacks waiting for the delivery worker (`edge`, `host`, `app`) | `sparkplugb.MaxQueuedNotifications` (1024) and `MaxQueuedNotificationBytes` (16 MiB, since v0.13.0) of payload, a command that waits with its publisher to resolve counted twice (since v0.17.0), the next counted and dropped | none |
| Security-relevant facts waiting for their consumer (`edge`, `host`, `app`; a queue of their own since v0.17.0) | `sparkplugb.MaxQueuedNotifications` (1024); for `OnNodeEvent`, `MaxQueuedNodeEvents` (1024); each `sparkplugb.MaxQueuedFactBytes` (4 MiB) of IDs and error texts, and of the message for an edge node's report that still has its publisher to resolve; the next counted (`DeliveryStats().SecurityEventsDropped`) and dropped | none |
| State transitions waiting for `OnState` (`edge`, `host`, `app`; since v0.17.0) | `sparkplugb.MaxQueuedTransitions` (1024), the oldest counted and dropped, the newest always kept | none |
| Messages waiting for a decision (`edge`, `host`, `app`; since v0.13.0) | `sparkplugb.MaxDecisionLanes` (16) edge nodes, `MaxQueuedForDecision` (64) per lane, `MaxQueuedForDecisionBytes` (4 MiB) of payload; the next refused unasked | none |
| Decisions and resolvers past their deadline | `Config.DecisionTimeout` (2 s); `sparkplugb.MaxAbandonedDecisions` (4) over all connections | `DecisionTimeout`, at most `sparkplugb.MaxDecisionTimeout` (1 min; since v0.15.0) |
| Wait for a transport call another goroutine made (`edge`, `host`; since v0.13.0) | `sparkplugb.MaxTransportWait` (10 s), within the caller's `ctx` | none |
| `TLSConfig` callbacks (`PahoTransport`; since v0.13.0) | `ConnectTimeout`; `mqtt.MaxAbandonedTLSCallbacks` (4) | `ConnectTimeout` |
| Metadata a runtime keeps to resolve a publisher (`mqtt5.Transport` with `ResolveIdentity`; since mqtt5/v0.7.0) | `mqtt5.MaxPublisherMetadataBytes` (16 KiB: topic, properties, User Properties) for each callback, report or message above that waits with its publisher to resolve, besides their own bounds; a message with more has the publisher `IdentityFailed` (`mqtt5.ErrMetadataTooLarge`), unasked | none |
| `TLSConfig` callbacks (`mqtt5.Transport`; since mqtt5/v0.3.0) | the Connect's `ctx` and `ConnectTimeout`; `mqtt5.MaxAbandonedTLSCallbacks` (4) | `ConnectTimeout` |
| Messages waiting for `OnMessage` (`mqtt5.Transport`; since mqtt5/v0.3.0) | `mqtt5.MaxQueuedObservations` (1024) and `MaxQueuedObservationBytes` (16 MiB) per transport, across its connections (since mqtt5/v0.6.0; before, per connection), the next counted (`Stats().ObservationsDropped`) and dropped; the messages of a connection dropped when it ends | none |
| Calls of `OnMessage` and `ResolveIdentity` (`mqtt5.Transport`; since mqtt5/v0.6.0) | `ObservationTimeout` (5 s) each; `mqtt5.MaxAbandonedObservations` (4) past it over all connections, the messages counted and dropped meanwhile | `ObservationTimeout`, at most `mqtt5.MaxObservationTimeout` (1 min) |
| Log entries waiting for the `Logger` (`mqtt5.Transport`; since mqtt5/v0.4.0) | `mqtt5.MaxQueuedLogEntries` (64), the next counted (`Stats().LogEntriesDropped`) and dropped; an entry the `Logger` panics or exits on is counted there too (since mqtt5/v0.5.0) | none |
| `RetryPolicy.ShouldRetry` (`edge`; since v0.14.0) | `Config.DecisionTimeout` (2 s); `sparkplugb.MaxAbandonedDecisions` (4) at once, each held until it returns; past them the walk stops (since v0.15.0; before, the default policy decided) | `DecisionTimeout`, at most `sparkplugb.MaxDecisionTimeout` |

## Static analysis

Gosec and Opengrep scans run on a maintainer's machine before each release, with `cd ../engineering && make sast REPO=go-sparkplugb` and `sast/scan.sh scan go-sparkplugb --module-dir interop` and `--module-dir mqtt5` for the interop and MQTT 5 modules, from a checkout of otfabric/engineering beside this one ([ADR-0011](https://github.com/otfabric/engineering/blob/main/docs/adr/0011-shared-sast.md)), never in a GitHub workflow, so that a public CI log does not publish a finding before it is fixed. Findings are fixed in code: no `//nolint` or `#nosec`. The accepted findings, the integer conversions of the Sparkplug wire encodings (a signed integer carried in an unsigned field, the datatype in a `uint32`, each decoded value range-checked before it is narrowed) and `math/rand/v2` for reconnect jitter, are recorded in the organisation's private triage, not in this repository. A clean scan is not a proof that no weakness is left.

## Known security limitations

- No library limit on the size of a received payload: `payload.Decode` takes what
  the broker delivers, so bound the message size at the broker. `mqtt5.Transport`
  sends no Maximum Packet Size either. The limits above apply
  afterwards, in `payload.GetValue`, and not to DataSet cells.
- `MaxArrayElements` bounds the elements of a StringArray, not the memory of the
  decoded slice: each element takes a string header besides its bytes, and the
  elements are counted as they are decoded (`TestDecodeLimitsAllocationBudget`
  has the budget).
