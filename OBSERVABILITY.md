# Observability

The library is silent by default: a nil `Logger` logs nothing, and `Metrics` defaults to `NopMetrics`.

## Logging

Set `Config.Logger` (`sparkplugb.Logger`). `sparkplugb.NewSlogLogger` adapts an `slog.Handler` and `sparkplugb.NewStdLogger` a `*log.Logger`. A `FieldLogger` also gets `component=edge`, `host` or `app`.

| Level | Used for |
|---|---|
| Info | State transitions, rebirth requests, server walking |
| Warn | Lost transport, ignored malformed topics and payloads, seq and bdSeq problems |
| Error | Failed auto-rebirth, server walking giving up, application code that did not return normally (`callback did not return normally: callback=<name> value=<value>`, with the stack) |

`host` and `app` quote the group, edge node and device IDs of a received topic in their entries (`"group/node"`, Go syntax), since the IDs may hold control characters.

A `Logger` is called from many goroutines, with no lock of the runtime held (since v0.10.2): it must not block, and it may call the runtime. An entry made while the runtime holds a lock is written by the same goroutine once it has released it; a state transition is logged after `OnState` has been called with it. A `Logger` method that does not return normally loses its entry, and is reported once through the `Logger`'s `Errorf`. Credentials are never logged (`TestE2E_brokerLogin` checks that). Broker URLs are, so keep credentials out of them.

`Close` logs at warn level how many goroutines of the runtime it left running in application code, `close: N goroutines left running in application code` (since v0.11.0; [API.md](API.md)): each ends when its callback returns. The entry is written by the delivery worker within `Close`'s bound, `sparkplugb.MaxCloseDrain`, like every entry: when the worker is held by a callback, it is dropped and counted in `DeliveryStats().LogEntriesDropped` (since v0.12.0). The goroutines themselves are counted in `DeliveryStats().CallbacksAbandoned` and `CallbacksLeftRunning` whether the entry is written or not (since v0.15.0). An edge node's `Connect` that gave up on a call of its `BdSeqStore` returns `edge.ErrBdSeqUncertain` ([ERRORS.md](ERRORS.md)); a `BdSeqStore` that does not return normally is reported as any callback, `callback=BdSeqStore.Load` or `BdSeqStore.Store`.

The MQTT 5 transport (`mqtt5.Transport.Logger`) logs a lost connection (Info), and a panic or `runtime.Goexit` in `OnMessage` or `ResolveIdentity` (Error), never on the goroutine that delivers the messages (since mqtt5/v0.3.0); not User Properties or credentials.
`mqtt5.Transport.OnMessage` receives every message with its `Metadata` (properties, User Properties, the identity claims and their `Trust`) and the resolved `Identity`, in order, on a goroutine of the transport, from a queue bounded by count and bytes; a message that does not fit is counted in `Stats().ObservationsDropped` (since mqtt5/v0.3.0; before, on the goroutine that delivers the messages, before the runtime's handler): [mqtt5/README.md](mqtt5/README.md). A call that does not return within `ObservationTimeout` is counted in `Stats().ObservationsAbandoned` (in all) and `ObservationsRunning` (still running); the messages not observed while `mqtt5.MaxAbandonedObservations` run, and those of a connection that ended, in `ObservationsDropped` (since mqtt5/v0.6.0). Its `Logger` receives why a connection ended after `OnConnectionLost` was called, on a goroutine of the transport, from a queue of `mqtt5.MaxQueuedLogEntries`; an entry that does not fit is counted in `Stats().LogEntriesDropped` (since mqtt5/v0.4.0; before, on the goroutine that reports the end, before `OnConnectionLost`).
A `Logger` panic's lost entry is counted there too, as is one lost to `runtime.Goexit` (since mqtt5/v0.5.0; before, lost uncounted).

## Metrics

Set `Config.Metrics`. Methods are synchronous, called without a lock of the runtime held: safe for concurrent use, quick and non-blocking. `OnStateChange` is called with each transition, in order, just before `OnState`. Embed `NopMetrics` to implement only some.

| Runtime | Methods |
|---|---|
| `edge` | `OnConnect`, `OnPublish`, `OnMessage`, `OnStateChange` |
| `host`, `app` | `OnConnect`, `OnMessage`, `OnStateChange`, `OnNodeBirth`, `OnNodeDeath` |

`host` and `app` call `OnMessage` for every received message whose topic parses, STATE included, before the payload is decoded. `OnNodeBirth` and `OnNodeDeath` carry group and node IDs, so their cardinality is that of the fleet.

`edge` calls `OnPublish(messageType, d, err)` for each message it hands to the transport: NBIRTH, DBIRTH, NDATA, DDATA, DDEATH, the births of `Rebirth`, and the NDEATH that `Disconnect` and `Close` publish (not the will, which the broker publishes). `d` is how long the transport's `Publish` took, `err` the error the publish returned, nil when the transport took the message. It is called once the transport has returned and the node has released its locks, as the publishing method returns, on its goroutine. A message the node refuses before the transport (not online, no birth, a context that has ended, an invalid device ID, a template or alias the birth does not allow) is not reported: the caller has the error.

A `host` or `app` `Metrics` that also implements `sparkplugb.SessionDropMetrics` gets `OnSessionDrop(groupID, edgeNodeID, messageType)` for each message dropped as belonging to a session that has ended: out of sequence and older than the NBIRTH, always, and what `Config.SessionChecks` drops ([API.md](API.md#session-checks)). Each drop is also logged at debug level, with the check that made it.

A `host` or `app` `Metrics` that also implements `sparkplugb.HeldDropMetrics` gets `OnHeldDrop(groupID, edgeNodeID, messageType)` for each message dropped from those held for reordering to keep them within their bounds over all edge nodes, 4096 messages and 8 MiB of payload ([SECURITY.md](SECURITY.md)): the oldest held message of any edge node makes room for the next. The message type is NDATA, DDATA, DBIRTH or DDEATH. Each drop is also logged at debug level. A held message that waited 30 s for the gap before it is dropped without this call. Its group and node IDs give it the cardinality of the fleet.

## Facts

Security-relevant facts are typed values, through three `Config` fields that a
wrapper cannot hide. Each is called with none of the runtime's locks held, must
return quickly, and may call the runtime; a panic in it is logged, and nothing
it does or returns changes what the runtime does. Unset, they cost nothing:
`TestCommandPathAllocsUnset` (edge) and `TestDataPathAllocsUnset` (host, app)
pin the allocations of the command path, `PublishNodeData` and an NDATA at
their counts of v0.8.0, and one more for a message whose handler is handed to
the delivery worker (since v0.11.0).

| Field | Fact | Key | Stage | Called on |
|---|---|---|---|---|
| `edge.Config.OnCommand` | `edge.CommandReport`: every NCMD and DCMD received on the connection of the session; `Outcome` (`CommandHandled`, `CommandNoHandler`, `CommandHandlerFailed`, `CommandRefused`, `CommandDecisionFailed`, `CommandDecisionEnded`, `CommandIgnored` after the session ended, `CommandMalformed`, `CommandDropped` when the delivery worker was full, since v0.11.0), `Rebirth`, `RebirthStarted`, `Err`, `Publisher` (the identity resolved for the decision, or for the report on the delivery worker without one) | `Connection` (the node's connections, from 1) and `ID` (its commands, from 1), as the `edge.Command` of the decision | The node is done with it: the handler returned. Not that a device acted on it; a rebirth started is not an NBIRTH published, which `Metrics.OnPublish` reports | The delivery worker (since v0.11.0) |
| `edge.Config.OnHostState` | `edge.HostStateReport`: every STATE of the primary host; `HostOnline`, `HostOffline` (the node leaves its server), `HostStateIgnored`, `HostStateMalformed`; `Publisher` | `Connection` | The node acted on it; the transitions it made were delivered to `OnState` first | The delivery worker (since v0.11.0) |
| `host.Config.OnNodeEvent`, `app.Config.OnNodeEvent` | `sparkplugb.NodeEvent`: the decisions of `AuthorizeNode`; messages whose topic or payload does not decode; templates that break Sparkplug; seq gaps; NDEATHs with another bdSeq; late NBIRTHs; messages dropped as of an ended session or to bound the held messages; rebirth requests made and not made, with their `RebirthReason`; `Publisher` on the events of a decision | The edge node (`GroupID`, `EdgeNodeID`, claimed IDs), the bdSeq of its tracked session (`HasBdSeq`), the message (`Type`, `Seq`) | As the `Kind` says: decided, ignored, dropped; `EventRebirthRequested` is a request handed to the transport, with its `Err`, not one the edge node received | The delivery worker (since v0.11.0; before, the goroutine that found it: the transport's, a timer's, or the runtime's own for a rebirth request); `Close` lets the delivery worker deliver the facts left for up to `sparkplugb.MaxCloseDrain`, and drops the rest, counted by `NodeEventsDropped` (since v0.12.0; before, it delivered them on its caller) |

While `OnNodeEvent` does not return, `host` and `app` queue the facts found
meanwhile, up to `MaxQueuedNodeEvents` (1024); a fact beyond it is not kept,
and `NodeEventsDropped()` counts it (since v0.11.0). The facts, reports and
callbacks are delivered by the runtime's delivery worker, in order, and never
hold the transport's goroutine (since v0.11.0): an application that sends them
elsewhere owns its own queue, its bound and what it drops.

`DeliveryStats()` of each runtime (since v0.11.0) counts what the delivery
did not do: `NotificationsDropped` (callbacks, facts and reports not called:
the worker held `sparkplugb.MaxQueuedNotifications`, or
`sparkplugb.MaxQueuedNotificationBytes` of payload with them (since
v0.13.0), or `Close` dropped them
once `sparkplugb.MaxCloseDrain` had passed, or they came after `Close`),
`LogEntriesDropped` (the `Logger`'s queue held
`sparkplugb.MaxQueuedLogEntries`, or the entries were left at `Close` or made
after it), `DecisionsAbandoned` and
`DecisionsRunning` (decisions that did not return within the
`DecisionTimeout`, and those of them still running), `DecisionsNotAsked`
(refused with `sparkplugb.ErrDecisionBusy`: the budget of abandoned decisions
was spent, or, since v0.13.0, a decision lane had no room) and
`TransportWaitsAbandoned` (since v0.13.0: waits for a transport call of
another goroutine given up after `sparkplugb.MaxTransportWait` or the end of
their context, also logged at warn level), and, for an edge node,
`RetryDecisionsAbandoned` and `RetryDecisionsRunning` (since v0.14.0: calls
of `RetryPolicy.ShouldRetry` that did not return within the
`DecisionTimeout`, logged at warn level; the walk stops, since v0.15.0,
where before the default policy decided instead), `RetryDecisionsNotAsked`
(not asked while `sparkplugb.MaxAbandonedDecisions` of them ran; the walk
stops), `RetryDecisionsLate` (since v0.15.0: abandoned calls that returned
since, their answer ignored) and `RetryDecisionsFailed` (since v0.15.0:
calls that panicked or called `runtime.Goexit`). An edge node's
`WalkErr()` (since v0.15.0) says why its last walk to another server
stopped reconnecting: `ErrRetryDeclined`, or one of the kinds of
`ErrRetryPolicyFailed`. `CallbacksAbandoned` and
`CallbacksLeftRunning` (since v0.15.0) count the goroutines of the runtime
that `Close` returned without, in application code or, when `Close`'s
context ended first, anywhere: a cumulative total that never decreases, and
a gauge of those that have not returned yet, never above the total.
`mqtt.PahoTransport.Stats()`
counts the `TLSConfig` callbacks that did not return within the
`ConnectTimeout` (`TLSCallbacksAbandoned`, `TLSCallbacksRunning`) and those
not called while `mqtt.MaxAbandonedTLSCallbacks` ran
(`TLSCallbacksNotCalled`), since v0.13.0. A host or application that drops
a callback also requests a rebirth with `sparkplugb.RebirthDeliveryOverflow`,
reported as a fact; one whose tracked edge node's NBIRTH found no room for its
decision keeps the edge node, and requests a rebirth with
`sparkplugb.RebirthDecisionBusy` once there is room (since v0.16.0). Their IDs have the cardinality of the
fleet, and of whatever a publisher sends: they are not metric labels.

`sparkplugb.SessionDropMetrics` and `sparkplugb.HeldDropMetrics` are found by
type assertion on the configured `Metrics`. A `Metrics` that wraps another must
implement and forward them: a struct that embeds only `host.Metrics` or
`app.Metrics` hides them, and the drops are no longer counted, without a word.
[examples/security-hooks](examples/security-hooks/main.go) asserts them at
compile time; `OnNodeEvent` reports the same drops (`EventSessionDrop`,
`EventHeldDrop`) and cannot be hidden.

## State

`Config.OnState` and `State()` give the state of a runtime. `OnState` may call the runtime ([API.md](API.md#callbacks)). `host` and `app` expose the tracked nodes through `GetNode` and `Nodes`, which return copies.
