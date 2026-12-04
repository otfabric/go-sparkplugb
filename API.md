# API

The packages of `github.com/otfabric/go-sparkplugb`. `go doc -all ./<package>` has every signature; the README has the quick starts and configuration tables.

| Package | Use |
|---|---|
| `edge` | `edge.New`, `Node`: Edge Node runtime |
| `host` | `host.New`, `App`: Host Application runtime, publishes STATE |
| `app` | `app.New`, `Application`: consumer that publishes no STATE |
| `mqtt` | `Transport`, `ConnectOpts`, `PahoTransport`, `ErrConnectionLost` |
| `payload` | Metrics, `Encode`, `Decode`, `GetValue`, `SetValue`, DataSets, Templates |
| `topic` | `Parse`, `Topic`, the `For*` builders |
| `proto` | Generated Protobuf code (EPL-2.0, see [docs/LICENSING.md](docs/LICENSING.md)) |
| `sparkplugb` (root) | `Logger`, `FieldLogger`, `RetryPolicy`, `ExponentialBackoff`, `NoRetry`, `SessionChecks`, `SessionDropMetrics`, `HeldDropMetrics`, `NodeAuthorizer`, `NodeRequest`, `NodeEvent`, `ErrDecisionEnded`, `ErrCallbackExited` |

## Lifecycle

All three runtimes take a transport and a `Config`: `New(transport, cfg)`, then `Connect(ctx)`, then `Disconnect(ctx)` or `Close(ctx)`. `Connect` after `Close` returns `ErrClosed`. After a lost connection the state is `Disconnected`, and the caller calls `Connect` again; an edge node with `ServerURLs` and a `PrimaryHostID` walks to the next server on its own when the primary host goes offline (`walkServers` in `edge/edge.go`, with `Config.RetryPolicy`).

`State()` is `Disconnected` from the moment a connection starts to end (`Disconnect`, `Close`, a lost connection, the edge node's walk, a callback that called `runtime.Goexit`): no publish or command is accepted from then on. The runtime then still hands its death to the transport (the edge node's NDEATH, the host's STATE death) and disconnects the transport. Since v0.10.0 a `Connect` waits for that before it calls the transport's `Connect`, within its `ctx`, so a program that connects again as soon as it sees `Disconnected`, from `OnState`, `Metrics.OnPublish` or another goroutine, is not disconnected by the end of the previous connection; a `Connect` whose `ctx` ends while it waits returns that error and leaves the state `Disconnected`. `WaitDisconnected(ctx)` returns once the runtime is `Disconnected` or `Closed` and has let go of the transport, for a program that wants to know that without connecting. A message, a lost connection or a STATE that a transport reports late for an earlier connection is ignored, and the edge node's rebirth and walk started on a connection act on that connection only. A `Disconnect` or a lost connection while `Connect` sets the connection up makes that `Connect` return an error that matches `mqtt.ErrConnectionLost`; before, it could leave the runtime connected on a connection that had ended. The edge node's `Disconnect` also ends a walk to another server in progress.

`New` validates required fields, refuses a `Password` without a `Username`, and refuses an ID that cannot be a topic segment (`GroupID`, `EdgeNodeID`, `PrimaryHostID`, `HostID`: empty where required, not valid UTF-8, or with `/`, `+` or `#`) with `topic.ErrInvalidID`. The edge node's `PublishDeviceBirth`, `PublishDeviceData` and `PublishDeviceDeath` refuse such a device ID, an empty one included, with `topic.ErrInvalidID`, and publish nothing.

`Close` is safe to call more than once and from several goroutines: the first call closes the runtime, the others return nil at once. A `Connect` in progress when `Close` is called, the edge node's walk to another server included, returns `ErrClosed` and leaves no connection up; the state stays `Closed`.

`Close` ends the goroutines and timers the runtime started (the edge node's rebirth that an NCMD asked for and its walk to another server, a call of its `BdSeqStore`, the rebirth requests of `host` and `app` and their timers) and returns once each has ended or is running application code: a callback, `Metrics` or `Logger` method, `BdSeqStore` or `RetryPolicy` (since v0.11.0; before, it waited for those too). Their publishes and connects end with `Close`, and a rebirth request not yet sent is not sent; only the NDEATH that a walk publishes as it leaves a server goes on, within 10 s, so that the broker does not discard the will. A goroutine left in application code is abandoned: it is logged at warn level (`close: N goroutines left running in application code`), sends and connects nothing once the callback returns (a `host` or `app` goroutine may still deliver `OnNodeEvent` facts found before `Close`), and ends then. `Close` does not wait for it. `Close` also returns when its `ctx` ends first, with an error that wraps the `ctx`'s, abandoning what is left. A callback that calls `Close`, or waits for a lock the caller of `Close` holds, does not keep it from returning. A callback the transport is running when `Close` is called (`OnNodeCmd`, `OnNodeData`, say) may finish after `Close` returned.

Once `Close` was called, while it disconnects and after it returned, an operation returns an error that matches `ErrClosed` and the error it returns on an open runtime that cannot do it: `ErrNotConnected` or `ErrNoBirth` for the edge node's publishes and `Rebirth`, `ErrNotConnected` for the commands of `host` and `app`. `Disconnect` returns nil.

An operation on its way to the transport when `Close` is called ends with `Close`: the context the transport has for it ends, and an error the transport returns comes back wrapped, so that it matches `ErrClosed` as well as the transport's error. For an edge node's publish, the context ends when `Close` is called, and `Close` waits for the transport to return before it publishes the NDEATH. For a command of `host` and `app`, it ends once `Close` has disconnected the transport, so a transport that ends a publish when it is disconnected returns the error it returns for that: with `PahoTransport`, one that wraps `mqtt.ErrConnectionLost`. `Close` does not wait for a command. A transport that returns nil, for a message that went out, makes the operation return nil.

An edge node goes through `PublishBirth`, `PublishDeviceBirth`, then `PublishNodeData`, `PublishDeviceData` and `PublishDeviceDeath`. Data before the birth returns `ErrNoBirth`. Aliases must be unique across the node: a birth that breaks that returns `ErrDuplicateID`. Template definitions go in the NBIRTH only, and every template instance of the node and its devices refers to one of them: a message that breaks that returns `payload.ErrUnknownTemplate` or `payload.ErrInvalidTemplate` and is not published. `payload.NewTemplateDefs` and `TemplateDefs.Check` do the same check for a caller; `host` and `app` use them on receipt and log what breaks it.

An edge node has one connection at a time: `Connect` while it is connecting or connected returns `ErrAlreadyConnected` and leaves the connection as it is. `Rebirth` repeats the births of the current connection: before the program's `PublishBirth` on that connection it returns `ErrNoBirth` and publishes nothing, and so does a rebirth an NCMD asks for. After `Disconnect` or a lost connection every device is offline until `PublishDeviceBirth` is called for it again, so a rebirth repeats only the DBIRTHs of the current connection. A message that `Publish` hands to the transport takes its `seq` even when the transport returns an error, since the message may have gone out; one that is not handed over, for a `ctx` that has already ended, does not.

In `host` and `app`, an NDEATH of an edge node that was never born calls neither `OnNodeDeath` nor `Metrics.OnNodeDeath`.

The messages `host` and `app` hold for reordering are bounded over all edge nodes, at 4096 messages and 8 MiB of payload ([SECURITY.md](SECURITY.md)); to make room for the next one, the oldest held message of any edge node is dropped and logged at debug level. A `Metrics` that implements `sparkplugb.HeldDropMetrics` has `OnHeldDrop(groupID, edgeNodeID, messageType)` called for each message so dropped. A held message that waited 30 s for the gap before it is dropped without this call. `Metrics` itself is unchanged.

## Callbacks

| Callback | Called on | Locks of the runtime held | May call the runtime |
|---|---|---|---|
| `OnState` of `edge`, `host`, `app`; `Metrics.OnStateChange` | The goroutine that made the transition (the caller of `Connect`, `Disconnect` or `Close`, the transport's for a lost connection or a STATE, the edge node's while it walks), or one that was delivering an earlier transition | none | yes: `State`, `PublishBirth` on `Online`, `Close`, `Connect` after `Disconnected`. A transition the call makes is delivered after the handler returns |
| `edge`: `AuthorizeCommand`, `OnNodeCmd`, `OnDeviceCmd`, `OnCommand`, `OnHostState`; `Metrics.OnMessage` | The transport's, per message | none | yes |
| `host`, `app`: `AuthorizeNode`, `OnNodeBirth`, `OnNodeData`, `OnNodeDeath`, `OnDeviceBirth`, `OnDeviceData`, `OnDeviceDeath`; `Metrics.OnNodeBirth`, `OnNodeDeath` | The transport's, per message | none | yes |
| `host`, `app`: `OnNodeEvent` | The goroutine that found the fact (the transport's, a timer's, the runtime's own for a rebirth request), or one delivering earlier facts | none | yes |
| `host`, `app`: `Config.SessionChecksFor`; `SessionDropMetrics.OnSessionDrop`; `HeldDropMetrics.OnHeldDrop` | The transport's, per message | none | `SessionChecksFor`: no, it must not block; `OnSessionDrop`, `OnHeldDrop`: yes |
| `edge`: `RetryPolicy.ShouldRetry`, `Metrics.OnConnect` | The edge node's, while it walks to another server | none | yes |
| `edge`: `Metrics.OnPublish` | The goroutine that published: the caller of a publish, `Rebirth`, `Disconnect` or `Close`, the edge node's for a rebirth an NCMD asked for and for the NDEATH of a walk. As the method returns, for each message it handed to the transport, in order (`Rebirth`: each of its births) | none | yes |
| `edge`: `BdSeqStore` (`Load`, `Store`; `LoadBdSeq`, `StoreBdSeq`, `StoreBdSeqIf`) | A goroutine of the node's, one call at a time, while `Connect` waits for it within its `ctx` and `Close` (since v0.11.0; before, the caller of `Connect` with the node's lock held) | none | yes: `State`, `BdSeq`; a `Connect` from it returns `ErrAlreadyConnected` |
| `Logger` | Any goroutine of the runtime | none (since v0.10.2) | yes |

`OnState` is called once per transition, one call at a time, in the order of the transitions. `Disconnected` after `Disconnect`, or after a `Connect` that failed, is delivered once the runtime has ended the connection, so a `Connect` from the handler is not ended with it. The edge node does not publish an NBIRTH on its own: publish it from `OnState` when the state becomes `Online`, which also covers the session after a walk to another server ([examples/server-walking](examples/server-walking/main.go)). The next message waits for a message callback to return, so it should not block: with `PahoTransport` one that blocks long enough makes Paho's keep-alive fail, and the broker publishes the runtime's will ([LIMITATIONS.md](LIMITATIONS.md), ARCHITECTURE.md "Goroutines").

A callback, `Metrics` method, `Logger` method, `BdSeqStore` or `RetryPolicy` that panics is recovered where the runtime calls it and logged at error level, `callback did not return normally: callback=<name> value=<value>` with the stack, once the runtime holds none of its locks. The runtime goes on: the message is applied as without the callback, a decision refuses, a `BdSeqStore` fails `Connect`, a `RetryPolicy` ends the walk, a `Logger` loses the entry.

The edge node's `bdSeq` is stored before any will or NBIRTH carries it (since v0.11.0). `Connect` loads the stored value and stores the next one, one call of the store at a time, and uses it only once `Store` returned nil. A store call that has not returned when `Connect`'s `ctx` ends, or `Close` is called, has an unknown outcome: `Connect` returns `edge.ErrBdSeqUncertain` and sends nothing. The next `Connect` waits for that call within its own `ctx`, and returns `ErrBdSeqUncertain` while it still runs, so the store is never called beside a write that may land late; once it has ended, `Connect` loads again and goes on from what the store holds. A store that implements `edge.BdSeqStoreContext` is given a context that ends with `Connect`'s and with `Close`; one that implements `edge.ConditionalBdSeqStore` is written conditionally on the value loaded (`edge.ErrBdSeqChanged`).

A callback that ends its goroutine with `runtime.Goexit` (`testing.T.FailNow`, for one) cannot be stopped. Since v0.9.0 the runtimes keep going around it:

- On the transport's goroutine (the message callbacks, the decisions, the facts, `Metrics.OnMessage`, `SessionChecksFor`), it ends the transport's delivery with it, as far as the runtime can tell: `PahoTransport` delivers the messages of a connection on one goroutine, and delivered nothing more after such a call. The runtime ends that connection instead of staying connected deaf: an edge node publishes its NDEATH, a host its STATE death, and the state becomes `Disconnected`, so that `OnState` can connect again. The fact reports the operation with `sparkplugb.ErrCallbackExited`: a decision refused (`CommandDecisionFailed`, `EventNodeDecisionFailed`), a handler failed (`CommandHandlerFailed`).
- `OnState` and `Metrics.OnStateChange`: the transitions after it are still delivered.
- `Metrics.OnPublish` during a rebirth an NCMD asked for: the next request rebirths the node again.
- The edge node's `BdSeqStore` fails `Connect` with an error that matches `sparkplugb.ErrCallbackExited` and leaves the node `Disconnected`; the caller's goroutine goes on (since v0.11.0); a `RetryPolicy`, `OnState` or `Metrics.OnConnect` during a walk ends the walk, and one while the walk connects ends that connection too, leaving the node `Disconnected`.
- On the caller's goroutine (`Connect`, `Disconnect`, `Close`, a publish), the call ends where the callback was: call `Close`.
- A `Logger` loses the entry, and the rest of the call it was made in; the runtime holds none of its locks then (since v0.10.2). An entry of a state transition is written after `OnState`, so that transition is still delivered.

An NCMD that sets `Node Control/Rebirth` to true, by name or by the alias the node's NBIRTH gave it, starts a rebirth; its other metrics, if any, still go to `OnNodeCmd`. `OnDeviceCmd` receives the device ID of the DCMD topic as it is, also one the node never published a DBIRTH for: the handler checks it, or `AuthorizeCommand` does (`Command.Born`). The other Node Control metrics (`Reboot`, `Next Server`, `Scan Rate`) are not served by the node: they go to `OnNodeCmd`. A command that the transport delivers after the session of its connection ended (`Disconnect`, `Close`, a lost connection) is not passed on (since v0.9.0; `CommandIgnored`). The host and the application do the same with the messages of a connection that ended, or that a later one replaced (since v0.10.2): they are dropped before `Metrics.OnMessage`, change no state and reach no callback. `PahoTransport` can deliver a few of those after `Close` returned, the ones it queued behind a slow callback.

## Decision points

`edge.Config.AuthorizeCommand` decides every NCMD and DCMD before the node acts on it, `host.Config.AuthorizeNode` and `app.Config.AuthorizeNode` every NBIRTH and every message of an edge node not tracked. Each is `func(ctx, request) error`: nil allows, any error refuses; a panic, a `runtime.Goexit` and an allow after its context ended (`sparkplugb.ErrDecisionEnded`) refuse too. They are supplemental to the broker's access control and to the runtime's own checks. Each is told the publisher of its message next to the claimed IDs (`Command.Publisher`, `NodeRequest.Publisher`, since v0.10.0): resolved by a transport that implements `mqtt.IdentitySubscriber`, after the topic and payload were validated and before the decision, and `IdentityUnresolved` otherwise; `Publisher.Require` refuses what a policy does not accept. What each is asked, grants, holds and gets as context, and what a refusal does on the wire, is in [SECURITY.md](SECURITY.md#decision-points); the facts that report the decisions in [OBSERVABILITY.md](OBSERVABILITY.md#facts).

## Session checks

`host.Config` and `app.Config` take `SessionChecks`, a set of `sparkplugb.SessionChecks`, or `SessionChecksFor` to choose them per edge node. None is set by default. They go beyond Sparkplug B 3.0: each drops an NDATA or DDATA of the session that ended, which a broker delivered among the new session's and which would otherwise be applied to it (go-sparkplugb#24, [LIMITATIONS.md](LIMITATIONS.md)), and each drops valid data of an edge node that breaks its assumption.

| Check | Drops | Also drops, from edge nodes that break the assumption |
|---|---|---|
| `CheckBirthMillisecond` | An NDATA or DDATA stamped in the millisecond of the NBIRTH, that arrived before it | A new-session NDATA or DDATA in that millisecond that the broker delivered before the NBIRTH |
| `CheckOlderInSequence` | An NDATA or DDATA stamped before the NBIRTH, within 30 s of it, that carries the `seq` the session expects next | Data stamped earlier than its time of publishing (a sample time), or by a clock that went back |

Births and deaths are never dropped by these checks, and a message without a timestamp is not judged. A valid message dropped leaves a gap in the sequence, which costs a rebirth like a lost message. Use them for edge nodes that stamp a payload with its time of publishing, from a clock that does not go back, as this module's `edge` does. `New` refuses bits other than `SessionChecksAll`. A `Metrics` that implements `sparkplugb.SessionDropMetrics` has `OnSessionDrop` called for every message dropped as of an ended session, by these checks or by the check that is always made (out of sequence and older than the NBIRTH).

## Ownership

| Value | Whose |
|---|---|
| Metrics given to `edge` `PublishBirth`, `PublishDeviceBirth` | The caller's. A metric without a timestamp is stamped. The node keeps copies for `Rebirth`: a later change of the caller's is not in a rebirth until it is sent as data |
| Metrics given to `PublishNodeData`, `PublishDeviceData` | The caller's. A metric without a timestamp is stamped; the payload is encoded before the call returns, and the node keeps copies of the values for the rebirth |
| Metrics a callback receives (`edge` commands, `host`/`app` births and data) | The callback's: the runtime keeps copies of what it stores |
| `host`/`app` `GetNode`, `Nodes` | The caller's: snapshot copies |
| `payload.GetValue` | The `[]byte` of Bytes and File, the DataSet and the Template are the metric's own; arrays are new slices |
| `payload.SetValue`, `NewMetric` | A `[]byte` of Bytes or File, a DataSet and a Template are kept, not copied; arrays are encoded into new bytes |
| `payload.GetDataSetValues` | `columns` is the DataSet's own slice; `types` and `rows` are new |
| `payload.NewDataSet` | `columns` is kept, not copied |
| `payload.NewTemplateDefinition`, `NewTemplateInstance` | The `metrics` and `params` slices are kept, not copied |
| `payload.GetPropertyValue`, `NewPropertyValue` | A PropertySet or PropertySetList is the PropertyValue's own, and is kept, not copied |
| The payload of an `mqtt.MessageHandler` | The handler's: the `host` and `app` runtimes keep it while they hold a message for reordering |

## Custom transports

`mqtt.Transport` has `Connect`, `Publish`, `Subscribe` and `Disconnect`. An implementation honours the fields of `ConnectOpts`, `Username` and `Password` included, and reports a lost connection through `OnConnectionLost` with an error wrapping `ErrConnectionLost`. It gives each message a payload slice of its own, which it does not use or change after the handler is called. A transport that can end its connection with the reason code "Disconnect with Will Message" (MQTT 5.0) implements `mqtt.WillDisconnecter`: the edge node then uses it for every DISCONNECT, as Sparkplug requires over MQTT 5.0, and falls back to `Disconnect` when it returns an error matching `errors.ErrUnsupported`; host applications and applications never use it. A transport that can tell who published a message implements `mqtt.IdentitySubscriber` as well: the runtimes then subscribe with `SubscribeIdentity`, and call the `mqtt.ResolveFunc` of a message, at most once, for the messages they decide on.

`PahoTransport` returns from `Connect` when the broker accepts the connection, `ctx` ends or `ConnectTimeout` passes, whichever comes first, and an attempt that ended with `ctx` or the timeout does not connect later. It does not hold its lock while it waits: `Disconnect` during `Connect` returns at once and ends the attempt. Its zero value uses the timeouts of `NewPahoTransport`. `Connect` on a live connection ends it first, as `Disconnect` does (DISCONNECT, so the broker discards the will), without calling that connection's `OnConnectionLost`: at most one connection is up.

Errors: [ERRORS.md](ERRORS.md).
