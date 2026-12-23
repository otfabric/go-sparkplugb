# Errors

Errors are wrapped with the operation (`sparkplugb: connect: ...`): test them
with `errors.Is`. Error text is for people and may change. Each package has its
own sentinels; `ErrClosed` and `ErrNotConnected` of `edge`, `host` and `app` are
distinct values.

## sparkplugb (root)

| Error | Returned when |
|---|---|
| `ErrDecisionEnded` | Not returned by a call: the `Err` of an `edge.CommandReport` (`CommandDecisionEnded`) or a `sparkplugb.NodeEvent` (`EventNodeDecisionEnded`) whose decision allowed after `Close` or the end of the connection it was asked on, or did not return within `Config.DecisionTimeout` (since v0.11.0; the error then also matches `context.DeadlineExceeded`). It has refused |
| `ErrCallbackExited` | Wrapped by the `Err` of a report whose decision or handler called `runtime.Goexit` (`CommandDecisionFailed`, `CommandHandlerFailed`, `EventNodeDecisionFailed`); since v0.11.0 the connection goes on. Since v0.13.0 also by a decision whose transport's resolver (`mqtt.ResolveFunc`) called it, which runs within the decision; before, it ran on the transport's goroutine and its `Goexit` ended the connection. Also wrapped by the error of the edge node's `Connect` when its `BdSeqStore` called it (since v0.11.0) |
| `ErrDecisionBusy` | Not returned by a call: the `Err` of an `edge.CommandReport` (`CommandDecisionFailed`) or a `sparkplugb.NodeEvent` (`EventNodeDecisionFailed`) whose decision was not asked, because `MaxAbandonedDecisions` earlier decisions that did not return within the `DecisionTimeout` still run (since v0.11.0). It has refused; `SessionChecksFor` gives the default checks. An NBIRTH of a tracked edge node refused so keeps the edge node, and a rebirth is requested once there is room (`RebirthDecisionBusy`, since v0.16.0) |
| `ErrInvalidConfig` | The `New` of `edge`, `host` and `app`, for a `Config.DecisionTimeout` above `MaxDecisionTimeout` (1 min) (since v0.15.0); `mqtt5.Transport.Connect`, for an `ObservationTimeout` that is negative or above `mqtt5.MaxObservationTimeout` (1 min) (since mqtt5/v0.6.0) |
| `ErrIdentityRequired` | `PublisherIdentity.Require`, when the publisher's identity is unresolved, failed (the error also wraps the resolver's `Err`), or resolved with a `Trust` the caller does not accept. A decision returns it to refuse a command or an edge node: it is then the `Err` of the `CommandRefused` or `EventNodeRefused` report (since v0.10.0) |

The error a decision returns is its own: it is the `Err` of the report, and
goes nowhere else; Sparkplug sends no refusal.

## edge

| Error | Returned when |
|---|---|
| `ErrClosed` | `Connect` is called on a closed node, or `Close` is called while `Connect` or a walk to another server is in progress. Once `Close` was called, the publishes and `Rebirth` return an error that matches `ErrClosed` and `ErrNotConnected` or `ErrNoBirth`, as on an open node that is not online or not born. A publish on its way to the transport when `Close` is called returns an error that matches `ErrClosed` and the transport's error |
| `ErrNotConnected` | `PublishBirth` or `Rebirth` is called when the node is not online |
| `ErrNoBirth` | Node data or a device birth, data or death comes before the node's birth; `Rebirth` before the program's `PublishBirth` on the current connection |
| `ErrAlreadyConnected` | `Connect` while the node is connecting or connected; `Disconnect` first |
| `ErrBdSeqUncertain` | `Connect`, when a call of the `BdSeqStore` did not return within its `ctx` or before `Close` (since v0.11.0): whether the `bdSeq` was stored is not known, and nothing was sent. The next `Connect` waits, within its own `ctx`, for that call to end and returns `ErrBdSeqUncertain` while it is still running; once it has ended, `Connect` loads the store again. After `Close`, `Connect` returns `ErrClosed` |
| `ErrBdSeqChanged` | Returned by a `ConditionalBdSeqStore` whose stored value is no longer the one loaded; `Connect` fails with it and the next `Connect` loads again (since v0.11.0) |
| `ErrDuplicateID` | `PublishBirth` or `PublishDeviceBirth` uses an alias twice, or one of another part of the edge node |
| `payload.ErrUnknownTemplate` | A template instance in `PublishBirth`, `PublishDeviceBirth`, `PublishNodeData` or `PublishDeviceData` refers to a definition that the NBIRTH does not have |
| `payload.ErrInvalidTemplate` | A template in one of those breaks another rule of Sparkplug for templates, for one a definition outside the NBIRTH ([payload](#payload)) |
| `topic.ErrInvalidID` | `New` with a `GroupID`, `EdgeNodeID` or `PrimaryHostID` that is not valid UTF-8 or contains `/`, `+` or `#`; `PublishDeviceBirth`, `PublishDeviceData` or `PublishDeviceDeath` with a device ID that is empty, not valid UTF-8, or contains `/`, `+` or `#`, which is not published |
| `ErrRetryDeclined` | Not returned by a call: `Node.WalkErr`, when the walk to another server stopped because the `RetryPolicy`, or `sparkplugb.ExponentialBackoff{}` when none is configured, answered not to retry; it wraps the last attempt's error too (since v0.15.0) |
| `ErrRetryPolicyFailed` | Not returned by a call: `Node.WalkErr`, when the walk stopped because the configured `RetryPolicy` gave no answer; the default policy does not decide for it (since v0.15.0). One of its kinds matches too: `ErrRetryPolicyTimeout` (it did not return within the `DecisionTimeout`), `ErrRetryPolicyPanicked`, `ErrRetryPolicyExited` (it called `runtime.Goexit`; also `sparkplugb.ErrCallbackExited`), `ErrRetryPolicyNotAsked` (`sparkplugb.MaxAbandonedDecisions` earlier calls still ran) |
| `ErrInvalidState` | Deprecated. Not returned: an operation in the wrong state returns `ErrNotConnected`, `ErrNoBirth` or `ErrClosed` |

## host

| Error | Returned when |
|---|---|
| `ErrClosed` | `Connect` is called on a closed host application, or `Close` is called while `Connect` is in progress. Once `Close` was called, `SendNodeCommand`, `SendDeviceCommand` and `RequestRebirth` return an error that matches `ErrClosed` and `ErrNotConnected`. A command on its way to the transport when `Close` is called returns an error that matches `ErrClosed` and the transport's error (with `PahoTransport`, `mqtt.ErrConnectionLost`) |
| `ErrNotConnected` | An NCMD or DCMD is sent without a connection |
| `topic.ErrInvalidID` | `New` with a `HostID` that is not valid UTF-8 or contains `/`, `+` or `#` |

A received template that breaks Sparkplug is not an error: `host` logs a warning
with the `payload` error, and applies and delivers the message.

## app

| Error | Returned when |
|---|---|
| `ErrClosed` | `Connect` is called on a closed application, or `Close` is called while `Connect` is in progress. Once `Close` was called, `SendNodeCommand`, `SendDeviceCommand` and `RequestRebirth` return an error that matches `ErrClosed` and `ErrNotConnected`. A command on its way to the transport when `Close` is called returns an error that matches `ErrClosed` and the transport's error, as in `host` |
| `ErrNotConnected` | An NCMD or DCMD is sent without a connection |

Received templates: as `host`.

## mqtt

| Error | Returned when |
|---|---|
| `ErrConnectionLost` | Passed to `ConnectOpts.OnConnectionLost` when the connection ends: a broker drop, a client-ID takeover, or `Disconnect` on the transport. A custom `Transport` must wrap it. Also wrapped by the error of `PahoTransport.Connect` when `Disconnect` is called during it |
| `context.Canceled`, `context.DeadlineExceeded` | Wrapped by the error of a `PahoTransport` operation, `Connect` included, whose context ended first |

## mqtt5

The module `github.com/otfabric/go-sparkplugb/mqtt5` has its own
[ERRORS.md](mqtt5/ERRORS.md), where each is described.

| Error | Returned when |
|---|---|
| `mqtt5.ErrCleanSessionRequired` | `Connect` with `CleanSession` false |
| `mqtt5.ErrUnsupportedTrust` | Not returned by a call: the `IdentityErr` of a message whose resolved identity claims more trust than its claims support |
| `mqtt5.ErrResolverPanicked` | Not returned by a call: wrapped by the `IdentityErr` of a message whose identity resolver panicked |
| `mqtt5.ErrMetadataTooLarge` | Not returned by a call: the `Err` of the `sparkplugb.PublisherIdentity` a runtime receives for a message with more metadata than `mqtt5.MaxPublisherMetadataBytes` (since mqtt5/v0.7.0) |

## payload

| Error | Returned when |
|---|---|
| `ErrNilMetric` | The metric is nil |
| `ErrTypeMismatch` | The value does not have the datatype: on `SetValue`, `NewDataSet`, `NewTemplateParameter` and `NewPropertyValue` its Go type, a wire value out of range, or a `time.Time` before the epoch; on `GetValue`, `GetDataSetValues`, `GetTemplateParameterValue` and `GetPropertyValue` an integer that is out of the datatype's range, or a value carried in another field than the datatype's, for every datatype: a string in a Float metric, a template in a DataSet metric ([Integers](INTEROPERABILITY.md#integers)) |
| `ErrUnknownType` | The datatype is not one the codec knows; `NewDataSet` with a column type that is not basic (Int8 to Text); `GetDataSetValues` meets a cell with a value in such a column |
| `ErrInvalidArray` | Array bytes are not a valid encoding of the datatype |
| `ErrArrayTooLarge` | `GetValue` meets an array, of any array datatype, with more than `MaxArrayElements` elements |
| `ErrStringTooLarge` | `GetValue` meets a string or StringArray element above `MaxStringBytes`; `GetPropertyValue` or `GetTemplateParameterValue` a string above it |
| `ErrColumnMismatch` | A DataSet's columns, types or rows disagree in count: on `NewDataSet`, and on `GetDataSetValues` columns and types of different counts, a `num_of_columns` that differs from them, or a row with more cells than the DataSet has types |
| `ErrUnknownTemplate` | `NewTemplateDefs` or `TemplateDefs.Check` meets a template instance whose `template_ref` names no definition of the NBIRTH |
| `ErrInvalidTemplate` | `NewTemplateDefs` or `TemplateDefs.Check` meets a template that breaks another rule of Sparkplug 3.0.0 6.4.13–6.4.14: a definition outside the NBIRTH, with a `template_ref`, without a name or twice; an instance without `is_definition` or `template_ref`; a member or parameter its definition lacks; an instance in a birth without every member of its definition; a version, `template_ref` or parameter name that is not UTF-8; a parameter of a definition without name or type, or of a type that is not basic; templates nested more than 32 deep |

## topic

| Error | Returned when |
|---|---|
| `ErrInvalidTopic` | The topic does not have the structure of the namespace |
| `ErrInvalidNamespace` | The topic is not under `spBv1.0` |
| `ErrInvalidMessageType` | The message type is not a Sparkplug one |
| `ErrInvalidID` | A group, edge node, device or host ID is empty, is not valid UTF-8, or contains `/`, `+` or `#` |

## Errors without a sentinel

`New` of `edge`, `host` and `app` returns an unexported error for missing
required configuration. `edge.Node.Connect` returns an unexported error, naming
it, when the `BdSeqStore` does not return normally; one that ended its goroutine
with `runtime.Goexit` matches `sparkplugb.ErrCallbackExited` (since v0.11.0).
`Close` of `edge`, `host` and `app` returns an error that wraps its `ctx`'s
when that ended before the goroutines of the runtime's own work had (since
v0.11.0). `mqtt.PahoTransport` returns unexported errors for
timeouts and for an operation without a connection (`sparkplugb: connect timeout`,
`publish timeout`, `subscribe timeout`, `not connected`).
