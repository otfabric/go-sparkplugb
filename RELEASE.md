# go-sparkplugb Releases

## v0.17.0

**Date:** 2026-12-23
**Previous release:** v0.16.0

The security-relevant facts of a runtime have a delivery worker, a queue and a count of losses of their own (policy 1.11, OBS-R03). Before, `edge`, `host` and `app` delivered them on the goroutine that also calls the callbacks of the messages, `Metrics` and the `Logger`: one of those that blocked, or a `Logger` slower than its entries came, held every fact until the queue overflowed, and a flood of facts held the callbacks of the messages. The state transitions waiting for `OnState` are bounded, and `host` and `app` call `Metrics.OnConnect`, which they declared and never called. A minor release: which callbacks can run at the same time, their order and what the counters count change ([docs/upgrading.md](docs/upgrading.md#to-v0170)). The exported API only gains names. The `mqtt5` module has a release of its own beside this one, mqtt5/v0.7.0 ([mqtt5/RELEASE.md](mqtt5/RELEASE.md)), whose resolver no longer keeps the payloads of the messages; an application that sets `ResolveIdentity` takes both. Neither requires the other.

Consumers: sparkplugbctl and sparkplugb-interop (`own/go-sparkplugb`), both on v0.16.0, set `OnState`, the message callbacks and a `Logger`, which stay on one goroutine in order, and none of the callbacks that move, no `Metrics`, and read no `DeliveryStats`: the release needs no change in them; each takes it in a pull request of its own. This repository's `interop` module uses the working tree.

### Breaking

- **`edge`, `host`, `app`: the callbacks of the security-relevant facts run on a goroutine of their own, at the same time as the others.** They are `edge.Config.OnCommand`, `OnHostState` and the `Metrics.OnConnect` of a walk; `OnNodeEvent`, `OnSessionDrop` and `OnHeldDrop` of `host` and `app`. Before, one goroutine per runtime called these, the callbacks of the messages, `OnState`, `Metrics` and the `Logger`, one at a time. Who notices: a program whose fact callback shares data with another callback without a lock. Migration: guard that data. No option restores the shared goroutine.

  ```go
  // before: safe, one callback at a time
  OnNodeData:  func(g, n string, ms []*pb.Payload_Metric) { seen[n]++ },
  OnNodeEvent: func(e sparkplugb.NodeEvent) { delete(seen, e.EdgeNodeID) },

  // after: the two can run at once
  OnNodeData:  func(g, n string, ms []*pb.Payload_Metric) { mu.Lock(); defer mu.Unlock(); seen[n]++ },
  OnNodeEvent: func(e sparkplugb.NodeEvent) { mu.Lock(); defer mu.Unlock(); delete(seen, e.EdgeNodeID) },
  ```

- **`edge`: the order of the reports against other callbacks.** `OnHostState` can come before `OnState` with the transitions that STATE made; before, it came after. The report of a command with no handler to wait for (refused, malformed, ignored, dropped) can come before the report of an earlier command whose handler still runs; before, reports came in the order of the commands. A command's report still comes after its handler returned. Who notices: a program that reads the node's state in `OnHostState` from what `OnState` stored, or that takes reports as ordered. Migration: use `Node.State()`, and join reports by `Connection` and `ID`.
- **`DeliveryStats().NotificationsDropped` no longer counts lost facts.** The new `SecurityEventsDropped` counts them, each once, `NodeEventsDropped()` included. Before, the lost reports of an edge node and `OnSessionDrop` and `OnHeldDrop` were counted in `NotificationsDropped`, and a report that found the queue full was counted as dropped even when it was delivered through its reserve. Who notices: monitoring that watches `NotificationsDropped` only. Migration: watch both.
- **At most `sparkplugb.MaxQueuedTransitions` (1024) state transitions wait for `Metrics.OnStateChange` and `OnState`.** Beyond it the oldest is dropped and counted (`DeliveryStats().StateTransitionsDropped`), and the newest is always delivered. Before, they had no bound: while `OnState` blocked, whoever publishes the primary host's STATE could make an edge node's queue grow. Who notices: a program whose `OnState` blocks for more than 1024 transitions and counts them. Migration: act on the `new` state.
- **The facts that wait for one consumer are bounded at about `sparkplugb.MaxQueuedFactBytes` (4 MiB) too,** their IDs and the texts of the library's errors. Before, only their number was. Who notices: a program whose fact callback is slow while publishers use IDs of many kilobytes. Migration: return quickly from the callback.
- **`edge`: what waits with its publisher still to resolve counts as holding its message,** with a transport that resolves publishers (`mqtt.IdentitySubscriber`, as `mqtt5.Transport` with `ResolveIdentity`): the payload counts in `MaxQueuedFactBytes` for a report (`OnHostState`; `OnCommand` without `AuthorizeCommand`, for a command with no handler), and a second time in `MaxQueuedNotificationBytes` for a command that waits for its handler. Before, neither was counted, and 1024 waiting reports could keep 1024 whole messages with no loss shown. Who notices: a program whose callback blocks while large commands arrive, which now sees `SecurityEventsDropped`, or `CommandDropped`, earlier. Migration: return quickly from the callback, or decide in `AuthorizeCommand`, which resolves the publisher first.
- **`host`, `app`: `Metrics.OnConnect` is called once for each `Connect`,** as it returns, on its caller's goroutine, with the broker's URL, the duration and the error; not for a `Connect` after `Close`. Before, it was never called. Who notices: a program whose `Metrics` implements it. Migration: remove an own count of the same connects.
- **`Close` can leave two callbacks running, one of each worker,** both counted in `CallbacksAbandoned` and `CallbacksLeftRunning`; before, one of the delivery worker. It still waits for one `MaxCloseDrain` in all. `Close` called by a callback of one worker now lets the other deliver what it has queued; before, that was dropped. Who notices: a program that expects a count of 1. Migration: none otherwise.

### Added

- `sparkplugb.DeliveryStats.SecurityEventsDropped`, `StateTransitionsDropped`.
- `sparkplugb.MaxQueuedFactBytes`, `MaxQueuedTransitions`.

### Fixed

- A delivery worker whose queue never became empty kept room for every callback it had ever delivered: the slice was reused only once empty, so its memory grew for as long as the application was slower than its messages. The room now follows what waits, and that of a burst is given back.
- A `Logger` slower than its entries come no longer keeps the delivery worker from the callbacks: the worker writes a few entries at a time between them.
- The report of a command that `Close` dropped with its handler is counted (`SecurityEventsDropped`), and so are the transitions `Close` leaves undelivered.

### Documentation

- OBSERVABILITY.md: "Security-event capacity" (admission, saturation, delivery and shutdown), the facts, the counters and `OnConnect`; API.md ("Lifecycle", "Callbacks"), ARCHITECTURE.md, LIMITATIONS.md, SECURITY.md (resource limits), TESTING.md; docs/upgrading.md: "To v0.17.0"; the `mqtt5` module's documents are in its own release.
- Engineering policy 1.11 (`.otfabric/policy.yaml`).

### Tests

- OBS-R03: the `TestOBSR03_*` tests of `edge`, `host` and `app` (admission, saturation, delivery, shutdown, `Close` from a callback of either worker), `TestTransitionsBounded` (edge, host, app) and `TestMetricsOnConnect` (host, app); each fails on v0.16.0.
- `internal/deliver`: `TestReportsLost`, `TestLoggerBatch`, `TestSettleTellsTheWorkersApart`, `TestEventSize`, `TestQueueRoomIsBounded` (fails on v0.16.0), `TestLoggerRoomIsBounded`; `internal/callback`: `TestQueueBounds`, `TestQueueRoomIsBounded`; `internal/appframe`: `TestOn` and `TestCallNotInlined` cover the second frame.
- New: `TestCommandReportBurst` (edge): handlers that return faster than their reports are delivered; every command is reported or counted in `SecurityEventsDropped`. `TestCommandDropped` lets each report be delivered before the next handler returns.
- Changed: `TestCommandAfterSessionEnd` (edge) reads the report lost after `Close` from `SecurityEventsDropped`; `TestWorkerBound` (`internal/deliver`) no longer covers the reserve for reports, which the second worker replaces.

---

## v0.16.0

**Date:** 2026-12-05
**Previous release:** v0.15.0

A host application or an application keeps an edge node it tracks when that node's NBIRTH finds no room for its decision: the NBIRTH is discarded, the edge node and its session are kept, and a rebirth is requested from it once there is room. Before, such an NBIRTH, refused by the runtime's capacity rather than by the application, made the runtime forget the edge node. An NBIRTH that `AuthorizeNode` refuses still makes it forget the edge node, as documented ([SECURITY.md](SECURITY.md)). A minor release: what `host` and `app` keep after an `ErrDecisionBusy` refusal changes ([docs/upgrading.md](docs/upgrading.md)). Use mqtt5/v0.6.0 or later with the MQTT 5 transport: its observation of messages (`OnMessage`) is bounded across connections.

Consumers: sparkplugbctl and sparkplugb-interop (`own/go-sparkplugb`) set neither `AuthorizeNode` nor `SessionChecksFor`, so their messages need no decision and the change makes no difference to them; each takes the release in a pull request of its own. This repository's `interop` module uses the working tree.

### Breaking

- **`host`, `app`: an NBIRTH of a tracked edge node refused unasked (`sparkplugb.ErrDecisionBusy`) keeps the edge node.** The refusal comes from the runtime's capacity: `sparkplugb.MaxAbandonedDecisions` decisions running past their deadline, `MaxDecisionLanes` lanes busy, or the edge node's own lane full. The NBIRTH is discarded, as any message not admitted; the edge node, its session, held messages and timers stay; `OnNodeEvent` reports `EventNodeDecisionFailed` with `ErrDecisionBusy` as before; and once there is room for the next decision (an abandoned decision returns, a lane takes a message off, or a rebirth request on its way ends) the runtime requests a rebirth from the edge node, reported as `EventRebirthRequested` with `RebirthDecisionBusy`, at most one per edge node per rebirth interval as for any request. Before, the runtime forgot the edge node, without `OnNodeDeath`, and requested no rebirth. Who notices: an application with `AuthorizeNode` or `SessionChecksFor` that expected `GetNode` to return nil after such an event, or that requested the rebirth itself. Migration: treat `EventNodeDecisionFailed` with `ErrDecisionBusy` for a tracked edge node's NBIRTH as a discarded message; `GetNode` returns the session the runtime holds until the next NBIRTH is admitted; drop an own rebirth request for it, or keep it (requests are throttled per edge node). An NBIRTH that `AuthorizeNode` refuses, or that fails or ends past its deadline, still makes the runtime forget the edge node.

### Added

- `sparkplugb.RebirthDecisionBusy` (`"decision_busy"`).

### Documentation

- docs/upgrading.md: "To v0.16.0".
- API.md ("Callbacks": the lanes and the budget), SECURITY.md (decision points), LIMITATIONS.md, ERRORS.md (`ErrDecisionBusy`), OBSERVABILITY.md; for mqtt5/v0.6.0: SECURITY.md (resource limits), ERRORS.md (`ErrInvalidConfig`), OBSERVABILITY.md, LIMITATIONS.md.
- TESTING.md: the C5 and C6 rows, and `internal/deliver`'s `TestDecideRoom`.

### Tests

- C5: `TestTrackedNodeKeptWhileDecisionsAreBusy` (host, app): with the budget of abandoned decisions spent, a tracked edge node's NBIRTH is discarded, the node and its session kept, its NDATA applied, and one rebirth requested once the decisions return; it fails on v0.15.0 (the node is forgotten).
- C5: `TestTrackedNodeKeptWhileTheLanesAreFull` (host, app): the same with `MaxDecisionLanes` lanes busy; it fails on v0.15.0 (the node is forgotten).
- C5: `TestTrackedNodeKeptWhileItsLaneIsFull` (host, app): the same with the edge node's own lane full; it fails on v0.15.0 (no rebirth is requested).
- `TestRebirthsWithRoom` (host, app): a request waits while there is no room or `maxRebirthRequests` are on their way, and is forgotten with its edge node; `TestRefusedBirthStillForgets` (host, app): a refusal of `AuthorizeNode` still forgets the edge node, with no rebirth request; `TestDecideRoom` (`internal/deliver`).

---

## v0.15.0

**Date:** 2026-12-05
**Previous release:** v0.14.0

`Close` accounts in public for what it leaves running, and nothing in the module identifies a goroutine any more. `DeliveryStats` of `edge`, `host` and `app` gains `CallbacksAbandoned`, a cumulative total of the goroutines `Close` returned without, and `CallbacksLeftRunning`, those of them that have not returned yet. A callback that calls `Close` is recognised by the frame the delivery worker calls it through, and the application's transport by the context the runtime gave it, where v0.14.0 read the goroutine's identifier from its stack. `Config.DecisionTimeout` has an upper bound, `sparkplugb.MaxDecisionTimeout`. An edge node's configured `RetryPolicy` that gives no answer stops the walk to another server, which says why (`Node.WalkErr`); the default policy decides only when none is configured. A minor release: what `New` accepts, what `Close` waits for in two cases, and what the walk does when its policy gives no answer change ([docs/upgrading.md](docs/upgrading.md#to-v0150)). Use mqtt5/v0.5.0 or later with the MQTT 5 transport.

**Correction to v0.12.0.** Its notes, API.md and TESTING.md (C11) said that a callback `Close` leaves running is "counted". It was counted inside the runtime only: the one public trace was the `close: N goroutines left running in application code` entry, which goes through the delivery worker, so it was dropped (counted in `LogEntriesDropped`) whenever the worker was the goroutine left running, the usual case. From this release the count is public (`CallbacksAbandoned`, `CallbacksLeftRunning`).

Consumers: sparkplugbctl (v0.12.1) and sparkplugb-interop (`own/go-sparkplugb`) require v0.14.0, set no `DecisionTimeout` and no `RetryPolicy`, do not call `Close` from a callback of another runtime and do not use the `mqtt5` module: the changes make no difference to them; each takes the release in a pull request of its own. This repository's `interop` module uses the working tree. The `mqtt5` module needs nothing of this release.

### Breaking

- **`edge`, `host`, `app`: `New` rejects a `Config.DecisionTimeout` above `sparkplugb.MaxDecisionTimeout` (1 min)** with an error that matches `sparkplugb.ErrInvalidConfig`. Before, any duration was taken, so a decision, or an edge node's `RetryPolicy`, could hold its lane or the walk for hours. Who notices: a program that sets `DecisionTimeout` above a minute. Migration: set at most a minute, and let a decision that needs longer answer from state the program keeps current on its own goroutine; a `RetryPolicy` returns at once with the wait the walk should make. Zero and negative values still mean `DefaultDecisionTimeout` (2 s). No option allows a longer one.
- **`edge`, `host`, `app`: `Close` called from a callback of another runtime's delivery worker does not wait for this runtime's worker while it delivers a callback.** The worker calls each callback through one frame, the same for every runtime, which tells `Close` that its caller is a callback, not whose. What this runtime's worker has queued then is dropped and counted (`NotificationsDropped`), and the callback it runs is counted (`CallbacksAbandoned`, `CallbacksLeftRunning`). Before, `Close` told the two workers apart by the goroutine's identifier and waited for this one up to `MaxCloseDrain`. Who notices: a program that closes one runtime from a callback of another and relies on the closed runtime's queued callbacks (its `OnState` with `Disconnected` and `Closed`) being called. Migration: close it from a goroutine of its own (`go other.Close(ctx)`) or after the callback returned; `Close` then waits for its worker within `MaxCloseDrain`, as before.
- **`edge`, `host`, `app`: `Close` counts the callback that called it** in `CallbacksAbandoned` and `CallbacksLeftRunning` until the callback returns, and in its `close: N goroutines left running in application code` entry, which the delivery worker, held by that callback, then cannot write (counted in `LogEntriesDropped`). Before, it left that goroutine out by its identifier. Who notices: a program that expects N, or `LogEntriesDropped`, to stay 0 after a `Close` from a callback. Migration: none needed; read `CallbacksLeftRunning` for the goroutines still running.
- **`edge`, `host`, `app`: the application's transport is recognised by the context the runtime gave it, not by its goroutine.** A `Connect` the transport's code makes from within one of the runtime's calls to it (its `Connect`, `Subscribe`, `Publish` or `Disconnect`), and a `Close` it makes within a call of an edge node's walk, do not wait for that call when they are given its context or one made from it. With another context they wait for it within their own context. Before, the goroutine's identifier told such a call apart whatever the context. Who notices: a custom `mqtt.Transport` that calls its runtime's `Connect` or `Close` from within its own methods with a context of its own. Migration: pass the call's context, or `context.WithoutCancel` of it, or call them from another goroutine. `PahoTransport` and `mqtt5.Transport` call neither.
- **`edge`: a configured `RetryPolicy` that gives no answer stops the walk; the default policy no longer decides in its place.** When `RetryPolicy.ShouldRetry` does not return within `DecisionTimeout`, panics, calls `runtime.Goexit`, or is not asked because `sparkplugb.MaxAbandonedDecisions` earlier calls still run, the walk to another server makes no further attempt and the node stays `Disconnected`. `Node.WalkErr` says why: an error that matches `ErrRetryPolicyFailed` and one of `ErrRetryPolicyTimeout`, `ErrRetryPolicyPanicked`, `ErrRetryPolicyExited`, `ErrRetryPolicyNotAsked`. A call abandoned at `DecisionTimeout` stays counted in `RetryDecisionsRunning`, and holds its place among `MaxAbandonedDecisions`, until it returns; its answer is then ignored and counted (`RetryDecisionsLate`). Panics and `runtime.Goexit` are counted (`RetryDecisionsFailed`). `sparkplugb.ExponentialBackoff{}` decides only when no `RetryPolicy` is configured, as before. Before, `ExponentialBackoff{}` decided for a call that did not answer in time or was not asked, so the walk could connect again without the configured policy's answer; a panic or `runtime.Goexit` ended the walk, with no reason the program could read. Who notices: a program with a `RetryPolicy` that takes longer than `DecisionTimeout` or fails, and that relied on the walk going on: the node now stays `Disconnected` until the program calls `Connect`. Migration: answer within `DecisionTimeout`, and handle the policy's own failures in `ShouldRetry`: a policy that wants retries when its own evaluation fails (a lookup that times out, an error) catches that and returns its answer, for example `return true, 30 * time.Second`. Read `WalkErr` after `OnState` reports `Disconnected`, and call `Connect` when the program decides to. The library provides no option that turns a failed evaluation into a retry.

### Added

- `sparkplugb.DeliveryStats`: `CallbacksAbandoned`, `CallbacksLeftRunning`; `RetryDecisionsLate`, `RetryDecisionsFailed`.
- `sparkplugb.MaxDecisionTimeout`, `sparkplugb.ErrInvalidConfig`.
- `edge`: `Node.WalkErr`; `ErrRetryDeclined`, `ErrRetryPolicyFailed`, `ErrRetryPolicyTimeout`, `ErrRetryPolicyPanicked`, `ErrRetryPolicyExited`, `ErrRetryPolicyNotAsked`.

### Changed

- `edge`: a walk to another server that `Close` or `Disconnect` ends while it waits for the `RetryPolicy` returns without calling the application's code. Before, it logged `walk giving up` on its way out, and `Close` counted the walk as left running whenever it was in that `Logger` call: `CallbacksAbandoned` then depended on timing.
- `internal/routine`, `internal/deliver`, `internal/generation` no longer read the goroutine's identifier from the header of its stack. The delivery worker calls the application's code through `internal/appframe.Call`, which the compiler does not inline (pinned by `TestCallNotInlined`); `appframe.On` is the module's one reader of a stack, and reads frames only. A callback it does not recognise (one that calls `Close` through a goroutine of its own) is waited for within `MaxCloseDrain` and counted.

### Documentation

- docs/upgrading.md: "To v0.15.0".
- The doc comment of `edge.Config.PrimaryHostID` and LIMITATIONS.md (Connection lifecycle): the edge node relies on the primary host's STATE being retained.
- API.md (Lifecycle, decisions, `RetryPolicy.ShouldRetry`), ARCHITECTURE.md (connection generations, goroutines), OBSERVABILITY.md, ERRORS.md (`ErrInvalidConfig`, the edge walk's errors), SECURITY.md (resource limits), README.md (`RetryPolicy`), the doc comments of `DeliveryStats`, `Close` and `Config.DecisionTimeout` of the three runtimes and of `edge.Config.RetryPolicy`.
- TESTING.md: the C1, C4, C5, C6, C10 and C11 rows; the lifecycle matrix has a `mqtt5.Transport` column.

### Tests

- `TestReviewQ12_NoGoroutineIdentity` (module): no non-test file reads a goroutine's identifier or parses a stack header; it fails on v0.14.0 (9 sites). `TestOneStackReader`: only `internal/appframe` reads a stack.
- `TestReviewQ12_CloseAccountsForTheCallbackItLeft` (edge, host, app): `Close` leaves `OnState` running and `DeliveryStats` shows `CallbacksLeftRunning` 1 and `CallbacksAbandoned` 1 while it runs, 0 and 1 once it returned; it fails on v0.14.0 (the fields are read by name: none there).
- `TestDecisionTimeoutBound` (edge, host, app): it fails on v0.14.0 (`New` takes 24 h).
- C1, C5, C6, C10 (edge, with `testing/synctest`): `TestRetryPolicyBounded`: a policy that does not answer within `DecisionTimeout` stops the walk after one attempt, `WalkErr` matches `ErrRetryPolicyTimeout`, the call stays in `RetryDecisionsRunning` until it returns, and its late answer, a retry, makes no attempt and is counted in `RetryDecisionsLate`; it fails on v0.14.0 (the default policy decides: more attempts). `TestRetryPolicyNotAskedStopsTheWalk`: with `MaxAbandonedDecisions` calls running, the next walk does not ask the policy and stops after one attempt (`ErrRetryPolicyNotAsked`); once they return their places are free and it is asked again; it fails on v0.14.0 (the default decides). `TestRetryPolicyExits`: a panic or `runtime.Goexit` ends the walk, with `RetryDecisionsFailed` and `WalkErr`; it fails on v0.14.0 (no reason). `TestNoRetryPolicyUsesTheDefault`: without a configured policy `ExponentialBackoff{}` decides, as before, and `WalkErr` matches `ErrRetryDeclined`; it fails on v0.14.0 on `WalkErr` only. `TestRetryPolicyAnswerIsFollowed`: a configured policy that answers in time decides the waits and the end of the walk, as before. `TestCloseEndsTheWalkWithoutApplicationCode` (C11): `Close` during a held policy leaves exactly the policy's call running; it fails on v0.14.0 and on earlier heads of this change (the walk logs after `Close`), every run.
- `TestRetainedStateBeforeTheWalkSubscribes` (edge): an online STATE of the primary host published, retained, after the walk's connection waits for it but before it subscribes is delivered with the subscription, and the node goes online. `TestPrimaryHostGoesOffline` waits for the end of the walk before it sends the online STATE: its transport does not retain, so a STATE sent before the walk subscribes reached only the connection before. `TestDecideLateCountsOnlyAbandoned` (`internal/deliver`).
- C4: `TestCloseFromCallbackThroughAnotherGoroutine`, `TestCloseFromAnotherNodesCallback`, `TestCloseFromTheTransportOnTheWalk` (edge); `TestCloseFromCallbackDoesNotWaitForItself` checks the account too. `TestOn`, `TestCallNotInlined` (`internal/appframe`, with and without inlining); `TestWaitFromTheApplicationCodeOfARun`, `TestWaitFromTheContextOfARun`, `TestAccount` (`internal/routine`, which no longer has `TestGoroutineID`); `TestWaitBeforeOwnWork` (`internal/generation`, replaces `TestWaitBeforeOwnGoroutine`).

---

## v0.14.0

**Date:** 2026-12-05
**Previous release:** v0.13.0

An edge node's `RetryPolicy.ShouldRetry` is a decision with a bound the library owns: it runs on a goroutine of its own, waited for within `DecisionTimeout`, and one that does not answer in time is abandoned, counted, and the default policy decides for it. A minor release: where the policy runs, and what the walk does when it does not answer, change ([docs/upgrading.md](docs/upgrading.md)). Use mqtt5/v0.4.0 or later with the MQTT 5 transport.

Consumers: sparkplugbctl and sparkplugb-interop (`own/go-sparkplugb`) require v0.13.0 and set no `RetryPolicy` (the default, `ExponentialBackoff{}`, which returns at once): the change makes no difference to them; each takes the release in a pull request of its own. This repository's `interop` module uses the working tree. The `mqtt5` module needs nothing of this release.

### Breaking

- **`edge`: `RetryPolicy.ShouldRetry` runs on a goroutine of its own, waited for within `Config.DecisionTimeout`** (2 s by default). One that has not returned by then goes on unwaited for, counted (`DeliveryStats().RetryDecisionsAbandoned`, `RetryDecisionsRunning`), logged at warn level, and `sparkplugb.ExponentialBackoff{}` decides for that attempt; while `sparkplugb.MaxAbandonedDecisions` of them run, the next is not asked and the default decides (`RetryDecisionsNotAsked`). Before, the walk to another server called it on its own goroutine and waited for it without bound. Who notices: a policy that takes longer than `DecisionTimeout`, for example one that waits for an operator or a remote service before it answers. Migration: return at once with the wait, and let the walk wait (`return true, 30 * time.Second`), or raise `DecisionTimeout`. No option brings back the unbounded wait: it would put a wait without bound on the walk.
- **`edge`: a `RetryPolicy` that calls `runtime.Goexit` is logged**, as one that panics is, and ends the walk as before.

### Added

- `sparkplugb.DeliveryStats`: `RetryDecisionsAbandoned`, `RetryDecisionsRunning`, `RetryDecisionsNotAsked`.

### Documentation

- docs/upgrading.md: "To v0.14.0".
- API.md ("Callbacks": `RetryPolicy.ShouldRetry`), OBSERVABILITY.md, SECURITY.md (resource limits), the doc comments of `edge.Config.RetryPolicy` and `DecisionTimeout`.
- TESTING.md: the C1, C5, C6, C10 and C11 rows.

### Tests

- C1, C5, C6: `TestRetryPolicyBounded` (edge): a policy that does not return is abandoned at `DecisionTimeout` and counted, the default policy decides, and once `MaxAbandonedDecisions` run the next is not asked; it fails on v0.13.0 (the walk waits for the first call).
- C11: `TestConnectWhileRetryPolicyBlocks` (edge): `Connect` and `Close` do not wait for a policy that blocks.
- C10: `TestRetryPolicyExits` (edge): a policy that panics or calls `runtime.Goexit` ends the walk, logged.

---

## v0.13.0

**Date:** 2026-12-05
**Previous release:** v0.12.0

No application code runs on the transport's goroutine any more, and every queue between the transport and the application is bounded by payload bytes as well as by count. The decisions (`AuthorizeCommand`, `AuthorizeNode`, `SessionChecksFor`) and the transport's resolver of the publisher are asked in bounded lanes of the runtime, within the decision's deadline and budget, so a slow decision or resolver holds back only the messages of its own edge node. The runtimes bound their waits for a transport call another goroutine made, and `PahoTransport` waits for its TLS callbacks within `ConnectTimeout`. A minor release: the goroutine of the decisions and of the resolver, the order of messages across edge nodes, and what is dropped change ([docs/upgrading.md](docs/upgrading.md)). Use mqtt5/v0.3.0 or later with it. The policy pin stays at 1.7.

Consumers: sparkplugbctl, sparkplugb-interop and this repository's `mqtt5` and `interop` modules (v0.10.0) do not yet require it; each takes the release in a pull request of its own.

### Breaking

- **`edge`, `host`, `app`: a message that needs a decision is decided off the transport's goroutine, in a lane.** The edge node has one command lane for its commands when `AuthorizeCommand` is set; `host` and `app` have a lane per edge node with a message waiting for `AuthorizeNode` or `SessionChecksFor`, and the later messages of that edge node wait behind it, in order. The messages of other edge nodes, and the edge node's STATE of its primary host, are applied as they arrive: callbacks and facts of different edge nodes can come in another order than their messages arrived in. Before, every message waited for the decision on the transport's goroutine.
- **`edge`, `host`, `app`: the lanes are bounded** by `sparkplugb.MaxDecisionLanes`, `MaxQueuedForDecision` and `MaxQueuedForDecisionBytes`; a message that finds no room is refused unasked with `ErrDecisionBusy` (an NBIRTH that needs only `SessionChecksFor` gets the default checks).
- **`edge`, `host`, `app`: the transport's resolver (`mqtt.ResolveFunc`) is called within the decision**, on the decision's goroutine, within `DecisionTimeout` and `MaxAbandonedDecisions`, possibly after the transport's handler returned; one that does not return in time refuses the decision, one that calls `runtime.Goexit` refuses it with `ErrCallbackExited` and the connection goes on. A report without a decision resolves on the delivery worker. Before, the resolver ran on the transport's goroutine and a `Goexit` there ended the connection.
- **`host`, `app`: `SessionChecksFor` is asked once per NBIRTH**, in the lane, before the NBIRTH is applied.
- **`edge`, `host`, `app`: the delivery worker's queue is bounded by payload bytes** (`sparkplugb.MaxQueuedNotificationBytes`, 16 MiB) as well as by `MaxQueuedNotifications`; what is beyond is dropped and counted as for the count. A message larger on its own is still delivered when nothing is queued.
- **`edge`, `host`: a wait for a transport call another goroutine made is bounded.** The edge node's `Disconnect` and `Close` wait for the publishes on their way to the transport within their `ctx` and `sparkplugb.MaxTransportWait`; a publish waits for the one before it within its `ctx`; the host's `Connect` and `Disconnect` wait for its STATE likewise. A wait given up is counted. Before, they waited without bound for a transport that did not return when its context ended.
- **`mqtt`: `PahoTransport` uses a copy of `TLSConfig`** whose `VerifyPeerCertificate`, `VerifyConnection`, `GetClientCertificate` and `EncryptedClientHelloRejectionVerify` run on a goroutine of their own, on copies of what the handshake gives them, waited for within `ConnectTimeout` and `Connect`'s `ctx`; at most `mqtt.MaxAbandonedTLSCallbacks` run past that, after which the next fails at once.

### Added

- `sparkplugb.MaxDecisionLanes`, `MaxQueuedForDecision`, `MaxQueuedForDecisionBytes`, `MaxQueuedNotificationBytes`, `MaxTransportWait`.
- `sparkplugb.DeliveryStats.TransportWaitsAbandoned`.
- `mqtt.MaxAbandonedTLSCallbacks`, `mqtt.PahoStats` and `PahoTransport.Stats`.

### Documentation

- docs/upgrading.md: "To v0.13.0".
- API.md ("Callbacks", the lanes, the resolver's contract, the transport's context, `PahoTransport`'s TLS), ARCHITECTURE.md ("Goroutines"), OBSERVABILITY.md, LIMITATIONS.md, SECURITY.md (where a decision runs, its time, the resource limits), ERRORS.md, INTEROPERABILITY.md, and the doc comments of `CommandAuthorizer`, `NodeAuthorizer`, `DecisionTimeout` and `mqtt.ResolveFunc`.
- TESTING.md: the C1, C5, C6 and C11 rows and the decision rows with the new tests.

### Tests

- C1: `TestDecisionHoldsOnlyItsEdgeNode` (host, app), `TestCommandDecisionOffTheTransport`, `TestHostStateOffTheTransport` (edge): a decision that blocks holds no message of another edge node, and not the edge node's STATE. They fail on v0.12.0.
- C6: `TestResolverWithinTheDecision` (host, app), `TestCommandResolverWithinTheDecision` (edge): a resolver that blocks has its decision refused at `DecisionTimeout`. `TestSessionChecksForOncePerBirth` (host, app).
- C5: `TestDecisionLanesBound`, `TestSessionChecksLanesBound` (host, app), `TestCommandLaneBound`, `TestCommandLaneBytesBound` (edge); `TestDeliveryBytesBound` (host, app), `TestCommandBytesBound` (edge), `TestWorkerByteBound` (`internal/deliver`).
- C11: `TestDisconnectBoundsItsWaitForAPublish`, `TestPublishWaitsForTheSequenceWithinItsContext`, `TestCloseWithStalledRebirth` (edge), `TestDisconnectBoundsItsWaitForTheStateBirth`, `TestConnectWaitsForTheStateLockWithinItsContext` (host), against a fake transport that ignores its context; `TestPublishWaitsForTheSequenceWithinItsContext` covers every publish and `Rebirth`; `TestLock` (`internal/lock`).
- C7: `TestLaneOfAnEndedConnection` (host, app): the messages waiting in a lane when their connection ends are dropped and counted.
- `mqtt`: `TestConnectWithHungTLSCallback` against a TLS listener on loopback, `TestTLSConfigCallbacks`, `TestTLSCallbackBudget`.
- C10: `TestCommandPublisherResolverExits` (edge), `TestNodePublisherResolverFails` (host, app): a resolver's `Goexit` refuses its decision and the connection goes on. `TestDisconnectOfStaleConnection` (edge, host, app) replaces `TestCallbackExitedOnStaleConnection`.

---

## v0.12.0

**Date:** 2026-12-04
**Previous release:** v0.11.0

`Close` of every runtime no longer runs application code on its caller's goroutine, and no callback runs once `Close` has returned. The callbacks that closing makes go to the delivery worker, which `Close` lets call what is queued for a bounded time (`sparkplugb.MaxCloseDrain`, 1 s) before it drops the rest, counted. A minor release: the goroutine of the callbacks of `Close`, and what `Close` delivers and drops, change ([docs/upgrading.md](docs/upgrading.md)). TESTING.md now has the full C1 to C12 matrix of otfabric/engineering `standards/concurrency.md`. The policy pin stays at 1.7.

Consumers: sparkplugbctl (v0.10.1), sparkplugb-interop (v0.10.0) and this repository's `mqtt5` and `interop` modules (v0.10.0) do not yet require v0.11.0 or later. None of them calls a runtime's `Close` from a callback or relies on a callback running on `Close`'s caller: sparkplugbctl's `app` command calls `Close` and then writes to stderr, and its `Logger` writes to stderr, which the delivery worker reaches within `MaxCloseDrain`. Each takes the release in a pull request of its own.

### Breaking

- **`edge`, `host`, `app`: `Close` calls no callback on its caller's goroutine.** `OnState` and `Metrics.OnStateChange` with `Disconnected` and `Closed`, `Metrics.OnPublish` of the edge node's NDEATH, the facts for `OnNodeEvent` and the `Logger`'s entries that closing makes are queued for the delivery worker, behind what was queued before. `Close` waits for the worker for up to `sparkplugb.MaxCloseDrain`, within its `ctx`; a callback still running then is left running, counted as abandoned and logged at warn level (`close: N goroutines left running in application code`). Before, `Close` called them on its caller's goroutine and did not return while one blocked.
- **`edge`, `host`, `app`: `Close` lets the delivery worker call what is queued for it before dropping it.** The callbacks, facts and log entries queued when `Close` is called are delivered, in order, until `MaxCloseDrain` has passed; what is left then is dropped and counted (`DeliveryStats().NotificationsDropped`, `DeliveryStats().LogEntriesDropped`, `NodeEventsDropped()`). Before, `Close` dropped the queued callbacks at once and wrote the queued log entries on its caller's goroutine.
- **`edge`, `host`, `app`: once `Close` has returned, no goroutine of the runtime or of the transport calls a callback**, except one left running. A message the transport was handling when `Close` was called, a decision that returns late and a lost connection reported late have their callbacks, reports (`OnCommand`, `OnHostState`), facts and log entries dropped and counted. Before, they were called on the goroutine that reached them, the transport's included.
- **`edge`, `host`, `app`: a decision whose connection or runtime has already ended is refused without being asked**, with the context's error. Before, it was asked and then refused.
- **`edge`, `host`, `app`: a `Close` called from a callback on the delivery worker does not wait for the worker**, which is running that callback; it returns once the runtime's own work has ended.

### Added

- `sparkplugb.MaxCloseDrain`: how long `Close` waits for the delivery worker.

### Documentation

- docs/upgrading.md: "To v0.12.0".
- API.md ("Lifecycle", "Callbacks"), ARCHITECTURE.md ("Goroutines"), OBSERVABILITY.md (the counters after `Close`), the doc comments of `Close` in the three runtimes and of `DeliveryStats`: the bounded drain of `Close`.
- TESTING.md: the full C1 to C12 matrix, with C3 (a callback calls another API), C4 (a callback calls `Close`) and C8 (an observer blocks during a state change), each row with its tests.

### Tests

- C11: `TestCloseBoundsItsCallbacks` (edge, host, app): `OnState`, `Metrics.OnStateChange` and, edge, `Metrics.OnPublish` of the NDEATH blocked during `Close`: `Close` returns after `MaxCloseDrain`, the callback counted as abandoned, and once it returns no goroutine of the runtime remains. On v0.11.0 `Close` does not return.
- C11: `TestCloseDrains` (edge, host, app): callbacks queued behind a slow one are delivered by `Close`, in order, followed by the transitions of `Close`, nothing dropped. On v0.11.0 they are dropped.
- C7, C11: `TestNoCallbackOnTransportAfterClose` (edge, host, app): a message the transport is handling when `Close` is called calls nothing once `Close` has returned; what it would have delivered is counted. On v0.11.0 its callback runs on the transport's goroutine.
- C4: `TestCloseFromCallbackDoesNotWaitForItself` (edge, host, app): `Close` from a callback on the delivery worker returns at once.
- `internal/deliver`: `TestWorkerSettle`; `TestLoggerAfterStop` replaces `TestLoggerFlushWhileWriting`. `TestCommandAfterSessionEnd` (edge) and `TestAuthorizeNodeLate` (host, app) count what arrives after `Close`.

---

## v0.11.0

**Date:** 2026-12-04
**Previous release:** v0.10.2

Policy 1.8 (CONC-R01, CONC-R02): the edge node stores its `bdSeq` outside its lock, fenced and within `Connect`'s context; `Close` of every runtime no longer waits for application code and returns at its context; and the application's code no longer runs on the transport's goroutine: the callbacks go to one bounded, ordered delivery worker per runtime, and the decisions run with a deadline and a budget across connections. A callback that blocks no longer stops Paho's keep-alive. A minor release: `Close`, the `BdSeqStore`, the goroutine and timing of every callback and the decisions change behaviour ([docs/upgrading.md](docs/upgrading.md)).

Policy 1.8 status of this release, by the findings of the gap assessment (otfabric/engineering `audit/reviews/policy-1.8/go-sparkplugb.md`):

- **Closed:** SPB-1 (the `BdSeqStore` under the node's lock: fenced persistence); SPB-2 (the callbacks on Paho's router: protocol processing stays on the transport's goroutine, the callbacks go to the delivery worker with a counted overflow, the decisions run with a deadline); SPB-3 (the bound on `Close`: application code on the runtime's goroutines is accounted, and abandoned, counted; and the notifications of the runtime's goroutines, `OnState`, `Metrics.OnConnect`, `Metrics.OnPublish`, `OnNodeEvent` and the `Logger`, go through the delivery worker. The walk still asks its `RetryPolicy` and the edge node its `BdSeqStore` on a goroutine of its own, whose answer it needs: both are accounted by `Close`, C11); SPB-4 (the `Logger` on the router: its entries are written by the delivery worker; the part that logs under locks was closed in v0.10.2); SPB-6 (the facts waiting for `OnNodeEvent`, bounded with a counted drop); SPB-7 (abandoned decisions are counted by a budget of the runtime that outlives its connections; callbacks are no longer abandoned on the router); SPB-5 was closed in v0.10.2.
- **Mitigated:** none.
- **Open:** SPB-8 (an application's `mqtt.Transport` publishes under the edge node's locks), SPB-9 (an uncounted Paho connect goroutine per hung TLS callback) and SPB-10 (the callback documentation and TESTING.md against requirement 9 of the policy; this release adds C rows to TESTING.md and does not close it). The transport's resolver (`mqtt.ResolveFunc`) and the `mqtt5` transport's own `OnMessage` still run on the transport's goroutine: they are the transport's, not the runtime's. The policy pin stays at 1.7.

### Breaking

- **`host`, `app`: the facts that wait for `OnNodeEvent` are bounded at `MaxQueuedNodeEvents` (1024).** While `OnNodeEvent` does not return, the facts found meanwhile are queued up to the bound; a fact beyond it is not delivered and is counted by `NodeEventsDropped()`. Before, they were all kept until `OnNodeEvent` returned.
- **`edge`, `host`, `app`: `Close` no longer waits for application code that a goroutine of the runtime runs.** Those are `OnState`, `Metrics.OnConnect` and the `RetryPolicy` during a walk, `Metrics.OnPublish` during a rebirth an NCMD asked for, a `BdSeqStore` call, and `OnNodeEvent` and the `Logger` on the rebirth requests and timers of `host` and `app`. `Close` waits for the runtime's own work on those goroutines and returns once each has ended or is in such a call; one in such a call is left running, counted and logged at warn level (`close: N goroutines left running in application code`), sends and connects nothing once the call returns, and ends. Before, `Close` waited for it without bound: a metrics sink that blocked during a rebirth kept `Close` from returning. This also covers a callback that calls `Close` through another goroutine.
- **`edge`, `host`, `app`: `Close` returns when its `ctx` ends**, with an error that wraps the `ctx`'s, abandoning what is left of the runtime's own work; before, it did not look at `ctx` for that wait.
- **`edge`: the `BdSeqStore` is called on a goroutine of the node, with none of its locks held, one call at a time, within `Connect`'s `ctx` and until `Close`.** Before, it was called on the caller of `Connect` with the node's lock held: a store on a slow file system froze `State`, every publish, every arriving command and `Close`, and a store that called the node deadlocked `Connect`. A call that has not returned when `Connect` gives up has an unknown outcome: `Connect` returns `ErrBdSeqUncertain` and sends nothing. The next `Connect` waits for that call within its own `ctx` and returns `ErrBdSeqUncertain` while it runs, so the store is never called beside a write that may still land; once it has ended, `Connect` loads the store again and stores the next value from what it holds. The `bdSeq` of an attempt goes into the will and the NBIRTH only once its `Store` returned nil.
- **`edge`: a `BdSeqStore` that ends its goroutine with `runtime.Goexit` fails `Connect`** with an error that matches `sparkplugb.ErrCallbackExited`; before, it ended the goroutine that called `Connect`.
- **`edge`, `host`, `app`: the application's code runs on one delivery worker per runtime, not on the transport's goroutine** (SPB-2). The callbacks of `Config` (`OnNodeCmd`, `OnDeviceCmd`, `OnNodeData` and the other message callbacks, `OnCommand`, `OnHostState`, `OnNodeEvent`, and `OnState` for the transitions a lost connection, a STATE or a walk makes), of `Metrics` and the `Logger` are queued, in order, and called one at a time on a goroutine of the runtime. The transport's goroutine decodes, checks and applies each message, makes the edge node's rebirth and the host's rebirth requests, and goes on: a callback that blocks holds the callbacks after it, not the connection, and with `PahoTransport` the keep-alive goes on and the broker no longer publishes the runtime's will. A callback sees the runtime as it is when it runs, which can be after later messages. Before, a callback that blocked on Paho's router held every message of the connection, and long enough, the connection itself.
- **`edge`, `host`, `app`: at most `MaxQueuedNotifications` (1024) callbacks wait for the delivery worker.** Beyond it, the callback is not called and is counted (`DeliveryStats().NotificationsDropped`): `host` and `app` request a rebirth of the edge node (`sparkplugb.RebirthDeliveryOverflow`), whose NBIRTH gives the application its state again; an edge node reports the command `CommandDropped` (its rebirth, if it asked for one, is still made). `Close` drops the callbacks it finds waiting, counted, and does not wait for the one under way. The `Logger`'s entries wait in a queue of `MaxQueuedLogEntries` (`LogEntriesDropped`).
- **`edge`, `host`, `app`: a decision has a deadline** (SPB-2, SPB-7). `edge.Config.AuthorizeCommand` and the `AuthorizeNode` and `SessionChecksFor` of `host` and `app` run on a goroutine of their own, waited for up to `Config.DecisionTimeout` (`sparkplugb.DefaultDecisionTimeout`, 2 s, when zero). One that has not returned by then has refused (`CommandDecisionEnded`, `EventNodeDecisionEnded`, with `context.DeadlineExceeded`; `SessionChecksFor`: the default checks), its context ended. While `MaxAbandonedDecisions` (4) of them still run, over all connections of the runtime, the next is refused without being asked, at once (`ErrDecisionBusy`). Before, a decision was waited for without bound, on the router.
- **`edge`, `host`, `app`: a callback or decision that calls `runtime.Goexit` no longer ends the connection.** It ends a goroutine of the runtime's; the callbacks after it are called on a new one, a handler is reported `CommandHandlerFailed` and a decision has refused, both with `ErrCallbackExited`. Only a `Goexit` in the transport's resolver (`mqtt.ResolveFunc`) still ends the connection.
- **`edge`, `host`, `app`: one more allocation for a message whose handler is set** (the handoff to the delivery worker: NCMD 11, NDATA 31; unchanged with none set).

### Added

- `host.MaxQueuedNodeEvents`, `app.MaxQueuedNodeEvents`, and `NodeEventsDropped()` on `host.App` and `app.Application`: the facts waiting for `OnNodeEvent` are bounded, and those beyond the bound counted.
- `edge.BdSeqStoreContext`: a `BdSeqStore` whose `LoadBdSeq` and `StoreBdSeq` take a context that ends with `Connect`'s and with `Close`.
- `edge.ConditionalBdSeqStore`: `StoreBdSeqIf(ctx, old, bdSeq)` writes only if the store holds the value loaded.
- `edge.ErrBdSeqUncertain` and `edge.ErrBdSeqChanged` ([ERRORS.md](ERRORS.md)).
- `Config.DecisionTimeout` in `edge`, `host` and `app`; `sparkplugb.DefaultDecisionTimeout`, `sparkplugb.MaxAbandonedDecisions` and `sparkplugb.ErrDecisionBusy` ([ERRORS.md](ERRORS.md)).
- `sparkplugb.MaxQueuedNotifications`, `sparkplugb.MaxQueuedLogEntries`, `sparkplugb.DeliveryStats`, and `DeliveryStats()` on `edge.Node`, `host.App` and `app.Application`: the counters of the delivery worker and the decisions.
- `sparkplugb.RebirthDeliveryOverflow`, the reason of a rebirth request after a dropped callback; `edge.CommandDropped`, the outcome of a command whose handler was not called.

### Documentation

- docs/upgrading.md (new): what to do for each breaking change.
- TESTING.md: the rows of policy 1.8 that this release adds: C9 and C11, and the store in C2.
- API.md ("Lifecycle", "Callbacks"), ARCHITECTURE.md ("Goroutines"), ERRORS.md, OBSERVABILITY.md, LIMITATIONS.md, and the doc comments of `edge.BdSeqStore` and of `Close` in the three runtimes: the bound on `Close`, the fenced `bdSeq` store, and the new errors.
- API.md ("Callbacks": the goroutine of each callback, the delivery worker, the decisions and their deadline, `runtime.Goexit`), ARCHITECTURE.md ("Goroutines"), LIMITATIONS.md, OBSERVABILITY.md (`DeliveryStats`, `CommandDropped`, the goroutine of the facts and reports), ERRORS.md (`ErrDecisionBusy`, `ErrDecisionEnded`, `ErrCallbackExited`) and the doc comments of the callbacks: the delivery worker (SPB-2). The keep-alive consequence that v0.10.2 documented no longer holds for the runtime's callbacks.
- TESTING.md: the rows C1, C5, C6, C7, C8, C10, C11 and C12 for the delivery worker and the decisions; L11 and L12.

### Tests

- `edge` (C9): `TestBdSeqStoreUncertain` runs a `Store` that hangs after it wrote and one that hangs without writing: `Connect` with a deadline returns `ErrBdSeqUncertain` and the transport is not connected; a second `Connect` is refused while the call runs, with no second call of the store; once the call has ended, the will and the NBIRTH carry the value after what the store holds. `TestBdSeqLoadLate` (a `Load` that returns after the deadline), `TestBdSeqStoreEnds` (panic and `runtime.Goexit`: `Connect` fails, the next one goes on from the stored value), `TestBdSeqConditionalStore`, `TestBdSeqStoreContext`. With the fence taken out, `TestBdSeqStoreUncertain` fails.
- `edge` (C2): `TestBdSeqStoreCallsNode`, a store that calls `State`, `BdSeq` and `Connect` (`ErrAlreadyConnected`).
- `edge`: `TestConnectEndedDuringStore` (a `Disconnect` during `Load` or `Store`: no `Store` after the `Load`, nothing to the transport), `TestConnectEndedWhileWaitingForTransport` (a `Disconnect` while `Connect` waits for the previous connection: the transport is not connected), `TestCloseWhileConnectWaitsForStore` (`ErrClosed`, the store not called again), `TestOwnedGoroutinesLogAsApplicationCode` (the entries of a failed rebirth and of a walk its `RetryPolicy` ends).
- C11, a callback blocked when `Close` is called: `Close` returns, the goroutine is counted as abandoned, and once the callback returns nothing more is sent and no goroutine remains. `edge`: `TestCloseWithBlockedStore`, `TestCloseWithBlockedOnPublish` (a rebirth an NCMD asked for), `TestCloseWithBlockedWalkCallbacks` (`OnState`, `Metrics.OnConnect`, `RetryPolicy`). `host`, `app`: `TestCloseWithBlockedCallback` (`OnNodeEvent` in a rebirth request, the `Logger` in the wait for a session and, `host`, for a reorder). `TestCloseContext` in all three; `internal/routine`: `TestWaitAbandonsApplicationCode`, `TestWaitContext`. With `Close` waiting for application code, each of them deadlocks.
- `host`, `app` (C5): `TestNodeEventQueueBound`: with `OnNodeEvent` blocked, `MaxQueuedNodeEvents` facts wait and the next ten are counted by `NodeEventsDropped()`; the waiting ones are delivered once it returns.
- `edge`: `TestBdSeqStoreThatEndsItsGoroutine` checks that `Connect` returns `ErrCallbackExited`.
- C1, a callback that blocks (SPB-2): `TestBlockedHandlerHoldsNoCommand` (edge: the next command is decided and its rebirth made), `TestBlockedCallbackHoldsNoMessage` (host, app: the next messages are applied); over `PahoTransport`, `TestE2E_edgeBlockedHandlerHoldsNoDelivery` and `TestE2E_hostBlockedCallbackHoldsNoDelivery`, the scenario of the gap assessment's probe; `TestSlowCommandHandler`, `TestHostSlowCallback` and `TestApplicationSlowCallback` (L11) now check that the next message is delivered while the callback blocks. On v0.10.2 each of them fails.
- C5: `TestCommandDropped` (edge: `CommandDropped`, in order, counted), `TestDeliveryOverflowAsksRebirth` (host, app: one rebirth request with `RebirthDeliveryOverflow`), `TestLogEntriesDropped` (all three: a `Logger` that blocks, its entries beyond `MaxQueuedLogEntries` counted).
- C6, C8, SPB-7: `TestCommandDecisionDeadline` (edge), `TestDecisionDeadline` and `TestSessionChecksForDeadline` (host, app): the transport's goroutine waits `DecisionTimeout` only; with `MaxAbandonedDecisions` running, over a reconnect, the next is refused at once with `ErrDecisionBusy`; once they return, decisions are asked again.
- C10: `TestHandlerGoexit` (edge), `TestHandlerGoexitKeepsConnection` (host, app), `TestE2E_edgeGoexitKeepsConnection` (over Paho), `TestWalkOnStateGoexit`, and the `Goexit` cases of `TestAuthorizeCommandFailures` and `TestAuthorizeNodeFailures`: the connection goes on. `TestWillTerminationPaths`, `TestWillBeforeBirth` and `TestWalkTransportGoexit` end the connection from the transport's resolver or the transport itself.
- C11: `TestCloseWithBlockedHandler` (edge), `TestCloseWithBlockedDelivery` (host, app): `Close` returns while a callback blocks the worker; the callbacks behind it are dropped and counted, the blocked one counted as abandoned until it returns.
- C12: `TestCommandPathAllocsUnset` and `TestDataPathAllocsUnset` hold the counts of v0.8.0 with no handler set, and one more with a handler.
- `internal/deliver`: `TestWorkerOrder`, `TestWorkerBound`, `TestWorkerKeep`, `TestWorkerGoexit`, `TestWorkerStop` (a stopped worker and its abandoned callback, told apart from a leaked worker), `TestDecide`, `TestDecideReturnAtDeadline`, `TestDecideBudget`, `TestLogger`, `TestLoggerFlushWhileWriting`. The test packages of `edge`, `host` and `app` close the runtimes their tests left connected before `goleak`'s check, so a worker a disconnected or closed runtime kept is reported.
- `edge`: `TestCloseDuringWalk` and `TestCloseEndsTheRebirth` check that the walk's and the rebirth's own work has ended when `Close` returns, and that they end once their callbacks return; `host`, `app`: `TestHostCloseEndsRebirthRequests` and its twin count the goroutines once the abandoned `Logger` call has returned. Before, they required `Close` to wait for those callbacks.

---

## v0.10.2

**Date:** 2026-12-04
**Previous release:** v0.10.1

Policy 1.8 (CONC-R01, CONC-R02), first part: no runtime calls the `Logger` with one of its locks held any more, and the host and the application drop the messages a transport delivers after their connection ended. Nothing in the API changes.

Policy 1.8 status of this release, by the findings of the gap assessment (otfabric/engineering `audit/reviews/policy-1.8/go-sparkplugb.md`):

- **Closed:** SPB-4, the part that logs under locks (`edge.Node.mu`, `host.App.mu` and `stateMu`, `app.Application.mu`); SPB-5.
- **Open:** SPB-4, the part on Paho's router goroutine, which moves with SPB-2; SPB-1 and SPB-3 (the next minor release); SPB-2, SPB-6, SPB-7, SPB-8, SPB-9 and SPB-10. The policy pin stays at 1.7.

### Fixed

- **`edge`, `host`, `app`: the `Logger` is called with none of the runtime's locks held.** A state transition is logged where it is delivered, after `OnState` and `Metrics.OnStateChange`, and a lost connection after the transition. The other entries that `host` and `app` made with their lock held (a seq gap, a rebirth request or one not made, a held message dropped, a message dropped by a session check) are kept and written by the same goroutine once it has released the lock. Before, a `Logger` that blocked froze `State`, `Close` and message handling; one that called the runtime deadlocked; and one that ended its goroutine with `runtime.Goexit`, as a test logger calling `t.FailNow` does, left the lock held for good. The entries and their levels are unchanged; a transition's entry now comes after its `OnState` call.
- **`host`, `app`: a message that the transport delivers after its connection ended is dropped.** This covers `Disconnect`, `Close` and a lost connection; a connection that a later one replaced was already covered. Before, `PahoTransport` could deliver, after `Close` returned, the messages it had queued behind a slow callback, and the runtime applied them: `OnNodeBirth` and `OnNodeData` were called and `GetNode` returned the node. Now they change no state and reach neither `Metrics.OnMessage` nor a callback, as the edge node already does with a late command (`CommandIgnored`). The drops are counted inside the runtime; no counter is exported.

### Documentation

- API.md ("Callbacks"), OBSERVABILITY.md, LIMITATIONS.md and the doc comment of `sparkplugb.Logger`: the `Logger` runs with no lock held and may call the runtime. The doc comments of `host.App.Close` and `app.Application.Close`: late messages are dropped.
- TESTING.md: the C rows of policy 1.8 that this release covers.

### Tests

- `edge`: `TestLoggerCallsNode` (C2), `TestLoggerGoexitLeavesNoLockHeld` (C10) and `TestBlockedLoggerHoldsNoLock` (C1), for the transitions and the lost connection.
- `host`, `app`: `TestLoggerOutsideLocks` runs every entry that was made under a lock with a `Logger` that blocks in it (C1), calls the runtime (C2) or calls `runtime.Goexit` (C10). In each case the runtime holds none of its locks meanwhile or afterwards, its state is read, and `Close` completes. With the previous code each of the blocking cases fails.
- `host`, `app`: `TestHostDropsMessagesAfterSessionEnd` and `TestApplicationDropsMessagesAfterSessionEnd` (C7) deliver an NBIRTH and an NDATA on the handler of a connection that `Close`, `Disconnect` or its loss ended.
- `host`, `app`: `TestHostUnheldOutOfSequenceNotApplied` and `TestApplicationUnheldOutOfSequenceNotApplied`: an NDATA, DBIRTH, DDATA or DDEATH out of sequence and too large to hold for reordering is not applied.
- `host`, `app`: `TestNodeEvents` waits for both rebirth requests to be reported, not only for both NCMDs to reach the transport; under load it could check the reasons between the two.

---

## v0.10.1

**Date:** 2026-12-02
**Previous release:** v0.10.0

Fixes a data race between `edge.Node.Close` and an operation of the edge node that fails at the same time on another goroutine. Also states, and adds a test that locks in, that the DISCONNECT of an edge node before its NBIRTH carries reason code 0x04 too. Nothing in the API changes.

### Fixed

- **`edge`: an operation that fails because the node is not connected or has no NBIRTH no longer races with `Close`.** This covers `PublishBirth`, `PublishDeviceBirth`, `PublishNodeData`, `PublishDeviceData`, `PublishDeviceDeath`, `Rebirth`, and the rebirth that an NCMD asks for. Each of them released the node's lock and only then read whether the node was closed, to build its error, while `Close` writes that under the lock. The race detector reported it, for example for the rebirth of an NCMD that arrives while the node waits for the primary host and `Close` is called. The error each operation returns is unchanged.

### Documentation

- The DISCONNECT of an edge node over MQTT 5.0 carries reason code 0x04 also before the NBIRTH of the connection, with no NDEATH of the node before it. The broker then publishes the will, whose bdSeq no NBIRTH used. Sparkplug B 3.0.0, 6.4.25, printed page 93, tck-id-payloads-ndeath-will-message-publisher-disconnect-mqtt50, has no exception for it. This was the behaviour of v0.10.0 and does not change.
  - The doc comment of `endConnection` now cites the requirement and page.
  - INTEROPERABILITY.md ("Disconnect and the will"): the page number; the walk publishes an NDEATH only when born; a new row for a failed NBIRTH followed by `Disconnect` or `Close`, where the node publishes an NDEATH because it counts the session from the NBIRTH it handed to the transport.
  - LIMITATIONS.md ("MQTT 5") and docs/CONFORMANCE.md say the same.

### Tests

- `edge`: `TestWillBeforeBirth` ends a connection with no NBIRTH along every path: `Disconnect`; `Close`; `Close` while the node waits for the primary host; a failed NBIRTH; the walk after an offline STATE; a callback that calls `runtime.Goexit`; a `Connect` that fails after the transport connected; an abandoned walk `Connect`; and a lost connection followed by a `Disconnect` of the next connection before its rebirth. It runs each path on a transport with `mqtt.WillDisconnecter` (expects 0x04) and on one without it (expects 0x00).
- `edge`: `TestOperationErrorBeforeClose` runs each of the operations above to its end and then calls `Close`, with only the node's lock ordering the two, so that the race detector reports the race fixed above.
- `mqtt5`: `TestE2E_edgeDisconnectBeforeBirth` runs an edge node that closes before its NBIRTH over the in-process MQTT 5 broker. It checks for a DISCONNECT with 0x04, no NDEATH or NBIRTH from the node, and the will delivered.

---

## v0.10.0

**Date:** 2026-12-01
**Previous release:** v0.9.0

Connection generations: every `Connect` of `edge`, `host` and `app` starts a generation that owns its handlers, goroutines and cleanups, and the next `Connect` takes the transport only once the previous connection has let go of it. A program that connects again as soon as it sees `Disconnected` is no longer disconnected by the end of the previous connection. The decision points are told who published their message, as far as the transport can tell, next to the claimed IDs of the topic (policy 1.7, SEC-R02). Over MQTT 5.0 the edge node disconnects with reason code 0x04, so that the broker publishes its will, through a transport that can. Adds `WaitDisconnected`, the publisher identity and `mqtt.WillDisconnecter`; nothing is removed or changed in the API.

### Breaking

- **`edge`, `host`, `app`: `Connect` waits until the previous connection has let go of the transport,** within its `ctx`: the edge node's NDEATH and the host's STATE death handed to the transport, the transport's `Disconnect` returned, and no publish of the edge node's previous connection still with the transport. `State()` still reports `Disconnected` from the moment a connection starts to end. Before, a `Connect` made then, from another goroutine or from `Metrics.OnPublish` of the NDEATH, opened a connection that the late `Disconnect` of the previous one ended, and the edge node's NDEATH could go out on the new connection. Who notices: a program whose `Connect` follows a `Disconnect`, `Close` path or lost connection on another goroutine; that `Connect` now takes as long as the transport takes to publish the death and disconnect, and returns the error of its `ctx` (`Disconnected`) if that ends first. There is no option for the old behaviour, which lost the new connection.
- **`edge`: `Metrics.OnPublish` for the NDEATH of `Disconnect`, `Close`, a walk and the end of a connection after a `runtime.Goexit` is called once the transport's `Disconnect` has returned,** not between the NDEATH and the `Disconnect`; so a `Connect` from it starts on a free transport. Who notices: a `Metrics` that expected the transport connected while it is called.
- **`edge`: `Disconnect` ends a walk to another server in progress:** the walk that an offline STATE of the primary host started no longer connects the node after the program disconnected it. Before, it went on connecting after `Disconnect`. Who notices: a program that called `Disconnect` during a walk and relied on the walk to connect again; call `Connect`.
- **`edge`, `host`, `app`: a `Disconnect` or a lost connection while `Connect` sets the connection up makes that `Connect` return an error that matches `mqtt.ErrConnectionLost`,** and leaves the runtime `Disconnected`. Before, a connection lost after a `Subscribe` of `Connect` succeeded could leave the runtime `Online` or `Connected` on a connection that had ended, with no further notice. Who notices: code that compared the error of such a `Connect` with the transport's `Subscribe` error.

### Added

- **`edge.Node.WaitDisconnected`, `host.App.WaitDisconnected`, `app.Application.WaitDisconnected`:** return once the runtime is `Disconnected` or `Closed` and has let go of the transport, or with the error of `ctx`.
- **Root package: the publisher identity.** `PublisherIdentity` (`Result`, `Identity`, `Source`, `Err`), `IdentityResult` (`IdentityUnresolved`, `IdentityResolved`, `IdentityFailed`), `Identity`, `Trust` (`TrustNone` to `TrustVerified`) and `ClaimSource` (`SourceTopic`, `SourceUserProperty`): the identity model of the `mqtt5` module, moved to the root so that the runtimes and the transport share it; `mqtt5` adopts it in its next release. `PublisherIdentity.Require(levels...)` returns `ErrIdentityRequired` for an unresolved or failed identity or a `Trust` not listed: a decision returns it to refuse.
- **`Publisher` fields:** `edge.Command`, `edge.CommandReport`, `edge.HostStateReport`, `sparkplugb.NodeRequest` and `sparkplugb.NodeEvent` (the events of a decision) carry the `PublisherIdentity` of the message. The runtime resolves it after the topic and payload validated and before the decision, and reports the outcome with the same identity. The structs that were comparable stay comparable.
- **`mqtt`: `WillDisconnecter`, an optional capability of a transport** (`DisconnectWithWill`): the DISCONNECT with reason code 0x04, "Disconnect with Will Message" (MQTT 5.0, 3.14.2.1), which Sparkplug B 3.0 requires of an edge node over MQTT 5.0 (6.4.25, tck-id-payloads-ndeath-will-message-publisher-disconnect-mqtt50). The edge node uses it for every DISCONNECT, after its NDEATH when it published an NBIRTH, and sends a plain DISCONNECT when the transport does not implement it or returns an error matching `errors.ErrUnsupported`. Host applications and applications do not use it. `mqtt.Transport.Disconnect` is unchanged. A nil error says the DISCONNECT was sent, not that the broker published the will. `PahoTransport` (MQTT 3.1.1) does not implement it; `mqtt5.Transport` does from its next release.
- **`mqtt`: `IdentitySubscriber`, an optional capability of a transport** (`SubscribeIdentity` with an `IdentityHandler`, which gets an `mqtt.ResolveFunc` per message). The runtimes use it when their transport implements it; otherwise every publisher is `IdentityUnresolved`, as over MQTT 3.1.1 with `PahoTransport`. Unresolved is not a failure and never stands for an authenticated publisher.

### Fixed

- **`host`, `app`: an `OnConnectionLost` that the transport reports late for an earlier connection no longer makes the runtime `Disconnected` on the current one,** and a message delivered late on an earlier connection is no longer applied.
- **`edge`: a STATE of the primary host or a command delivered late on an earlier connection is ignored** (`HostStateIgnored`, `CommandIgnored`), and the rebirth that an NCMD asked for on a connection that ended is not made on the next one.
- **`edge`: the walk after an offline STATE ends the connection of that STATE only,** not one the program opened meanwhile.
- **`host`, `app`: an NDEATH of an edge node that is already offline is ignored,** not reported as a second death to `OnNodeDeath` and `Metrics.OnNodeDeath`: the will that an edge node's DISCONNECT with reason code 0x04 asks for, after its own NDEATH, or the same NDEATH delivered twice.

### Documentation

- INTEROPERABILITY.md ("Disconnect and the will": the reason code and the will per MQTT version and termination path), docs/CONFORMANCE.md (tck-id-payloads-ndeath-will-message-publisher-disconnect-mqtt50, which the row cited under a TCK ID that does not exist, now P), LIMITATIONS.md ("MQTT 5").
- SECURITY.md ("Identity": the publisher identity at the decision points and the order in which it is resolved), ERRORS.md (`ErrIdentityRequired`), OBSERVABILITY.md (`Publisher` of the facts), LIMITATIONS.md ("Decisions and facts", "MQTT 5"), API.md ("Decision points", "Custom transports").
- API.md ("Lifecycle": what `State()` means while a connection ends, `Connect`'s wait, `WaitDisconnected`), ARCHITECTURE.md ("State": connection generations and the order in which a connection ends), LIMITATIONS.md ("Connection lifecycle"), TESTING.md (L8, L16 and the generation tests); doc comments of `State`, `Disconnect` and `WaitDisconnected`; docs/api regenerated.

### Tests

- `edge`, `host`, `app`: the end of one connection and the start of the next in a fixed order, in `testing/synctest` bubbles on a fake transport that holds a call until the test has started the next connection: `Disconnect` and `Connect` on two goroutines, a transport slow to disconnect, a failed NDEATH, `Connect` from `OnState` and `Metrics.OnPublish`, a lost connection with a publish in flight, `Disconnect` and a lost connection during `Connect`, the walk and `Disconnect` during the walk, the callbacks and workers of an earlier connection run after the next started, `WaitDisconnected`. `internal/generation`: the tracker.
- `edge`: the DISCONNECT of every termination path (`Disconnect` after and before the birth, `Close`, the walk, a `runtime.Goexit`, a failed NDEATH, a failed `Connect`) on a transport that asks for the will, one whose connection cannot, and one without the capability; the NDEATH before the DISCONNECT. `host`, `app`: no will asked for; a second NDEATH of a session reported once.
- `edge`, `host`, `app`: the publisher identity at the decision points, on the fake transport with a resolver: resolved after validation and before the decision, carried by the reports, not resolved for a malformed or ignored message, unresolved over a transport without the capability, refused by `Require` when unresolved, failed or of another trust; a resolver that panics or calls `runtime.Goexit`.

---

## v0.9.0

**Date:** 2026-11-30
**Previous release:** v0.8.0

Decision points and security-relevant facts, as otfabric/engineering policy 1.7 asks (SEC-R02, OBS-R02): the edge node asks the application before it acts on an NCMD or DCMD, host applications and applications ask before they admit an edge node, and all three report what they decided and observed as typed facts. A callback that calls `runtime.Goexit` on the transport's goroutine now ends the connection instead of leaving it connected without delivery. Everything in the API is added; nothing is removed or changed.

### Breaking

- **`edge`: an NCMD or DCMD that arrives once the node is `Disconnected` or `Closed` is ignored:** no handler is called, no rebirth started, and `Config.OnCommand` reports `CommandIgnored`. Before, a command the transport delivered after `Disconnect` or `Close` (a message in flight on the transport's goroutine) reached `OnNodeCmd`, `OnDeviceCmd` and the rebirth of Node Control/Rebirth. Who notices: a program whose command handlers acted on a node it had disconnected; Sparkplug has no session in which such a command belongs. There is no option for the old behaviour.
- **`edge`, `host`, `app`: a callback that calls `runtime.Goexit` on the transport's goroutine ends the connection,** as if `Disconnect` had been called on a goroutine of the runtime: the edge node publishes its NDEATH, a host application its STATE death, and the state becomes `Disconnected`. This covers the handlers, the decision points, the observations and the `Metrics` methods called while a message is handled. `PahoTransport` delivers the messages of a connection on one goroutine, which Goexit ends: before, the runtime stayed online and received nothing more from that connection. Who notices: a program that calls `runtime.Goexit` (or `t.FailNow` in a test) in such a callback; it sees the state change. A `RetryPolicy`, `OnState` or `Metrics.OnConnect` that calls Goexit while a walk connects to another server now leaves the edge node `Disconnected`, not between states. There is no option for the old behaviour: return from the callback instead.
- **`edge.Config`, `host.Config`, `app.Config` and `mqtt.ConnectOpts` print the `Password`, when set, as `[redacted]`** with every verb of package fmt (`Format`). Who notices: code that printed a configuration to read the password back; read the field instead.

### Added

- **Root package:** `NodeAuthorizer` and `NodeRequest`, the decision of a host application or application on an edge node; `NodeEvent`, `NodeEventKind` (`EventNodeAllowed` to `EventRebirthNotRequested`) and `RebirthReason`, the facts it reports; `ErrDecisionEnded` (an allow after `Close` or the end of the connection, which refuses) and `ErrCallbackExited` (a callback that called `runtime.Goexit`).
- **`edge`:** `Config.AuthorizeCommand` (`CommandAuthorizer`, with `Command` and `CommandMetric`: the command type, the device, whether the node or device was born, every metric with its alias resolved and whether it was in the birth, and whether it asks for a rebirth). It is asked for every NCMD and DCMD before any handler or the rebirth of Node Control/Rebirth; a refusal, a panic, a Goexit or an allow after the connection ended does nothing. `Config.OnCommand` (`CommandReport`, `CommandOutcome`) reports every command and what became of it; `Config.OnHostState` (`HostStateReport`, `HostStateOutcome`) every STATE message of the primary host and what the node did.
- **`host`, `app`:** `Config.AuthorizeNode` (`sparkplugb.NodeAuthorizer`), asked for every NBIRTH and for the messages of edge nodes the runtime does not track, before it keeps anything of them or requests a rebirth. Refused, the message is discarded, an NBIRTH makes the runtime forget the edge node, and no NCMD is sent. `Config.OnNodeEvent` reports the decisions, malformed messages, invalid templates, `seq` gaps, `bdSeq` mismatches, late births, dropped messages and rebirth requests made and not made, keyed by the edge node and the `bdSeq` of its session.
- **`examples/security-hooks`:** an allow-list of groups on a host application, an edge node that accepts only the rebirth and one writable metric once born, and a `Metrics` wrapper that keeps the optional interfaces.

### Fixed

- **`edge`: a `runtime.Goexit` in `Metrics.OnPublish` during the rebirth of an NCMD no longer leaves a rebirth pending for ever,** after which the node ignored every further Node Control/Rebirth.
- **`edge`, `host`, `app`: a `runtime.Goexit` in `Config.OnState` or `Metrics.OnStateChange` no longer stops the delivery of later state changes,** to both.

### Documentation

- SECURITY.md: "Decision points" (what each decides, where it runs, its context and input, what failure and `Close` do, the identity of each field, what has no decision point and why), `Format` and TLS in the secure defaults, the state kept of untracked edge nodes. OBSERVABILITY.md: "Facts" and the optional interfaces a `Metrics` wrapper must forward. LIMITATIONS.md: "Decisions and facts". API.md: "Decision points", the `runtime.Goexit` section, commands after the session. ERRORS.md: the root package. README.md: the new `Config` fields. TESTING.md: "Decision points and facts". docs/FEATURE-STATUS.md, docs/CONFORMANCE.md (rebirth action and seq-gap rows); docs/api regenerated. Policy pin 1.7.

### Tests

- `edge`: sweeps that refuse every command type and every Node Control metric of Sparkplug 3.0.0, by name and by alias, with no handler and no rebirth; what `AuthorizeCommand` is told, before and after a birth; a panic and a Goexit in the decision; an allow after `Disconnect`, `Close` and a lost connection; commands after the session; the reports of commands and STATE messages; Goexit in each handler, in `Metrics.OnMessage`, `Metrics.OnPublish`, `OnState` and during a walk; `Config.Format`; the allocations of an NCMD and a publish with nothing set (10 and 11, as v0.8.0).
- `host`, `app`: sweeps that refuse every message type of an edge node, in order and reversed, with nothing kept and no NCMD; what `AuthorizeNode` is told; a refused NBIRTH forgetting the node and its timers; a panic, a Goexit and a late allow; every `NodeEvent` kind from real exchanges; a panicking `OnNodeEvent` that changes nothing; Goexit in a handler ending the connection; rebirth requests not made at the limit; the allocations of an NDATA with nothing set (30, as v0.8.0).
- `mqtt`: over Paho with a broker on loopback, a refused command, a refused edge node and a Goexit in a handler that ends the edge node's connection; `ConnectOpts.Format`. `internal/callback`: a Goexit during `Queue.Deliver`, `Exits`.

---

## v0.8.0

**Date:** 2026-11-16
**Previous release:** v0.7.0

The edge node's device methods check the device ID, an operation on its way to the transport when `Close` is called ends with `Close`, and `edge.Metrics.OnPublish` is called. Nothing is added, removed or changed in the API.

### Breaking

- **`edge`: `PublishDeviceBirth`, `PublishDeviceData` and `PublishDeviceDeath` return `topic.ErrInvalidID` for a device ID that is empty, not valid UTF-8, or contains `/`, `+` or `#`,** and publish nothing and take no `seq`: the rule `edge.New` applies to the group and edge node IDs, and Sparkplug B 3.0.0 to device IDs (tck-id-topics-device-id). Who notices: a program whose device IDs break the rule, whose device messages went out on topics that a host does not parse as that device's, or that a broker refuses. There is no option for the old behaviour: map such IDs to IDs the rule allows before calling the device methods.
- **`edge`, `host`, `app`: an operation on its way to the transport when `Close` is called ends with `Close`,** as the Close contract of otfabric/engineering asks. The context the transport has for an edge node's publish ends when `Close` is called; the one for a command of `host` and `app` (`SendNodeCommand`, `SendDeviceCommand`, `RequestRebirth`) ends once `Close` has disconnected the transport. An error the transport then returns comes back wrapped, so that it matches `ErrClosed` as well as the transport's error; a transport that returns nil, for a message that went out, makes the call return nil as before. Who notices: a program with a publish or command in flight when it calls `Close`. With `PahoTransport`, such a command returned an error wrapping `mqtt.ErrConnectionLost` and still does, now matching `ErrClosed` too; such an edge publish, which `Close` waited for until the transport returned (up to `PublishTimeout`), returns once Paho has the message in line or has given it up, with an error wrapping `context.Canceled` and matching `ErrClosed`. With a transport that ends a publish with its context only, the publish or command returned only when the caller's context ended, and the edge node's `Close` waited for it. Restore path: the transport's error is wrapped, not replaced, so `errors.Is(err, mqtt.ErrConnectionLost)` and other tests of the transport's error match as before; to have a publish finish on its own terms, let it return before calling `Close`. There is no option for the old behaviour.

### Fixed

- **`edge`: `Metrics.OnPublish` is called,** as OBSERVABILITY.md lists it: for each message the node hands to the transport, the births of `Rebirth` and the NDEATH of `Disconnect` and `Close` included, with the message type, how long the transport's `Publish` took and the error the publish returned, on the goroutine that published and with no lock of the node held. A message the node refuses before the transport is not reported. Before, `edge` never called it.

### Documentation

- API.md: the device IDs the device methods refuse, operations on their way to the transport at `Close`, the row of `Metrics.OnPublish` in the Callbacks table. ERRORS.md (`ErrClosed` of `edge`, `host` and `app`, `topic.ErrInvalidID` of `edge`), OBSERVABILITY.md (when `OnPublish` is called, with what), ARCHITECTURE.md ("Goroutines"), TESTING.md (L4 and the paragraph on `Close`). docs/CONFORMANCE.md: the device ID row is **Y**. Doc comments of the device methods, of `Close` in `edge`, `host` and `app`, and of `Metrics.OnPublish`; docs/api regenerated.

### Tests

- `edge`: the device IDs at the bounds of the rule (empty, one character, `/`, `+` and `#` alone and within an ID, ill-formed UTF-8, the replacement character, a 1024-byte ID) for the three device methods, with no message published and no `seq` taken when refused; `Metrics.OnPublish` for every message type, a rebirth, the transport's error and the NDEATH, not for messages refused before the transport, with no lock of the node held and the durations on the clock of a `testing/synctest` bubble; `Close` from `Metrics.OnPublish` during a rebirth; a publish waiting for the transport when `Close` is called.
- `host`, `app`: the three commands waiting for the transport when `Close` is called, over a transport that ends them when it is disconnected, as `PahoTransport` does, and over one that ends them with their context only.

---

## v0.7.0

**Date:** 2026-11-16
**Previous release:** v0.6.0

`Close` of `edge`, `host` and `app` now ends and waits for the goroutines and timers its runtime started, and operations once `Close` was called return errors that match `ErrClosed`. Adds `sparkplugb.HeldDropMetrics`; nothing is removed or changed in the API.

### Breaking

- **`edge`, `host`, `app`: `Close` returns once the goroutines and timers the runtime started have ended,** as the Close contract of otfabric/engineering asks: the edge node's rebirth that an NCMD asked for and its walk to another server, the rebirth requests of `host` and `app`, their waits for an NBIRTH, the reorder wait of `host` and the sweep of the held messages. `Close` ends them first: their publishes and connects end with it, and a rebirth request not yet sent is not sent. The NDEATH that a walk publishes as it leaves a server goes on, within 10 s. Who notices: a program whose `Close` returned while those went on now waits for them, for as long as the transport takes to return from a publish whose context has ended; before, an edge node's `Close` during a rebirth waiting for the broker took up to the rebirth's own 10 s. A program whose callbacks on those goroutines (`OnState`, `RetryPolicy.ShouldRetry` or `Metrics.OnConnect` during a walk) wait for a lock that the caller of `Close` holds now waits in `Close` for ever. `Close` from such a callback does not wait for the goroutine it is called on. To keep `Close` from waiting, call it on a goroutine of its own (`go node.Close(ctx)`); otherwise release such a lock before `Close`. There is no option for the old behaviour.
- **`edge`, `host`, `app`: an operation called once `Close` was called returns an error that matches `ErrClosed`,** as well as the `ErrNotConnected` or `ErrNoBirth` it returned before: the edge node's publishes and `Rebirth`, and `SendNodeCommand`, `SendDeviceCommand` and `RequestRebirth` of `host` and `app`. This holds from the moment `Close` is called, also while it disconnects. Who notices: code that compares the error with `==` or matches its text; `errors.Is(err, ErrNotConnected)` and `errors.Is(err, ErrNoBirth)` match as before, so test with `errors.Is`.

### Added

- **`sparkplugb.HeldDropMetrics`:** a `host` or `app` `Metrics` that implements `OnHeldDrop(groupID, edgeNodeID, messageType)` is told of each message dropped from those held for reordering to keep them within 4096 messages and 8 MiB over all edge nodes, with its edge node and message type, with no lock of the runtime held. A held message that waited 30 s for the gap before it is dropped without this call. `Metrics` itself is unchanged; each drop is still logged at debug level.

### Fixed

- **`host`, `app`: `Close` stops the timers armed after the connection was lost.** A message handled once the connection was lost could arm the reorder wait (`host`) or the wait for an NBIRTH; `Close` then returned without stopping it, since the runtime was already `Disconnected`, and the timer requested a rebirth after `Close` had returned.

### Documentation

- API.md: what `Close` waits for and ends, the errors once `Close` was called, `HeldDropMetrics` and its row in the Callbacks table. ERRORS.md, OBSERVABILITY.md, SECURITY.md and ARCHITECTURE.md ("Goroutines") for the changes above; docs/api regenerated.
- TESTING.md: the lifecycle matrix rows L2 (`PahoTransport`), L3, L4, L10, L11 and L16 filled in, the paragraph on `Close`, `testing/synctest` for the tests that waited on the wall clock, the 32-bit run in the CI table and its tier.

### Tests

- `edge`: operations during and after `Close`, `Close` ending a rebirth that waits for the broker, `Close` from `OnState`, `Metrics.OnConnect` and `RetryPolicy` during a walk, `Close` while a command callback runs, a slow command callback; `TestCloseDuringWalk` asserts that `Close` returns once the walk has ended.
- `host` and `app`: commands during and after `Close`, `Close` ending the rebirth requests on their way, the timers armed after a lost connection, `Close` while a command waits for the transport, `Close` while a callback runs, a slow callback, `HeldDropMetrics` for edge nodes without an NBIRTH and for messages an NBIRTH takes back. `mqtt`: two concurrent `Disconnect` calls on `PahoTransport`. `internal/routine`: the group `Close` waits for.
- The tests that slept to let goroutines finish or time pass run in a `testing/synctest` bubble: the reorder timeout, the throttling of rebirth requests, the session waits and checks, the NDEATH memory, the convergence on reordered sessions (one bubble per seed), the edge node's stale offline STATE.

### CI

- `check-spec.yaml` (weekly and on dispatch) runs the tests on a 32-bit architecture, `GOARCH=386 go test -count=1 ./...`, in the job `test-386` with `contents: read`. Pull requests do not run it.

---

## v0.6.0

**Date:** 2026-11-15
**Previous release:** v0.5.0

Session and connection fixes for `edge`, bounded handling of taken-back and held messages in `host` and `app`, and decode limits for every array datatype. Adds `edge.ErrAlreadyConnected`; nothing is removed or changed in the API.

### Breaking

- **`edge`: `Node.Connect` returns `ErrAlreadyConnected` while the node is connecting or connected,** and leaves the connection as it is; before, it opened a second connection. Call `Disconnect` before connecting again.
- **`edge`: `Rebirth` before the program's `PublishBirth` on the current connection returns `ErrNoBirth` and publishes nothing,** and a rebirth an NCMD asks for then is not made (logged at info level). After `Disconnect` or a lost connection every device is offline until `PublishDeviceBirth` is called for it again, and a rebirth no longer repeats DBIRTHs of an earlier connection. Publish the NBIRTH, and the DBIRTHs of the devices, on each connection, from `OnState` when the state becomes `Online`, as examples/server-walking does.
- **`payload`: `GetValue` returns `ErrArrayTooLarge` for an array of any array datatype above `MaxArrayElements` (1 << 20) elements,** not only BooleanArray and StringArray: an Int8Array or UInt8Array above 1 MiB of bytes, Int16Array and UInt16Array above 2 MiB, Int32Array, UInt32Array and FloatArray above 4 MiB, Int64Array, UInt64Array, DoubleArray and DateTimeArray above 8 MiB. **`GetPropertyValue` and `GetTemplateParameterValue` return `ErrStringTooLarge` for a string above `MaxStringBytes` (16 MiB).** A caller that needs larger values decodes `bytes_value` or `string_value` itself.
- **`edge`: the last online STATE of the primary host received decides whether an offline STATE starts a walk to another server,** not the highest timestamp seen: after a host clock set back, an offline STATE stamped after the last online STATE starts the walk, even when an earlier online STATE carried a later timestamp. No change is needed for a host that stamps its STATEs from a clock that does not go back.
- **`host`, `app`: an NDEATH of an edge node that was never born calls neither `OnNodeDeath` nor `Metrics.OnNodeDeath`.** Code that counted those deaths gets none. **Log entries quote the group, edge node and device IDs** (`NBIRTH from "g1/n1"`, Go syntax): a log parser that matches the unquoted form needs a change.

### Added

- **`edge.ErrAlreadyConnected`,** returned by `Connect` as above.

### Fixed

- **`payload`: the birth check of a template instance works in proportion to the instance,** also when its definition names a member more than once (Sparkplug gives member names no uniqueness rule; such a definition is accepted).
- **`payload`: `TemplateDefs.Check` reuses the member and parameter names `NewTemplateDefs` indexed,** instead of building them again for each message. A definition changed afterwards with more or fewer members or parameters has its names built again.
- **`payload`: the error texts of nested templates name each member with a path of its own,** where sibling members could share one.
- **`host`, `app`: the messages an NBIRTH takes back from the session that ended are held within the per-node, total-count and byte bounds** of the held messages; a message above 8 MiB is not kept for that, and an NDEATH clears what is kept for the node.
- **`host`, `app`: a DBIRTH applied after its edge node's NDEATH leaves the device stale.**
- **`host`, `app`: `Metrics.OnMessage` is called for each received message whose topic parses,** STATE included, before the payload is decoded.
- **`host`, `app`: held messages are dropped 30 s after they arrived (at most 30 s + 1 s) also when no further message arrives;** making room for a message drops the oldest held messages in one pass.
- **`mqtt`: `PahoTransport.Connect` ends a live connection before it opens the next one,** with a DISCONNECT and without calling that connection's `OnConnectionLost`, so `Disconnect` and `Close` leave no connection up.
- **`edge`: a walk to another server ends when the `StateHandler` has connected the node again.**
- **`edge`: an NCMD that requests a rebirth still delivers its other metrics to `OnNodeCmd`,** and a rebirth requested by the alias the node's NBIRTH gave `Node Control/Rebirth` is recognised.
- **`edge`: a message not handed to the transport, for a context that has already ended, no longer takes a `seq`.** A message the transport returned an error for keeps its `seq`, since it may have gone out.
- **`edge`: a `BdSeqStore` that ends its goroutine with `runtime.Goexit` leaves the node `Disconnected`** instead of holding its lock.
- **`ExponentialBackoff.Delay` stays at `Max` for very large `Initial` or `Max` values,** where the doubling could pass the largest `time.Duration`.

### Documentation

- API.md: one connection per edge node, `Rebirth` and the births of the current connection, which messages take a `seq`, NCMD rebirth by alias, unbirthed device IDs in `OnDeviceCmd`, `runtime.Goexit` in callbacks, NDEATH of a node never born, `PahoTransport.Connect` on a live connection.
- ERRORS.md, SECURITY.md: `edge.ErrAlreadyConnected`, `ErrNoBirth` from `Rebirth`, the decode limits for every array datatype and for property and parameter strings, the held and taken-back messages. ARCHITECTURE.md, OBSERVABILITY.md, INTEROPERABILITY.md and docs/CONFORMANCE.md for the changes above; docs/api regenerated.

### Tests

- `payload`: `TestDecodeLimits` for every array datatype at and past the limit; `TestDecodeLimitsPropertyAndParameterStrings`; `TestTemplateBirthCheckFollowsInstance`, `TestTemplateCheckAllocsIndependentOfDefinition`, `TestTemplateCheckDefinitionChanged`, `TestTemplateDeeperCopiesPath`.
- `host` and `app`: taken-back messages within the held bounds, NDEATH forgetting them, held messages dropped without traffic, one large message dropping many held ones, DBIRTH after NDEATH, `OnMessage` and deaths of nodes never born, quoted IDs in the log.
- `edge`: `Connect` when connected, `Rebirth` before the birth of the connection, the walk ending when the node connected meanwhile, an online STATE stamped ahead, NCMD with a rebirth and other metrics, the `seq` of an unpublished message, a `BdSeqStore` that ends its goroutine. `mqtt`: `Connect` replacing a connection. `ExponentialBackoff` with delays near the largest `time.Duration`.

---

## v0.5.0

**Date:** 2026-11-15
**Previous release:** v0.4.3

Opt-in session checks for `host` and `app` (go-sparkplugb#24). Nothing changes unless they are set.

### Added

- **`host.Config.SessionChecks`, `app.Config.SessionChecks`: stricter checks on data around a rebirth, beyond the specification.** Sparkplug carries no session in NDATA and DDATA, and MQTT orders messages per topic only, so in two cases a message of the ending session is applied to the new one (LIMITATIONS.md). `sparkplugb.CheckBirthMillisecond` drops an NDATA or DDATA stamped in the NBIRTH's millisecond that arrived before the NBIRTH; `sparkplugb.CheckOlderInSequence` drops an NDATA or DDATA stamped before the NBIRTH that carries the `seq` the session expects next. The new session's message with that `seq` is then applied, without the rebirth it cost before. Both drop valid data of edge nodes that break their assumptions (a new-session message in the NBIRTH's millisecond delivered before it; a payload stamped with a sample time, or by a clock that went back), and each such drop costs a rebirth. Births and deaths are never dropped by them. Off by default; `sparkplugb.SessionChecksAll` sets both, and `New` refuses unknown bits.
- **`SessionChecksFor`** chooses the checks per edge node, for a fleet where only some edge nodes meet the assumptions. It is called before each NBIRTH and data message is applied, with no lock held; if it does not return normally, `SessionChecks` applies.
- **`sparkplugb.SessionDropMetrics`:** a `host` or `app` `Metrics` that implements `OnSessionDrop(groupID, edgeNodeID, messageType)` is told of every message dropped as of an ended session, by these checks or by the check that is always made (out of sequence and older than the NBIRTH). `Metrics` itself is unchanged. Each drop is also logged at debug level.

### Documentation

- API.md: a Session checks section and the new callbacks; README configuration tables; LIMITATIONS.md and OBSERVABILITY.md for the checks and the drop reporting.

### Tests

- `host` and `app`: both collision cases of go-sparkplugb#24 with each check, dropped and applied without a rebirth; the default behaviour pinned; births kept with both checks; the cost of each check, one rebirth for a valid message dropped; messages without a timestamp; `SessionChecksFor` on, off and panicking; `OnSessionDrop` for the checks and the default drop; unknown bits refused by `New`.

---

## v0.4.3

**Date:** 2026-11-14
**Previous release:** v0.4.2

No API change. The findings of the policy 1.6 review that a patch can carry.

### Fixed

- **`payload`: templates nested more than 32 deep return `ErrInvalidTemplate`,** from `TemplateDefs.Check`, `NewTemplateDefs` and so from the edge node's publish and the `host` and `app` checks on receipt. The checks take time and memory in proportion to the templates they check.
- **`host`, `app`: the messages held for reordering are bounded over all edge nodes,** known or not: at most 4096 messages and 8 MiB of payload, besides 256 per node. Past either bound the oldest held message is dropped. A held message waits at most 30 s for the gap before it, for every edge node, also one that sends nothing more; the rebirth requests and deaths an edge node leaves behind are forgotten once their time has passed. At most 16 rebirth requests are on their way at once, one per edge node.
- **`payload`: the getters return `ErrTypeMismatch` for a value carried in another field than its datatype's,** for every datatype: `GetValue`, `GetPropertyValue`, `GetTemplateParameterValue` and the cells of `GetDataSetValues`, as ERRORS.md documents. `GetDataSetValues` returns `ErrColumnMismatch` for a DataSet whose columns and types differ in count, or whose `num_of_columns` differs from them, and `ErrUnknownType` for a value in a column whose type is not basic. `GetQuality` returns false for a `quality` property whose type is not Int32.
- **`edge`, `host`, `app`: `Close` is safe to call more than once and from several goroutines.** The first call closes the runtime; the others return nil at once.
- **`edge`, `host`, `app`: a `Connect` in progress when `Close` is called returns `ErrClosed`,** the edge node's walk to another server included. The transport is disconnected and the state stays `Closed`.
- **`edge`, `host`, `app`: `OnState` and `Metrics.OnStateChange` are called with no lock of the runtime held,** once per transition, one call at a time, in order. They may call the runtime: `State`, `PublishBirth` on `Online`, `Close`, `Connect` after `Disconnected`, as the message callbacks already could. `Disconnected` after `Disconnect` or a failed `Connect` is delivered once the connection has ended. API.md has a Callbacks table: which goroutine calls each callback and what it may do.
- **`edge`: the metrics of a birth are copied.** `PublishBirth` and `PublishDeviceBirth` keep copies of the caller's metrics for `Rebirth`, so a later change of the caller's is not in a rebirth until it is sent as data. **`host`, `app`:** the birth callbacks receive copies, not the metrics the registry keeps. API.md has an Ownership table, and the doc comments of the getters and constructors say what they keep and return.
- **`edge`, `host`, `app`: a callback, `Metrics` or `Logger` method, `BdSeqStore` or `RetryPolicy` that does not return normally is recovered** where the runtime calls it, and logged at error level with its stack once the runtime holds none of its locks. The runtime goes on.
- **`mqtt`: `PahoTransport.Connect` returns when `ctx` ends,** with an error wrapping `ctx.Err()`, as well as when the broker accepts the connection or `ConnectTimeout` passes. It does not hold its lock while it waits, so `Disconnect` during `Connect` returns at once and ends the attempt, and an attempt that ended with `ctx` or the timeout does not connect later. The zero value of `PahoTransport` uses the timeouts of `NewPahoTransport`; its fields have doc comments.
- **`edge.New`, `host.New` refuse an ID that cannot be a topic segment** (`GroupID`, `EdgeNodeID`, `PrimaryHostID`, `HostID`: not valid UTF-8, or with `/`, `+` or `#`) with `topic.ErrInvalidID`. **`topic.Parse` returns `topic.ErrInvalidID` for an ID that is not valid UTF-8,** as docs/CONFORMANCE.md stated.

### Documentation

- docs/CONFORMANCE.md: the ID rows say what is checked (group and edge node IDs **Y**, device IDs **P**: the device ID given to the edge node's device methods is not checked), and the NCMD rebirth row matches the code. README: the blocking calls and `context.Context`, the ID rules, `OnState` per runtime.
- examples/server-walking publishes the NBIRTH from `OnState` when the node becomes `Online`, also after a walk to another server.
- SECURITY.md: the resource limits above; INTEROPERABILITY.md, ERRORS.md, ARCHITECTURE.md and OBSERVABILITY.md for the changes above.
- TESTING.md: the lifecycle matrix L1–L16 for `edge.Node`, `host.App`, `app.Application` and `mqtt.PahoTransport`, the fuzz targets and allocation budgets, and how the tests wait for events and time.

### Tests

- Lifecycle tests for each runtime: concurrent `Close` (L2), `Close` during `Connect` and during the server walk (L5), `OnState` that calls the runtime (L9, L10) and connects again when `Disconnected`, a callback that does not return normally. `mqtt`: `Connect` with a broker that does not answer, `Disconnect` during `Connect`, the zero value.
- Bounds of the held messages and the rebirth requests in `host` and `app`, with `testing/synctest`; template nesting at and past 32; the getters for every datatype and value kind; birth metric copies; ID tables for `New` and `topic.Parse`.
- Fuzz targets for the message handling of `edge`, `host` and `app`, and for the getters; `FuzzDecode`, `FuzzParse` and `FuzzTemplateDefs` assert invariants. `TestDecodeLimitsAllocationBudget` bounds what the getters allocate. `make fuzz` finds every target with `go test -list`.

### CI

- The release workflow builds and tests otfabric/sparkplugbctl and otfabric/sparkplugb-interop (`own/go-sparkplugb`) against the candidate before it is tagged (`consumers`).

---

## v0.4.2

**Date:** 2026-11-13
**Previous release:** v0.4.1

### Fixed

- **`edge`, `host`, `app`: a `Connect` that fails after the CONNACK closes the connection.** When a subscription failed, or the host's STATE birth could not be published, `Connect` returned the error with the connection still up: its will armed, the runtime left in `Subscribing`, `WaitingForPrimaryHost` or `Connecting`, and the next `Connect` opened a second connection beside it. The connection is now closed with a DISCONNECT and the state is `Disconnected`, so `Connect` can be called again. A DISCONNECT discards the will, so when the host's STATE birth may have reached the broker, the host publishes its STATE death first: edge nodes would otherwise keep its retained STATE online. The edge node published no NBIRTH on such a connection and owes no NDEATH.
- **`app`: the default client ID is random.** An application without `ClientID` took `sparkplug_app_` and the clock in nanoseconds modulo 100000: two applications had 1 chance in 100000 of the same ID, and a broker disconnects a client when another connects with its ID (MQTT 3.1.1, MQTT-3.1.4-2), so they took each other over. The default is now `sparkplug_app_` and 8 hex digits from `crypto/rand`, 22 bytes.

### Tests

- `edge`, `host`, `app`: each failing step after the CONNACK leaves the runtime `Disconnected` with the connection closed, publishes nothing on it, or the STATE death after a failed STATE birth, and a second `Connect` succeeds.
- `app`: the default client ID has its format, differs between applications, and a configured one is kept.

---

## v0.4.1

**Date:** 2026-11-13
**Previous release:** v0.4.0

No API change. A static analysis pass (gosec, opengrep at severity and confidence low) and the move to otfabric/engineering policy 1.5.

### Fixed

- **`payload.GetValue`: the element count of a BooleanArray is compared with `MaxArrayElements` as the 32-bit value read from the payload,** before it becomes an `int`. Where `int` is 32 bits wide (`386`, `arm`), a count of 2^31 or more was not held to that limit until now; such a payload now returns `ErrArrayTooLarge` on every platform.

### Security

- SAST review (gosec, opengrep at severity and confidence low) of the module and of the `interop` module: 35 findings, all reviewed in the code and recorded as false positives or accepted risks in the organisation's private triage, not in this repository: the integer conversions of the Sparkplug wire encodings (a signed integer travels in an unsigned field, the datatype in a `uint32`; each decoded value is range-checked before it is narrowed), the millisecond timestamp of a birth, and `math/rand/v2` for the jitter of reconnect backoff. The `interop` module has none. The BooleanArray count above was found in that review, not by the scanners. There is no `//nolint` or `#nosec`. Gosec and Opengrep do not run in public CI (otfabric/engineering ADR-0011): a maintainer scans before each release.
- SECURITY.md has a Static analysis section.

### Changed

- otfabric/engineering policy 1.5 (was 1.4): `.otfabric/policy.yaml`, the policy checker v1.5.0 in CI and the docs check, and the shared workflows v3.6.0. `otfabric-policy check` v1.5.0: compliant, no failing rule.

### Tests

- `TestBooleanArrayCountHighBit`: counts of 2^31 and 2^32-1 return `ErrArrayTooLarge`; run on linux/386 as well, where it fails without the fix.

---

## v0.4.0

**Date:** 2026-11-13
**Previous release:** v0.3.6

### Added

- **`payload.NewTemplateDefs` and `TemplateDefs.Check`** check the templates of a node's messages against Sparkplug 3.0.0 sections 6.4.13–6.4.14 and tck-id-topics-nbirth-templates: definitions only in the NBIRTH, with `is_definition` true and no `template_ref`; every instance with `is_definition` false and a `template_ref` naming a definition of the NBIRTH; only members and parameters of its definition, and in a birth every member; versions, references and parameter names UTF-8; parameters of a definition with a name and a basic type. Nested instances are checked too. Errors wrap the new sentinels **`payload.ErrUnknownTemplate`** (no such definition in the NBIRTH) and **`payload.ErrInvalidTemplate`** (any other rule). The template version has no matching rule in Sparkplug and is not compared.

### Changed

- **`edge`: a message whose templates break those rules is not published.** `PublishBirth`, `PublishDeviceBirth`, `PublishNodeData` and `PublishDeviceData` return the error, take no `seq` and change no state; until now an edge node could publish an instance of a definition its NBIRTH did not have, or a definition in a DBIRTH or data message. A caller that did must now put its definitions in the NBIRTH.
- **`host` and `app` log a warning for a received template that breaks the rules,** naming the node, the message type and the template, and still apply and deliver the message. A definition that breaks a rule is kept, so its instances are still checked against it: the SparkplugNet 1.4.1 edge node sends an empty `template_ref` with its definitions, which Sparkplug requires to be omitted.
- **`payload.NewDataSet` returns `ErrUnknownType` for a column type that is not basic** (Int8 to Text, tck-id-payloads-dataset-types-value), also when the DataSet has no rows; such a type was accepted before when no row needed encoding.

### Fixed

- **`edge`: a rebirth after data with some of a template instance's members published the instance with only those members.** The stored birth took the data metric as a whole; it now takes the members and parameters the data has and keeps the others, with their datatypes, as an instance in a birth must have every member of its definition (tck-id-payloads-template-instance-members-birth).

### Documentation

- docs/CONFORMANCE.md lists every template, DataSet and PropertySet requirement of Sparkplug 3.0.0 with its TCK ID and status, and what `SendComplexDataTest` checks: its template checks are payload-level, the NBIRTH rules are checked by the TCK's `SendDataTest` and monitor, and three of its requirements are the caller's (alias-only data metrics, no datatype in data, quality values). The quality value 0, 192 or 500 is P: `SetQuality` takes any `int32`. "Complex Data" stays Y, as implemented; the TCK has not been run.
- LIMITATIONS.md, ERRORS.md, API.md, INTEROPERABILITY.md, docs/FEATURE-STATUS.md and the README describe the template checks, how `host` and `app` report them, and the SparkplugNet deviation.

### Tests

- Unit tests for every rule, valid and malformed, nested instances, by-alias data, the edge refusals (nothing published, no `seq` taken), the rebirth merge, and the host and application warnings; `FuzzTemplateDefs`.
- The interop host and application fail on a template warning, with SparkplugNet's empty `template_ref` recorded as a known deviation. Locally (linux/arm64 containers on macOS, sparkplugb-interop v0.4.0) 856 tests and subtests pass and 82 skip for a missing capability or a known upstream bug; 12 application runs on HiveMQ CE and one on EMQX failed because the broker container did not come up in time on the shared Docker host, and pass on a rerun of the application tests on those two brokers (115 pass, none fail).

---

## v0.3.6

**Date:** 2026-11-12
**Previous release:** v0.3.5

### Changed

- **The interop suite pins sparkplugb-interop v0.4.0** (container contract 0.3), which it had at v0.3.0: `interop/images.go` and the Interop workflow take the reference images by the digests of its `manifest.json`. The reference adapters, their upstream versions, the fixtures and the brokers do not change. Contract 0.3 lets the DBIRTHs of a rebirth come in any order; the suite never checked that order, so no test changes. The library does not change.
- The suite passes against the v0.4.0 images on all four brokers: locally (linux/arm64 containers on macOS) 905 tests and subtests pass, 82 skip for a missing capability or a known upstream bug, none fail; the Interop workflow passes on amd64 for Mosquitto, HiveMQ CE, EMQX and NanoMQ.

### Documentation

- README.md, INTEROPERABILITY.md and LIMITATIONS.md name sparkplugb-interop v0.4.0.

---

## v0.3.5

**Date:** 2026-11-12
**Previous release:** v0.3.4

### Fixed

- **`edge`: a message published during a rebirth no longer carries a `seq` of the ending session.** A `Publish*` call took its `seq` under the lock but stamped and published the message after releasing it, and `Rebirth` did not stop other publishes. A DDATA could take its `seq` before the NBIRTH reset the counter and go out after it, with a timestamp no older than the NBIRTH's, and data could go out between the NBIRTH and its device's DBIRTH. A host applied the old value in the place of the new session's message with that `seq`, which was lost (go-sparkplugb#24). A message now takes its `seq` and is published under one lock, which `Rebirth` holds for the NBIRTH and all DBIRTHs; data published meanwhile waits and follows them. Publishes from several goroutines also reach the transport in `seq` order now, where before they could overtake each other.
- **`edge`: an NBIRTH is stamped in a later millisecond than the message before it,** waiting up to a millisecond for the clock; a clock that went back is not waited for (LIMITATIONS.md). A message of the ending session in the millisecond of the NBIRTH, delivered before it, was taken by a host for one of the new session; older than the NBIRTH, it is dropped as of the ending session.
- **`mqtt`: a `PahoTransport.Publish` that returns on its context or timeout can no longer be overtaken.** It returned while paho could still be handing the message to the connection's writer, and a later publish could get there first; with the context already ended, the message was still sent, after the next one. A publish whose context has ended no longer starts, and one that gives up waits until paho has the message in line, bounded by `PublishTimeout`, or until the connection ends. Without this the `edge` serialization above could still let a message of the ending session follow an NBIRTH.

### Changed

- **`mqtt.Transport.Publish` documents the ordering a transport must keep:** when it returns, with or without an error, the message is ahead of every later one or never sent. A custom transport that returns earlier breaks the `seq` order of an edge node.

### Documentation

- LIMITATIONS.md: the two cases in which `host` and `app` cannot tell a message of the ending session from one of the new session, which of them this library's edge node rules out (the same millisecond as the NBIRTH, while its clock does not go back) and which remains with any edge node (older, but delivered after the NBIRTH with the `seq` expected next), and how `host` and `app` recover: a rebirth once 2 s pass without an NBIRTH, which restores the state if the edge node answers it, but not the value delivered meanwhile.

### Tests

- Four goroutines publishing node and device data during a hundred rebirths: every session counts from 0 in order on the wire, no DDATA precedes its DBIRTH, and every NBIRTH is stamped after the message before it. `birthTime` with an injected clock: later, the same millisecond, and a clock that went back.
- `PahoTransport` against a broker that records the order: a publish with an ended context is not sent, and one whose context ends while paho holds it back keeps its place.
- `host` and `app`: both cases of a message of the ending session taking the place of the new session's, the value delivered, the rebirth requested, and the state once the edge node answers it.

---

## v0.3.4

**Date:** 2026-11-06
**Previous release:** v0.3.3

### Fixed

- **`edge`: a rebirth publishes the DBIRTHs in the order the devices were first born.** `Node.Rebirth`, and so the answer to an NCMD rebirth, ranged over a map, so the order of the DBIRTHs and their `seq` changed from one rebirth to the next. Sparkplug 3.0.0 fixes no order among them, so hosts were not wrong to accept it, but a run could not be repeated. Seen in sparkplugb-interop, whose cross-stack test expects the order of the fixture. A device born again after its death keeps its place.
- **`edge`: `Rebirth` takes the devices' state under the lock.** It read whether a device was online, and its metrics, after releasing it, a data race with a device death or data published at the same time.

### Tests

- The order and `seq` of eight devices' DBIRTHs over twenty rebirths, one of them dead and one born again.
- A failed NBIRTH or DBIRTH in a rebirth: the error names it and no later DBIRTH follows.

---

## v0.3.3

**Date:** 2026-11-01
**Previous release:** v0.3.2

### Fixed

- **`host` and `app` keep an update stamped in the millisecond of the NBIRTH that follows it.** Delivered before that NBIRTH, it was wiped with the state of the old session, and the value stayed stale until the next rebirth. Seen against srad on NanoMQ with delayed NBIRTHs.
- **`edge` no longer publishes an NBIRTH after its NDEATH.** `Disconnect` kept the node online while it published the NDEATH, so a rebirth requested at that moment followed it and a host kept the node online. Seen with a Tahu host on EMQX. The session now ends first, and a message on its way goes out before the NDEATH; a publish after that returns `ErrNotConnected`. The state changes to `Disconnected` before the NDEATH is published.

### Tests

- A message in the millisecond of the next NBIRTH, for `host` and `app`; a rebirth during `Disconnect`, for `edge`.

---

## v0.3.2

**Date:** 2026-11-01
**Previous release:** v0.3.1

### Fixed

- **An NBIRTH delivered just after the NDEATH of the same `bdSeq` no longer brings a dead edge node back online.** MQTT orders messages per topic only, so a will can overtake a rebirth that was in flight when the edge node died; `host` and `app` then showed the node online for good. For 250 ms after an NDEATH, an NBIRTH with its `bdSeq` is dropped, and a rebirth is requested 2 seconds later. A node whose NDEATH had a `bdSeq` ahead of the known session goes offline on that NBIRTH. A DBIRTH on an offline node no longer puts the device online.

### Changed

- An edge node that restarts within 250 ms with the `bdSeq` of its NDEATH comes online only on the rebirth that follows, about 2 seconds later. srad and SparkplugNet start again at `bdSeq` 0, and SparkplugNet does not answer that rebirth.

### Tests

- `host` and `app`: late NBIRTHs after an NDEATH, a will before its NBIRTH, a restart with the same `bdSeq`, and the limits of the 250 ms.

---

## v0.3.1

**Date:** 2026-11-01
**Previous release:** v0.3.0

### Fixed

- **`host` and `app` keep the sessions of an edge node apart when a broker reorders messages across topics.** MQTT orders messages per topic only, and data messages carry no session number; with rebirths overlapping, as a reordering broker causes, the host took messages of one session for another. Three outcomes, all seen against srad on NanoMQ and reproduced with a unit test each: devices missing after the births until the next rebirth; a device with the values of an earlier session after a restart; and the state frozen, because held data of the ended session carried `seq` past the edge node's, after which every message was behind and held, and no rebirth was requested. Now a message held or arriving out of sequence that is older than the current NBIRTH is dropped, the newest of a `seq` held twice is the one applied, and messages of the new session that were applied to the old one before its NBIRTH arrived are applied again after it.
- **A message behind the expected `seq` requests a rebirth when no NBIRTH follows within 2 seconds.** It used to wait for that NBIRTH for ever. A duplicate delivered late now costs one rebirth.

### Tests

- A simulated broker that keeps the order per topic only, and an edge node with overlapping rebirths, against `host` and `app`: 400 seeds each. Before the fix about 11 in 100 ended without the edge node's state.

---

## v0.3.0

**Date:** 2026-11-01
**Previous release:** v0.2.3

### Changed

- **`GetDataSetValues` and `GetTemplateParameterValue` return the Go type of the datatype, an API change.** An Int8 cell or parameter is an `int8`, not the raw `uint32`; Int64 an `int64`, not a `uint64`; the rest as `GetValue` returns them. A DateTime cell is a `time.Time`, not a `uint64`. Code with type assertions on `uint32` or `uint64` for those datatypes has to change. It compiles unchanged, and fails at run time.
- **Every integer out of its datatype's range is rejected, a behaviour change.** Metrics (`GetValue`), DataSet cells, template parameters and properties return `ErrTypeMismatch` for a UInt8 above 255, a UInt16 above 65535, a UInt32 or Int32 that does not fit in `long_value`, a DateTime above `math.MaxInt64` milliseconds and an Int8 or Int16 in neither wire form, and for an integer metric whose value is of another kind. Until now they were truncated, or read as 0. A peer that sends such values now gets an error from `GetValue`. Valid values decode as before.
- **`NewDataSet` and `NewTemplateParameter` take the Go type of the datatype** (`int8(-8)` for an Int8). The raw `uint32` and `uint64` still work, but they have to be values of the datatype, which fails for a value out of range that was written before, and they go out in the canonical form: a width-sized Int8 is sign-extended.
- **`SetValue` refuses a `time.Time` before 1970 for DateTime and DateTimeArray,** which wrapped around to a date far in the future. `ErrTypeMismatch`.
- `GetDataSetValues` returns `ErrColumnMismatch` for a row with more cells than the DataSet has types.
- `GetQuality` reads the property as an Int32 and returns false for a value that is not one.

### Added

- `NewPropertyValue` and `GetPropertyValue`, with the same rules, for a metric's PropertySet.
- DateTime in DataSet columns and template parameters, which `NewDataSet` and `NewTemplateParameter` refused.

### Interoperability

- **The interop suite pins sparkplugb-interop v0.3.0,** which it had at v0.1.0. It runs the third update of `scalars` and the new `composite` fixture: DataSets, templates and properties against Tahu, tahu-js and SparkplugNet edges and Tahu, SparkplugNet and sparkplughost hosts, with the form of each Int8 and Int16 checked on the wire. Exclusions and the two SparkplugNet findings are in `INTEROPERABILITY.md`.

### Documentation

- `INTEROPERABILITY.md`, section Integers: what the specification states, and what is this library's reading.

### Tests

- `FuzzIntegerPaths` holds the metric, DataSet cell, template parameter and PropertyValue paths to one statement of the rule. Table tests per path.

---

## v0.2.3

**Date:** 2026-10-31
**Previous release:** v0.2.2

### Changed

- **`payload.GetValue` rejects an Int8 or Int16 that is not a valid wire value, a behaviour change.** It used to truncate every value to the width, so `0x100` read as Int8 0 and `0xFFFFFF7F` as 127. It now accepts the width-sized form and the sign-extended one, which the specification leaves open, and returns `ErrTypeMismatch` for anything else. Valid values decode as before. Negative Int8 and Int16 are still encoded sign-extended to 32 bits, as Eclipse Tahu does: nothing changes on the wire.

### Documentation

- The Int8 and Int16 encoding is recorded as a specification ambiguity, not a defect of any stack (`INTEROPERABILITY.md`, `LIMITATIONS.md`, `docs/CONFORMANCE.md`).

### Tests

- `FuzzDecodeSignedInt`. The interop suite checks which form each reference edge node has on the wire.

---

## v0.2.2

**Date:** 2026-10-31
**Previous release:** v0.2.1

### Fixed

- `PahoTransport` Publish and Subscribe now honour ctx, fail at once when the connection ends, and stay within `PublishTimeout`. paho could block for 30s in the call on a connection that had just dropped, and ctx was ignored.

---

## v0.2.1

**Date:** 2026-10-31
**Previous release:** v0.2.0

### Changed

- Policy 1.2: build output in `bin/` and `release/`, a per-package coverage floor, and more tests and CI. No change in behaviour.

---

## v0.2.0

**Date:** 2026-10-30
**Previous release:** v0.1.3

## Summary

Broker logins without a custom transport, aliases that are checked to be unique, and string limits that are enforced.

## Changes

### Added

- **`Username` and `Password` in `Config` of `edge`, `host` and `app`**, passed to `ConnectOpts`, so a broker that requires a login no longer needs a custom `mqtt.Transport`. They are never logged. `New` refuses a `Password` without a `Username`.
- **`payload.ErrStringTooLarge`.**

### Fixed

- **`edge`: an alias that is not unique across the edge node is refused** with `ErrDuplicateID` by `PublishBirth` and `PublishDeviceBirth`; a later metric used to overwrite the earlier one without a word. A device repeating its birth keeps its aliases.
- **`payload.GetValue` enforces its limits:** a string or StringArray element above `MaxStringBytes` returns `ErrStringTooLarge`, and a StringArray above `MaxArrayElements` returns `ErrArrayTooLarge`. `MaxStringBytes` was exported and unused.

### Deprecated

- **`edge.ErrInvalidState`:** never returned. It stays for source compatibility.

### Documentation

- **MQTT versions:** the Paho adapter asks for 3.1.1 and falls back to 3.1, with no MQTT 5. `docs/LICENSING.md` no longer lists `paho.golang`, which is not a dependency, and lists the indirect ones.
- **New:** API.md, ARCHITECTURE.md, OBSERVABILITY.md, TESTING.md, docs/FEATURE-STATUS.md.

### Build

- `make e2e`, `make bench`.

### Dependencies

- `golang.org/x/net` → v0.62.0 (govulncheck).

---

## v0.1.3

**Date:** 2026-10-27
**Previous release:** v0.1.2

## Summary

A restarted edge node's DBIRTH delivered before its NBIRTH is no longer
lost; current dependencies and Go releases; and a README that compares
go-sparkplugb with the other Sparkplug B stacks it is tested against.

## Changes

### Fixed

- **`host` and `app`: a message behind the expected `seq` is held for the node's next session** and applied after its NBIRTH. When a node restarted, NanoMQ and HiveMQ CE sometimes delivered the new session's DBIRTH (seq 1) before its NBIRTH; the host took it for a gap in the old session and dropped it, so the device stayed offline unless a rebirth came. Found by the interop tests against pysparkplug on NanoMQ.

### Changed

- **Requires Go 1.26 or later** (was 1.24): `golang.org/x/net` v0.61.0 and `golang.org/x/sync` v0.24.0, their latest releases, need it. CI tests Go 1.26 and 1.27, the releases the Go project supports.

### Documentation

- **README:** a comparison with Eclipse Tahu, pysparkplug, SparkplugNet, srad and sparkplughost, from their source at the tested versions; the compatibility matrix by reference stack and broker; the configuration tables list every field (`BdSeqStore`, `RetryPolicy`, `Logger`, `Metrics`, `OnDeviceCmd`) and no longer a `UseAliases` field that does not exist.

---

## v0.1.2

**Date:** 2026-10-27
**Previous release:** v0.1.1

## Summary

The host and the application no longer flood an edge node with rebirth
requests when a broker delivers its messages out of order. Found by the
interop tests against srad on HiveMQ CE.

## Changes

### Fixed

- **`host` and `app`: at most one rebirth request per edge node every 2 seconds**, for a seq gap and a reorder timeout as already for a node without a birth. A broker that reorders messages across topics (HiveMQ CE, NanoMQ) made several messages in a row look out of sequence, each answered with its own rebirth request, so the node published one NBIRTH per request and the host was still applying them after the node's NDEATH.

### Changed

- **Interop tests:** the reference roles get a 60 s MQTT connect timeout instead of the contract's 10 s: Eclipse Tahu on a busy runner sometimes did not reach a HiveMQ that had just started in time.

---

## v0.1.1

**Date:** 2026-10-27
**Previous release:** v0.1.0

## Summary

The edge node follows its primary host as Sparkplug 3.0.0 requires when the
host goes offline, also with a single MQTT server. Found by running
sparkplugbctl's edge simulator against its host simulator.

## Changes

### Fixed

- **`edge`: when the primary host's STATE goes offline the node disconnects and starts over** (tck-id-operational-behavior-edge-node-termination-host-offline and -reconnect): NDEATH, DISCONNECT, then a new session on the next server of `ServerURLs`, or on the same server when there is one, waiting for the host's STATE online before the next birth. With a single server the node stayed connected in state `Disconnected` and never came back.
- **`edge`: an offline STATE older than the latest online STATE is ignored** (tck-id-operational-behavior-edge-node-termination-host-offline-timestamp): it ends an earlier session of the host.

---

## v0.1.0

**Date:** 2026-10-27
**Previous release:** none

## Summary

The first release: a Sparkplug B 3.0.0 edge node, primary host application
and application for Go, qualified on every push against six independent
Sparkplug stacks on four MQTT brokers, through the images of
[otfabric/sparkplugb-interop v0.1.0](https://github.com/otfabric/sparkplugb-interop/releases/tag/v0.1.0),
pinned by digest. Running against them found the defects fixed below.

## Changes

### Added

- **Packages** `edge` (edge node with devices, aliases, NCMD/DCMD handling, rebirth, primary host STATE), `host` (primary host application with STATE, `bdSeq` and `seq` tracking, rebirth requests), `app` (application without STATE), `payload` (every scalar, array, DataSet and Template datatype), `topic`, `mqtt` (transport over Eclipse Paho) and `proto` (the Sparkplug B protobuf).
- **Interop suite** (`make interop`, module `interop/`): the library's host and application against the reference edge nodes of Eclipse Tahu, pysparkplug, SparkplugNet, srad and Eclipse Tahu JavaScript, and the library's edge node against the reference hosts of Eclipse Tahu, pysparkplug, SparkplugNet, srad and sparkplughost, on Mosquitto, HiveMQ CE, EMQX and NanoMQ. See [INTEROPERABILITY.md](INTEROPERABILITY.md).

### Fixed (found by the interop suite)

- **`host` and `app`: `GetNode` and `Nodes` return snapshots.** They returned the live state, which the MQTT goroutine kept changing under the caller.
- **`host` and `app`: a metric of a data message that carries only an alias keeps the name and datatype of its birth.** Its value was stored without them.
- **`payload`: integer values are read from whichever of `int_value` and `long_value` carries them.** Eclipse Tahu (Java and JavaScript) encodes UInt32 in `long_value`; the library read 0.
- **`edge`: NBIRTH carries `Node Control/Rebirth`** (Boolean, false), as the specification requires, unless the caller already has it.
- **`edge`: a rebirth publishes the current values**, not those of the first birth.
- **`edge`: a primary host whose STATE is retained is seen.** The node subscribed to STATE before it started waiting for it, and missed a retained online message that arrived in between.
- **`host`: data from an edge node without a birth is answered with a rebirth request** (at most one per node every 2 seconds), as the specification requires, instead of being dropped.
- **`host`: messages of a node that arrive out of `seq` order are reordered.** MQTT orders messages only per topic; a broker may deliver a DBIRTH before its NBIRTH (NanoMQ does). Messages ahead of the expected `seq` are held, at most 256 per node and 30 seconds, and applied in order.

---
