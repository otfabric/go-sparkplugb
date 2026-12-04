# Testing

| Command | What it runs |
|---|---|
| `make test` | Library tests with `-race`; needs no broker |
| `make stress` | The same, shuffled, twice |
| `make coverage` / `make coverage-gate` | Coverage over `COVER_PKGS`; fails below `COVER_MIN` (90) |
| `make fuzz` | Every `Fuzz*` target of the library packages and of the `mqtt5` module, found with `go test -list '^Fuzz'`, for `FUZZTIME` each (30s) |
| `make bench` | Benchmarks |
| `make e2e` | `TestE2E*`: the three runtimes over `PahoTransport` against a fake broker on loopback TCP |
| `make interop` | The `interop/` module against the sparkplugb-interop images and four brokers (Docker) |
| `make generate-check` | Fails if regenerating `proto/` changes the committed code |
| `make test-mqtt5` | The `mqtt5` module: vet, staticcheck, golangci-lint, govulncheck, tests with `-race` against a fake MQTT 5 broker, coverage gate of 90 % |
| `make check` | Format, lint, vet, vulnerability scan, tests, coverage gate, `make test-mqtt5`, docsync of both modules |

## Levels

- **Unit:** `edge`, `host` and `app` tests drive the runtimes through a `mockTransport`, which records `ConnectOpts` and publishes.
- **Fake broker:** `mqtt/e2e_test.go` holds a broker of about a hundred lines that answers CONNECT, SUBSCRIBE, PUBLISH and PINGREQ. It checks the login on the wire, not MQTT behaviour.
- **Interop:** real brokers and six independent stacks, in the separate `interop/` module: [INTEROPERABILITY.md](INTEROPERABILITY.md). `TestMQTT5` runs the runtimes over `mqtt5.Transport` and checks the User Properties the brokers forward.
- **MQTT 5 module:** `mqtt5/broker_test.go` is a fake MQTT 5 broker on loopback TCP, on paho.golang's `packets`, with knobs for refused connects, silent acknowledgements and dropped connections; `mqtt5/e2e_test.go` runs an edge node and a host over it. The module's tests end with `goleak.VerifyTestMain`.

## Coverage

`proto/` (generated) and `examples/` are excluded; the `coverpkg` of `.github/workflows/ci.yaml` matches `COVER_PKGS` of the Makefile. `make coverage` shows the current figure. `make coverage-pkg-check` requires `COVER_PKG_MIN` (80) of each package of `COVER_PKGS`; `mqtt` is the lowest, at 85 %.

## Prerequisites

The interop suite (build tag `interop`) skips without Docker, or fails with `SPARKPLUGB_REQUIRE_INTEROP=1`, which `make interop` sets.

## Leaks

`edge`, `host` and `app` start goroutines: their tests end with `goleak.VerifyTestMain` (test-only dependency).

## Time and events

New tests wait for events, not for time: a gate in a test transport that reports when a call arrived and holds it until the test opens it, a channel the transport sends its publishes and subscriptions to, a `Metrics` that reports each connect. A bound far above the time the event takes (10 s) turns a missed event into a failure, not a test that never ends. Tests of what time does, the age of held messages, the sweep, the reorder and session waits, the throttling of rebirth requests, run in a `testing/synctest` bubble (in `host` and `app`), and so do tests that wait for the goroutines of a runtime to finish: `synctest.Wait` returns once every other goroutine of the bubble is blocked, where a sleep guessed how long they take. `TestHostConvergesOnReorderedSessions` and its `app` twin run each seed in a bubble. A test that waits for an event outside a bubble polls with a deadline (`waitFor`, `eventually`, `waitLive`).

## Fuzz targets and budgets

| Target | Input | Invariant |
|---|---|---|
| `FuzzDecode` | A payload | `Decode(Encode(p))` equals `p`; every getter of a metric, its properties, its template parameters and its DataSet returns a documented error or the documented Go type |
| `FuzzDataSetValues`, `FuzzTemplateParameterValue`, `FuzzPropertyValue` | A DataSet, a template parameter, a PropertyValue | as `FuzzDecode`, for that getter |
| `FuzzTemplateDefs` | A payload | `NewTemplateDefs` and `TemplateDefs.Check` return nil, `ErrInvalidTemplate` or `ErrUnknownTemplate` |
| `FuzzDecodeSignedInt`, `FuzzIntegerPaths`, `FuzzDecodeBooleanArray`, `FuzzDecodeStringArray` | Wire values, array bytes | The integer rule on every path, the array round trips |
| `FuzzParse` | A topic | Accepted topics are valid UTF-8, with IDs without `/`, `+` or `#`, and round-trip |
| `FuzzMatch` (`mqtt5`) | A topic filter and a topic name | No panic; a filter without wildcards matches the topic it names (`TestMatch` has the cases of MQTT 5.0 4.7, `$` topics and shared subscriptions) |
| `FuzzMetadata` (`mqtt5`) | A topic and User Properties, under a broker contract | One claim per User Property, topic claims `TrustClaimed` and only of a Sparkplug topic; `TrustBrokerAttested` only for the contract's key present once; `TrustVerified` and `TrustNone` never |
| `FuzzEdgeMessages` | The STATE, an NCMD or a DCMD of an edge node | A STATE brings the node online exactly when it is JSON that says online; a command reaches its handler exactly when it decodes |
| `FuzzHostMessages`, `FuzzApplicationMessages` | A message on every topic type of a known edge node | The runtime stays connected, the node stays known, the held messages stay within their bounds |

Allocation budgets: `TestDecodeLimitsAllocationBudget` (`MaxArrayElements`, `MaxStringBytes`, fixed-width arrays), `TestDecodeLimits` (every array datatype at and past `MaxArrayElements`) and `TestDecodeLimitsPropertyAndParameterStrings` (`MaxStringBytes` in `GetPropertyValue` and `GetTemplateParameterValue`), `TestTemplateChecksAllocationBudget` and `TestTemplateNestingDepth` (the nesting depth of 32), `TestTemplateBirthCheckFollowsInstance` (a birth check costs the instance's members, also against a definition that repeats a member name), `TestTemplateCheckAllocsIndependentOfDefinition` (`Check` allocates the same against a definition of 1 or 10000 members), `TestTemplateCheckDefinitionChanged` (a definition changed after `NewTemplateDefs`), `TestTemplateDeeperCopiesPath` (sibling error paths), `TestHostNBIRTHWithDeepTemplates` and its `app` twin (a received NBIRTH nested 1000 deep), `TestHostHeldMessagesBoundedOverAllNodes` and its `app` twin (the held messages: 256 per node, 4096 and 8 MiB over all nodes).

## Decision points and facts

| What | Tests |
|---|---|
| A sweep that refuses everything | `TestAuthorizeCommandRefuseAllSweep` (every Node Control metric of Sparkplug 3.0.0, by name and by alias, node and device metrics, a device never born: no handler, no rebirth); `TestAuthorizeNodeRefuseAllSweep` in `host` and `app` (every message type of an edge node, in order and reversed: nothing tracked or held, no rebirth request); `TestE2E_edgeAuthorizeCommand`, `TestE2E_hostAuthorizeNode` over Paho |
| What a decision is told | `TestAuthorizeCommandDescription`, `TestAuthorizeCommandBeforeBirth`, `TestAuthorizeNodeRequests`, `TestAuthorizeNodeNotAsked` |
| Panic and `runtime.Goexit` in a decision | `TestAuthorizeCommandFailures`, `TestAuthorizeNodeFailures`: refused, no effect; the connection goes on |
| An allow after `Disconnect`, `Close` or a lost connection | `TestAuthorizeCommandLate`, `TestAuthorizeNodeLate`: refused (`ErrDecisionEnded`), the context ended, nothing granted while it blocked |
| `runtime.Goexit` in a handler, a `Metrics` method or an observation | `TestHandlerGoexit` (edge), `TestHandlerGoexitKeepsConnection` (host, app), `TestE2E_edgeGoexitKeepsConnection` (over Paho: the node stays online and handles the next command), `TestRebirthAfterGoexitInOnPublish`, `TestOnStateGoexit`, `TestWalkOnStateGoexit`, `TestQueueGoexit`, `TestWorkerGoexit` (`internal/deliver`) |
| `runtime.Goexit` in the transport's resolver (`mqtt.ResolveFunc`), the one code not the runtime's on the transport's goroutine | `TestWillTerminationPaths`, `TestWillBeforeBirth` ("Goexit"), `TestGenerationReconnectFromCallbacks` ("Goexit in the resolver"): the edge node ends that connection with its NDEATH; `TestWalkTransportGoexit` (a transport's `Connect` or `Subscribe` in a walk) |
| Facts from real exchanges, with key and stage | `TestCommandReports`, `TestCommandAfterSessionEnd`, `TestHostStateReports`, `TestNodeEvents`, `TestNodeEventsLateBirthAndTemplates`, `TestNodeEventsDrops`, `TestRebirthNotRequestedAtLimit` |
| An observation that panics changes nothing | `TestNodeEventPanicChangesNothing`; the edge's reports through `callback.Run` |
| Nothing more allocated unset | `TestCommandPathAllocsUnset` (NCMD 10, `PublishNodeData` 11), `TestDataPathAllocsUnset` in `host` and `app` (NDATA 30): the counts of v0.8.0, go1.27.4; with a handler set, one more, which hands it to the delivery worker (NCMD 11, NDATA 31, since v0.11.0) |

## Application code isolation (C1 to C12)

The rows of otfabric/engineering `standards/concurrency.md` (C1 to C12), each covered by the tests named. The callbacks run on one bounded, ordered delivery worker per runtime and the decisions on goroutines of their own with a deadline ([API.md](API.md)); `internal/deliver` has the unit tests of both: `TestWorkerOrder`, `TestWorkerBound`, `TestWorkerKeep`, `TestWorkerGoexit`, `TestWorkerStop`, `TestWorkerSettle`, `TestDecide`, `TestDecideReturnAtDeadline`, `TestDecideBudget`, `TestLogger`, `TestLoggerAfterStop`.

| Row | Covered | Tests |
|---|---|---|
| C1 A callback blocks | A blocking `Logger` holds no lock of the runtime. A callback that blocks holds no message: the transport's goroutine goes on, the next messages are applied (and an NCMD's rebirth made), and their callbacks wait for the delivery worker | `TestBlockedLoggerHoldsNoLock` (edge), `TestLoggerOutsideLocks/block` (host, app); `TestBlockedHandlerHoldsNoCommand` (edge), `TestBlockedCallbackHoldsNoMessage` (host, app), `TestE2E_edgeBlockedHandlerHoldsNoDelivery` (over Paho); L11 below |
| C2 A callback re-enters | A `Logger` that calls the runtime; a `BdSeqStore` that calls `State`, `BdSeq` and `Connect` | `TestLoggerCallsNode`, `TestBdSeqStoreCallsNode` (edge), `TestLoggerOutsideLocks/reenter` (host, app) |
| C3 A callback calls another API | `OnState` that calls the runtime's other methods (`State`, `Connect`, `Disconnect`, the publishes or commands); the runtime's methods called while a callback is slow | `TestStateHandlerCallsNode`, `TestSlowCommandHandler` (edge), `TestHostStateHandlerCallsHost`, `TestHostSlowCallback` (host), `TestApplicationStateHandlerCallsApplication`, `TestApplicationSlowCallback` (app); L9 below |
| C4 A callback calls `Close` | `Close` from `OnState`, from `Metrics.OnConnect`, `RetryPolicy` and `OnState` during a walk, from `Metrics.OnPublish` during a rebirth, and from a callback on the delivery worker: `Close` does not wait for the callback that called it and returns as documented | `TestCloseFromTheWalk`, `TestCloseFromOnPublish` (edge), `TestHostStateHandlerCallsHost`, `TestApplicationStateHandlerCallsApplication`, `TestCloseFromCallbackDoesNotWaitForItself` (edge, host, app); L10 below |
| C5 Every reservation occupied | The callbacks waiting for the delivery worker stop at `MaxQueuedNotifications`: the next is counted (`NotificationsDropped`); `host` and `app` ask the edge node for a rebirth (`RebirthDeliveryOverflow`), the edge node reports the command `CommandDropped`. The `Logger`'s entries have a queue of their own (`MaxQueuedLogEntries`), the facts for `OnNodeEvent` too (`MaxQueuedNodeEvents`). While `MaxAbandonedDecisions` decisions run past their deadline the next is refused unasked at once (`ErrDecisionBusy`) | `TestDeliveryOverflowAsksRebirth` (host, app), `TestCommandDropped` (edge), `TestLogEntriesDropped` (all three), `TestNodeEventQueueBound`, `TestWorkerBound`, `TestDecideBudget` |
| C6 Timeouts repeat | A decision (`AuthorizeCommand`, `AuthorizeNode`, `SessionChecksFor`) that has not returned at `DecisionTimeout` has refused (`SessionChecksFor`: the default checks). The decisions past their deadline are counted across connections and bounded by `MaxAbandonedDecisions`; once they return, decisions are asked again | `TestCommandDecisionDeadline` (edge), `TestDecisionDeadline`, `TestSessionChecksForDeadline` (host, app), `TestDecideBudget` |
| C7 A result after the end of its session | A message delivered after `Disconnect`, `Close` or a lost connection is dropped; a decision that allows after the end of its connection has refused. A message the transport is handling when `Close` is called calls nothing once `Close` has returned: what it would have delivered is dropped and counted | `TestCommandAfterSessionEnd` (edge), `TestHostDropsMessagesAfterSessionEnd`, `TestApplicationDropsMessagesAfterSessionEnd`; `TestAuthorizeCommandLate`, `TestAuthorizeNodeLate`; `TestNoCallbackOnTransportAfterClose` (edge, host, app) |
| C8 An observer blocks during a state change | `OnState`, `Metrics.OnStateChange` and the `Logger` are called once the transition is made: a blocked one leaves the state readable and the transition done, the next transitions queued in order behind it; `OnNodeEvent`'s facts stop at their bound, counted | `TestBlockedLoggerHoldsNoLock` (edge), `TestLoggerOutsideLocks/block` (host, app), `TestCloseWithBlockedWalkCallbacks` (edge), `TestCloseBoundsItsCallbacks` (edge, host, app), `TestNodeEventQueueBound` |
| C9 A store commits, then fails or hangs | A `Store` that hangs after writing, or without writing: `Connect` returns `ErrBdSeqUncertain` within its `ctx` and sends nothing; the next `Connect` is refused while the call runs, without calling the store; once it has ended, the will and the NBIRTH carry the next value after what the store holds. A `Load` that returns late; a `Store` that panics or calls `runtime.Goexit`; a conditional write that conflicts; a store that honours its context | `TestBdSeqStoreUncertain`, `TestBdSeqLoadLate`, `TestBdSeqStoreEnds`, `TestBdSeqConditionalStore`, `TestBdSeqStoreContext`, `TestBdSeqStoreThatEndsItsGoroutine`, `TestConnectEndedDuringStore`, `TestCloseWhileConnectWaitsForStore` (edge) |
| C10 Panic or `runtime.Goexit` | A `Logger` that calls `runtime.Goexit` leaves no lock held and loses no transition; a callback or decision that calls it ends a goroutine of the runtime's, not the transport's: the connection goes on | `TestLoggerGoexitLeavesNoLockHeld` (edge), `TestLoggerOutsideLocks/goexit` (host, app), `TestWorkerGoexit`; the callbacks: the tests of "Decision points and facts" |
| C11 Close with application code still running | `Close` returns while a callback blocks on a goroutine of the runtime, which is counted as abandoned and, once the callback returns, sends nothing and ends: the `BdSeqStore` during `Connect`, `Metrics.OnPublish` in a rebirth an NCMD asked for, `OnState`, `Metrics.OnConnect` and `RetryPolicy` in a walk; in `host` and `app`, `OnNodeEvent` in a rebirth request and the `Logger` in the wait for a session (and, `host`, for a reorder). The callbacks of `Close` itself (`OnState`, `Metrics.OnStateChange`, the NDEATH's `Metrics.OnPublish`, `OnNodeEvent`, the `Logger`) run on the delivery worker, never on `Close`'s caller; `Close` lets the worker call what is queued within `MaxCloseDrain`, then drops the rest, counted. `Close` returns at its `ctx` with that error | `TestCloseWithBlockedStore`, `TestCloseWithBlockedOnPublish`, `TestCloseWithBlockedWalkCallbacks`, `TestCloseWithBlockedHandler`, `TestCloseContext` (edge), `TestCloseWithBlockedCallback`, `TestCloseWithBlockedDelivery`, `TestCloseContext` (host, app), `TestCloseBoundsItsCallbacks`, `TestCloseDrains`, `TestNoCallbackOnTransportAfterClose` (edge, host, app), `TestWaitAbandonsApplicationCode`, `TestWaitContext` (`internal/routine`), `TestWorkerStop`, `TestWorkerSettle` |
| C12 No callback configured | Nothing more allocated; a handler set costs the one allocation of its handoff | `TestCommandPathAllocsUnset`, `TestDataPathAllocsUnset` |

## Lifecycle matrix

The long-lived types: `edge.Node`, `host.App`, `app.Application` and `mqtt.PahoTransport`. A row is covered by the tests named, n/a with the reason, or a gap.

| Row | `edge.Node` | `host.App` | `app.Application` | `mqtt.PahoTransport` |
|---|---|---|---|---|
| L1 Close twice | `TestCloseIsIdempotent` | `TestHostCloseIdempotent` | `TestApplicationCloseIdempotent` | `TestZeroValuePahoTransport` (`Disconnect` twice) |
| L2 Two goroutines call Close | `TestCloseFromTwoGoroutines` | `TestHostCloseFromTwoGoroutines` | `TestApplicationCloseFromTwoGoroutines` | `TestDisconnectFromTwoGoroutines` |
| L3 Close during a blocked read | no reader of its own: `TestCommandHandlerRunningAtClose` (a command callback in flight at `Close`: `Close` returns, what it calls afterwards returns `ErrClosed`) | `TestHostCallbackRunningAtClose` (as `edge`, with `OnNodeData`) | `TestApplicationCallbackRunningAtClose` | `TestOperationsEndWithTheConnection` |
| L4 Close during a write | `TestPublishAfterSessionEnded`, `TestNoBirthAfterNDEATH`, `TestOperationsAfterClose` ("during Close"), `TestCloseEndsAPublishInFlight` (a publish waiting for the transport ends with `Close`, matching `ErrClosed` and the transport's error) | `TestHostCloseDuringCommand` (`Close` returns; a command the transport completes returns nil), `TestHostCloseEndsCommandsInFlight` (a command waiting for the transport ends with `Close`, matching `ErrClosed` and `mqtt.ErrConnectionLost` or the transport's error), `TestHostCommandsAfterClose` | `TestApplicationCloseDuringCommand`, `TestApplicationCloseEndsCommandsInFlight`, `TestApplicationCommandsAfterClose` | `TestPublishOnEndedContextKeepsItsPlace`, `TestPublishWithEndedContextIsNotSent` |
| L5 Close during the handshake | `TestCloseDuringConnect` | `TestHostCloseDuringConnect` | `TestApplicationCloseDuringConnect` | `TestDisconnectDuringConnect` |
| L6 Cancel a pending request | n/a: the context goes to the transport | n/a: as `edge` | n/a: as `edge` | `TestOperationsHonourContext`, `TestConnectThatEndsDoesNotConnectLater`, `TestConnectWithEndedContext` |
| L7 Response after the request timed out | n/a: no request/response correlation | n/a: as `edge` | n/a: as `edge` | n/a: Paho correlates |
| L8 Response after reconnect | `TestStaleConnectionGeneration`, `TestGenerationStaleCallbacks` (a lost connection, a command, a STATE, a rebirth, an abandoned `Connect` and a `Goexit` cleanup of connection 1 after connection 2 started) | `TestGenerationStaleCallbacks` (a late `OnConnectionLost`, NBIRTH and `Goexit` cleanup) | as `host` | `TestConnectThatEndsDoesNotConnectLater` (a CONNACK after the attempt ended) |
| L9 Callback calls a public method | `TestStateHandlerCallsNode`, `TestStateHandlerConnectsWhenDisconnected` | `TestHostStateHandlerCallsHost`, `TestHostStateHandlerConnectsWhenDisconnected` | `TestApplicationStateHandlerCallsApplication`, `TestApplicationStateHandlerConnectsWhenDisconnected` | n/a: `OnConnectionLost` is called without the transport's lock |
| L10 Callback calls Close | `TestStateHandlerCallsNode` ("Close when disconnected"), `TestCloseFromTheWalk` (`OnState`, `Metrics.OnConnect`, `RetryPolicy` during a walk), `TestCloseFromOnPublish` (`Metrics.OnPublish` during a rebirth) | `TestHostStateHandlerCallsHost` | `TestApplicationStateHandlerCallsApplication` | n/a: as L9 |
| L11 Slow callback | `TestSlowCommandHandler`: the node's state, data and `Rebirth` go on; the next message is delivered, and its callback waits for the slow one on the delivery worker (ARCHITECTURE.md) | `TestHostSlowCallback`: as `edge`, with `State`, `GetNode`, `Nodes` and a command | `TestApplicationSlowCallback` | n/a |
| L12 Queue at capacity | `TestCommandDropped` (the delivery worker's queue); a publish waits for the transport | `TestHostHeldMessagesBoundedOverAllNodes`, `TestHostRebirthRequestsBoundedOverAllNodes`, `TestHostForgetsSilentNodes`, `TestHostThrottlesSeqGapRebirths` | the `app` twins | n/a |
| L13 Concurrent sessions | n/a: one session | `TestHostSessionCollisionInSequence`, `TestHostConvergesOnReorderedSessions` | `TestApplicationSessionCollisionInSequence`, `TestApplicationNodeReplacement` | n/a: one connection |
| L14 Failure during construction or startup | `TestConnectFailure`, `TestConnectSetupFailureDisconnects`, `TestConnectBdSeqLoadError`, `TestBdSeqStoreThatDoesNotReturnNormally`, `TestNewRefusesInvalidIDs` | `TestHostConnectFailure`, `TestHostConnectSetupFailureDisconnects`, `TestHostNewRefusesInvalidHostID` | `TestApplicationConnectError`, `TestApplicationSubscribeFailureDisconnects` | `TestConnectThatEndsDoesNotConnectLater` |
| L15 `Shutdown(ctx)` | n/a: no graceful drain; `Close(ctx)` gives its context to the last publish and the disconnect | n/a: as `edge` | n/a: as `edge` | n/a |
| L16 Close racing reconnect | `TestCloseDuringWalk` (`Close` returns once the walk ended), `TestGenerationDisconnectDuringWalk` | n/a: no reconnect of its own | n/a: as `host` | n/a: automatic reconnection is off |

Connection generations (v0.10.0): each test runs in a `testing/synctest` bubble on `internal/fake`, which holds a call of one connection until the test has started the next, so every run takes the order under test. `TestGenerationDisconnectThenConnect` (a `Connect` during the NDEATH or STATE death of the previous connection waits for it and stays up), `TestGenerationSlowDisconnect` (a transport slow to disconnect; the `Connect` gives up with its `ctx`), `TestGenerationFailedNDEATH`, `TestGenerationReconnectFromCallbacks` (edge: `Connect` from `OnState` and from `Metrics.OnPublish` of the NDEATH, after `Disconnect`, a lost connection and a `Goexit`) and `TestGenerationReconnectFromOnState` (host, app), `TestGenerationLostWithPublishInFlight` (the publish of the lost connection does not go out on the next), `TestGenerationDisconnectDuringConnect`, `TestGenerationLostDuringConnect`, `TestGenerationLostAfterSubscribe`, `TestGenerationCloseWhileConnectFails`, `TestGenerationCloseDuringStateBirth` (host), `TestGenerationWalk`, `TestGenerationDisconnectDuringWalk`, `TestWaitDisconnected`, in `edge`, `host` and `app`; `internal/generation` for the tracker. With `Connect`'s wait taken out, `TestGenerationDisconnectThenConnect`, `TestGenerationSlowDisconnect` (all three), `TestGenerationFailedNDEATH`, `TestGenerationLostWithPublishInFlight` and `TestGenerationDisconnectDuringWalk` fail.

`Close` returns once the goroutines and timers its runtime started have ended or are in application code (C11 above): `TestCloseEndsTheRebirth` (an auto-rebirth waiting for the broker), `TestCloseDuringWalk`, `TestHostCloseEndsRebirthRequests`, `TestHostCloseStopsTimersArmedAfterConnectionLost` and their `app` twins, `internal/routine` for the group they are kept in. An operation once `Close` was called returns an error that matches `ErrClosed` and the error it returned before, `ErrNotConnected` or `ErrNoBirth` ([ERRORS.md](ERRORS.md)): `TestOperationsAfterClose`, `TestHostCommandsAfterClose`, `TestApplicationCommandsAfterClose`. An operation on its way to the transport when `Close` is called ends with it, with an error that matches `ErrClosed` and the transport's: `TestCloseEndsAPublishInFlight`, `TestHostCloseEndsCommandsInFlight`, `TestApplicationCloseEndsCommandsInFlight`. `goleak` checks at the end of each package that no goroutine is left.

## Fuzz regressions

Keep a failing input as a `testdata/fuzz/<Target>/` file next to the target and fix the code.

## When CI runs

| Event | Workflow | What runs |
|---|---|---|
| Pull request | `pr.yml` | `docs.yml` (docsync, otfabric-policy) always; `ci.yaml`, `interop.yml` unless every changed file is documentation; then `OT Fabric Required Checks` |
| Push to a branch | none | nothing; dispatch `ci.yaml`, `interop.yml` to test a branch without a pull request |
| Push to `main` | `docs.yml` | the light checks; the merged commit was tested as the pull request's merge commit |
| Schedule | `check-spec.yaml`, `interop.yml` | the scheduled runs, on `main`: `interop.yml` nightly; `check-spec.yaml` weekly, the check of the upstream proto and the tests on a 32-bit architecture (job `test-386`, `GOARCH=386 go test -count=1 ./...`) |
| Release | `release.yaml` | the release workflow tests the release commit again |

The tiers are those of otfabric/engineering `standards/testing.md#ci-tiers`. Pull requests run the fast gate and the interop suite; the 32-bit run is in the scheduled tier, not on pull requests: dispatch `check-spec.yaml` to run it on a branch. It runs without `-race`, which `386` does not support.

Documentation means an added or modified `*.md` file outside `.github/`, `testdata/` and `vendor/`, other than `AGENTS.md` and `CLAUDE.md`. A deleted or renamed document, or any other file, runs everything. `OT Fabric Required Checks` fails unless every job that applies succeeded; its summary lists them.
