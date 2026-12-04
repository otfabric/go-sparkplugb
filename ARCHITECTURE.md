# Architecture

```text
edge, host, app      runtimes: session state, seq, bdSeq, births, reordering
   |      |
   |      +--> payload --> proto     metrics and Protobuf
   +--> topic                        spBv1.0 namespace
   +--> mqtt.Transport <-- PahoTransport (eclipse/paho.mqtt.golang)
                       <-- mqtt5.Transport (eclipse/paho.golang, module mqtt5)
```

The runtimes import `mqtt`, `payload`, `proto`, `topic` and the root package, and not each other. Only `mqtt/paho.go` imports Paho, so a runtime sees the broker through `mqtt.Transport` alone, which is also what its tests fake. The MQTT 5 transport is the module `mqtt5/` of its own, which imports `mqtt`, `topic` and the root package and is imported by none of them, so that the root module does not depend on paho.golang ([ADR 0001](docs/adr/0001-mqtt5-transport.md)).

## State

Each runtime keeps one mutex-protected state machine. Edge node states: `Disconnected`, `Connecting`, `Subscribing`, `WaitingForPrimaryHost`, `Online`, `Closed`. Every `Connect` starts a connection generation (`gen`, in all three runtimes). The handlers, the `OnConnectionLost`, the goroutines (the edge node's rebirth and walk) and the cleanups (`disconnect`, `abortConnect`, the end of a connection after a `runtime.Goexit`) of a connection act only while it is current: a late one of generation N never changes or ends generation N+1. The work of a generation on the transport is recorded in an `internal/generation.Tracker`: its `Connect` and `Subscribe` calls, the edge node's publishes, and its retirement (the NDEATH or STATE death, then the transport's `Disconnect`). A connection ends in this order: the session ends and the state becomes `Disconnected` (no new publish), the death goes to the transport, the transport disconnects, and the transport is then free (`WaitDisconnected` returns) and `OnState` is told. The next `Connect` waits for the transport to be free before it calls the transport's `Connect`, so the late `Disconnect` of the previous connection cannot end the new one; it does not wait for work on its own goroutine (a callback the transport runs within that work), which the tracker tells by the goroutine's identifier. `Close` sets a closed flag under the lock, once; `Connect` checks it again after each step it takes without the lock (the transport's `Connect` and `Subscribe`, and the host's STATE birth), and ends with `ErrClosed` and a disconnected transport when it is set.

A transition is queued under the lock and delivered to `Metrics.OnStateChange` and `OnState` after the lock is released, in order, by one goroutine at a time (`internal/callback.Queue`): the one that made it, or one that is delivering an earlier transition. So `OnState` may call the runtime. `Disconnect` and a `Connect` that fails deliver after the transport's `Disconnect` has returned: a handler that connects again finds the transport free. The host also holds a second lock, `stateMu`, from its STATE birth until the transition to `Connected`, so that its STATE death never goes out before its birth.

Every call of application code (the callbacks of `Config`, `Metrics`, the `Logger`, a `BdSeqStore`, a `RetryPolicy`) goes through `internal/callback`, which recovers a call that does not return normally and logs it with its stack once no lock of the runtime is held ([API.md](API.md#callbacks)).

`PahoTransport` turns Paho's automatic reconnection off (`SetAutoReconnect(false)`): reconnecting is the decision of the runtime or caller, since an edge node needs a new `bdSeq` and births for each session.

## Goroutines

- Messages arrive on the goroutines of the transport, which call the handler given to `Subscribe`. Callbacks in `Config` run there, without a lock of the runtime held, so a slow callback holds up the message flow. `PahoTransport` delivers on one ordered goroutine for every subscription: a callback that blocks there long enough makes Paho's keep-alive fail: Paho drops the connection without a DISCONNECT and the broker publishes the will (an edge node's NDEATH, a host's offline STATE), while `State()` still reports connected until the callback returns ([LIMITATIONS.md](LIMITATIONS.md)).
- The edge node publishes one message at a time: a message takes its `seq` and goes to the transport under one lock, which a rebirth holds for its NBIRTH and all its DBIRTHs. Publishes from several goroutines are safe and reach the wire in `seq` order, given the ordering `mqtt.Transport.Publish` documents; a slow `Publish` of the transport holds up the others. `PahoTransport.Publish` keeps that ordering by returning, on its context or timeout too, only once paho has the message in line, or once the connection has ended.
- The edge node starts one goroutine per auto-rebirth (`edge.go`, on an NCMD rebirth request), one for server walking, and one per call of its `BdSeqStore` (`bdseq.go`), one at a time: `Connect` waits for it within its context and `Close`, and a call that has not returned by then holds the next `Connect` until it has (fenced persistence).
- `host` and `app` start one goroutine per rebirth request they send, at most 16 at a time over all edge nodes, and timers: the wait for an NBIRTH, the reorder wait (`host`, with `ReorderTimeout`), and the sweep of the held messages.
- These goroutines and timers are kept in an `internal/routine.Group`, and start only while the runtime is open, under its lock. `Close` cancels the context they run with, stops the timers, and waits for the group's own work within its context. A goroutine marks the application code it calls (`Run.App`, or `routine.App` with a context that carries the run); `Group.Wait` does not wait for a goroutine while it is in application code, and counts it as abandoned until it returns (since v0.11.0). So a callback that blocks, or calls `Close`, or waits for something the caller of `Close` holds, does not keep `Close` from returning. `Group.Wait` also skips the goroutine it is called on, by the goroutine's identifier, as before. The goroutines of the transport, and the callbacks they run, are not the runtime's: `Close` does not wait for them. The context the transport has for a publish of the edge node ends with that lifetime context too (`context.AfterFunc`), since `Close` waits for the publish before its NDEATH; the one for a command of `host` and `app` ends once `Close` has disconnected the transport, so a transport that ends its publishes with the connection reports that ([API.md](API.md#lifecycle)).
- `PahoTransport.Connect` waits for the CONNACK, its context and its timeout without holding the transport's lock.

## Reordering

`host` and `app` hold messages out of `seq` order, at most 256 per node, 4096 and 8 MiB of payload over all nodes, and 30 seconds: [INTEROPERABILITY.md](INTEROPERABILITY.md#host-and-application-behaviour). When a message is held or an NDEATH handled, at most once a second, and on a timer while messages are held, the messages of every node that waited longer are dropped, and the rebirth requests and deaths whose time has passed are forgotten, so a node that sends nothing more leaves nothing behind: a held message is dropped at most 30 s + 1 s after it arrived, also when no further message arrives. An NBIRTH takes back the messages of the ended session applied after the gap (the last 32 per node) and holds them again within the same bounds; an NDEATH clears them. Making room drops the oldest held messages in one pass.

## Generated code

`proto/sparkplug_b.pb.go` is generated from the pinned `proto/sparkplug_b.proto`; `make generate-check` and the `generated` CI job keep them equal. Provenance: [docs/LICENSING.md](docs/LICENSING.md).
