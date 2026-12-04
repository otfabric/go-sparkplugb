# Upgrading

What to check before an upgrade. [RELEASE.md](../RELEASE.md) has every change; this page has the changes that can stop a working program, and what to do about them.

The module is on v0: a minor release can change behaviour, and says so under "Breaking".

## To v0.11.0

| Change | What to do |
|---|---|
| `Close` of `edge`, `host` and `app` no longer waits for application code that a goroutine of the runtime runs (`OnState`, `Metrics.OnConnect` or a `RetryPolicy` during a walk, `Metrics.OnPublish` during a rebirth, a `BdSeqStore` call, `OnNodeEvent` and the `Logger` on a rebirth request or timer). A goroutine in such a call is left running, logged (`close: N goroutines left running in application code`) and ends when the call returns, sending nothing more | Nothing, if the callbacks return. A program that relied on `Close` to mean "no callback runs any more" waits for its own callbacks after `Close`, for example with a `sync.WaitGroup` it adds to in each one |
| `Close` returns when its `ctx` ends before the runtime's own work, with an error that wraps the `ctx`'s; before, it waited without bound | Give `Close` a context with the time shutdown may take. `Close(context.Background())` still waits for the runtime's own work, which ends with `Close` |
| The edge node calls its `BdSeqStore` on a goroutine of its own, with none of its locks held, one call at a time, and `Connect` waits for it within its `ctx` and until `Close`. A call that has not returned by then fails `Connect` with `edge.ErrBdSeqUncertain`, and the next `Connect` returns `ErrBdSeqUncertain` until that call has ended | Give `Connect` a deadline that a healthy store meets. Implement `edge.BdSeqStoreContext` to get `Connect`'s context and return when it ends; a `Connect` after `ErrBdSeqUncertain` then goes on at once. A store whose medium may have another writer implements `edge.ConditionalBdSeqStore` and returns `edge.ErrBdSeqChanged` on a conflict. A store may now call the node (`State`, `BdSeq`); it must be safe for use from another goroutine than the caller of `Connect` |
| `host` and `app` keep at most `MaxQueuedNodeEvents` (1024) facts waiting for `OnNodeEvent`; the facts beyond are not delivered and are counted by `NodeEventsDropped()` | Nothing, if `OnNodeEvent` returns quickly. Watch `NodeEventsDropped()`; an `OnNodeEvent` that does slow work hands the fact to a queue of its own |
| A `BdSeqStore` that ends its goroutine with `runtime.Goexit` (`testing.T.FailNow` in a test store) fails `Connect` with an error that matches `sparkplugb.ErrCallbackExited`; before, it ended the goroutine that called `Connect` | A test that expected its goroutine to end checks the error of `Connect` instead |
