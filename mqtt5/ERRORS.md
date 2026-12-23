# Errors — mqtt5

Errors are wrapped with the operation (`sparkplugb: connect: ...`): test them
with `errors.Is`. Error text is for people and may change.

| Error | Returned when |
|---|---|
| `ErrCleanSessionRequired` | `Connect` with `mqtt.ConnectOpts.CleanSession` false. The transport sends Clean Start and a Session Expiry Interval of 0, as Sparkplug B 3.0.0 asks of MQTT 5 clients, and keeps no session across connections. The runtimes of go-sparkplugb always ask for a clean session |
| `ErrUnsupportedTrust` | Not returned by a call: the `IdentityErr` of a `Message`, and the `Err` of the `sparkplugb.PublisherIdentity` (`IdentityFailed`) a runtime receives, for a message whose `ResolveIdentity` returned a `Trust` the message's claims do not support: `TrustBrokerAttested` without an attested claim, `TrustVerified`, or a value outside the constants. The `Identity` is the zero value |
| `ErrResolverPanicked` | Not returned by a call: wrapped by the `IdentityErr` of a `Message`, and by the `Err` of the `sparkplugb.PublisherIdentity` (`IdentityFailed`) a runtime receives, for a message whose `ResolveIdentity` panicked |
| `ErrMetadataTooLarge` | Not returned by a call: the `Err` of the `sparkplugb.PublisherIdentity` (`IdentityFailed`) a runtime receives, for a message whose topic, properties and User Properties take more than `MaxPublisherMetadataBytes` (16 KiB, about 128 bytes counted for each User Property besides its strings); `ResolveIdentity` is not called for the runtime (since mqtt5/v0.7.0) |
| `sparkplugb.ErrCallbackExited` | Wrapped by the `Err` of the `sparkplugb.PublisherIdentity` (`IdentityFailed`) a runtime receives, for a message whose `ResolveIdentity` called `runtime.Goexit` (since mqtt5/v0.3.0; before, the connection ended with it); by the error of `Connect` when a `TLSConfig` callback called it (since mqtt5/v0.3.0) |
| `mqtt.ErrConnectionLost` | Wrapped by the error `OnConnectionLost` receives when a connection ends, with the cause when it is known (a DISCONNECT from the server and its reason code, or the read error); by `Connect` when `Disconnect` aborted it; by `Publish` and `Subscribe` when the connection ended while they waited. |

`Publish` and `Subscribe` on a transport that is not connected return an error
whose text is "sparkplugb: not connected", as `mqtt.PahoTransport` does; a
timeout, "sparkplugb: publish timeout", "subscribe timeout" or "connect
timeout". A PUBACK or SUBACK with a reason code of 0x80 or more, and a CONNACK
that refuses the connection, are errors that carry the reason code.
