# Interoperability: otfabric/go-sparkplugb

What the library does on the wire where Sparkplug B 3.0.0 leaves room or
implementations disagree, and how it was verified against independent
implementations. [docs/CONFORMANCE.md](docs/CONFORMANCE.md) maps the
normative requirements clause by clause.

## On the wire

| Item | go-sparkplugb |
|------|---------------|
| MQTT | 3.1.1, falling back to 3.1 if the broker refuses it (Eclipse Paho): TCP, TLS (`TLSConfig`) or WebSocket, by the scheme of the broker URL. MQTT 5 in the optional module `mqtt5` (paho.golang): TCP or TLS, Clean Start with Session Expiry Interval 0, DISCONNECT with reason code 0x04 for an edge node (mqtt5/v0.2.0) and 0x00 for a host application or application; topics and payloads as over MQTT 3.1.1 |
| Namespace | `spBv1.0` |
| STATE | Sparkplug 3.0 (`spBv1.0/STATE/<host id>`, JSON `{"online", "timestamp"}`, QoS 1, retained) |
| Int8, Int16 encoded as | `int_value` sign-extended to 32 bits (as Eclipse Tahu and SparkplugNet) |
| Int8, Int16 decoded from | either form: sign-extended or width-sized (as pysparkplug and srad send it). Anything else, such as `0x100` or `0xFFFFFF7F` for an Int8, is `ErrTypeMismatch` |
| UInt32 encoded as | `int_value` (protobuf `uint32`, as the specification says) |
| Integers decoded from | `int_value` or `long_value`, whichever carries the value (Eclipse Tahu puts UInt32 in `long_value`). A value out of the datatype's range is `ErrTypeMismatch`, see [Integers](#integers) |
| Datatype in NDATA, DDATA, NCMD, DCMD | as the caller builds the metric (`payload.NewMetric` sets it); a received metric without one takes the datatype of its birth |
| `seq` in NCMD and DCMD | never sent |
| Metric timestamp | on every metric of NBIRTH, DBIRTH, NDATA and DDATA |
| NBIRTH | `bdSeq`, `Node Control/Rebirth` (Boolean, false), then the node metrics |
| Aliases | assigned by the caller; data may carry the alias only |
| Primary host goes offline | NDEATH, DISCONNECT, then a new session on the next server (the same one when there is one), waiting for the host's STATE online; an offline STATE older than the last online STATE received is ignored |
| DISCONNECT of the edge node | Reason code 0x04, "Disconnect with Will Message", through a transport that implements `mqtt.WillDisconnecter`; 0x00 otherwise. See [Disconnect and the will](#disconnect-and-the-will) |
| DISCONNECT of a host application or application | Reason code 0x00 (Sparkplug 3.0, 5.14 asks for no other): the host publishes its STATE death first, and the broker discards the will |

### Negative Int8 and Int16

Specification ambiguity. Sparkplug B 3.0.0 gives Int8 and Int16 the protobuf
type `uint32` and does not say how a negative value goes in. Eclipse Tahu,
SparkplugNet and the Sparkplug TCK's encoder sign-extend it to 32 bits;
pysparkplug and srad send the width. Each form keeps the two's-complement
bits of the value, and for a value that is not negative the two coincide.

go-sparkplugb follows Eclipse Tahu on encoding and accepts both on decoding:

| Value | Encoded | Decoded from |
|-------|---------|--------------|
| `int8(-8)` | `0xFFFFFFF8` | `0xFFFFFFF8`, `0x000000F8` |
| `int16(-8)` | `0xFFFFFFF8` | `0xFFFFFFF8`, `0x0000FFF8` |

`payload.GetValue` returns `ErrTypeMismatch` for any other value; it does not
truncate. DataSet cells, template parameters and PropertyValues follow the
same rule, and a template's members are metrics.

### Integers

Metric, DataSet.DataSetValue, Template.Parameter and PropertyValue carry
integers in the same two unsigned fields, and the `payload` package treats them
alike. What the specification states: the datatype's width and signedness, and
the protobuf type (`uint32` up to 32 bits, `uint64` for Int64, UInt64 and
DateTime). What it does not state: how a signed value goes in, or what a
receiver does with a value out of range. The readings below are this library's.

| Datatype | Read from `int_value` or `long_value` as | Anything else |
|----------|------------------------------------------|---------------|
| Int8, Int16 | the width-sized form, or the sign extension to 32 or 64 bits | `ErrTypeMismatch` |
| Int32 | the 32-bit form, or its sign extension to 64 bits | `ErrTypeMismatch` |
| Int64 | two's complement of all 64 bits; from `int_value`, zero-extended | none |
| UInt8, UInt16, UInt32 | the value | above the type's maximum, `ErrTypeMismatch` |
| UInt64 | the value | none |
| DateTime | milliseconds since the epoch | above `math.MaxInt64`, which a `time.Time` cannot hold from milliseconds: `ErrTypeMismatch` |

A value of another kind, a string in an Int8 or in a Float, is `ErrTypeMismatch` too, for every datatype. A metric
or parameter with no value at all reads as zero, as before, and a DataSet cell
with no value as `nil`.

Encoding, in all four places: Int8, Int16 and Int32 in `int_value`,
sign-extended to 32 bits; UInt8, UInt16 and UInt32 in `int_value`; Int64, UInt64
and DateTime in `long_value`. The Go type has to be the datatype's, so nothing
can be out of range, except a `time.Time` before the epoch, which `uint64` cannot
hold (`ErrTypeMismatch`, also for DateTimeArray). `NewDataSet`,
`NewTemplateParameter` and `NewPropertyValue` take the wire type as well, `uint32`
or `uint64`: it is checked by the table above and written in the form above.

### Disconnect and the will

Reading. Sparkplug B 3.0.0 requires an edge node to publish its NDEATH before
it disconnects intentionally (5.5,
tck-id-operational-behavior-edge-node-intentional-disconnect-ndeath), which
may then send a DISCONNECT (tck-id-operational-behavior-edge-node-intentional-disconnect-packet).
Over MQTT 3.1.1 that DISCONNECT makes the broker discard the will (6.4.25,
tck-id-payloads-ndeath-will-message-publisher-disconnect-mqtt311). Over MQTT
5.0, "if the Edge Node is using MQTT 5.0 and it sends an MQTT DISCONNECT
packet", the reason code 0x04 "MUST be set" (6.4.25, printed page 93,
tck-id-payloads-ndeath-will-message-publisher-disconnect-mqtt50; MQTT 5.0,
3.14.2.1), and the broker publishes the will, the NDEATH with the bdSeq of the
connection, after the Will Delay Interval (MQTT 5.0, 3.1.3.2.2; `mqtt5` sets
none). The requirement has no exception, before the NBIRTH included, so
go-sparkplugb applies it to every DISCONNECT of the edge node, whatever ends
the connection and whether or not the node published an NBIRTH on it
(`edge.TestWillBeforeBirth`):

| Termination path | NDEATH published by the node | DISCONNECT, transport with `mqtt.WillDisconnecter` | DISCONNECT, other transport (MQTT 3.1.1) |
|---|---|---|---|
| `Disconnect`, `Close`, after the NBIRTH | Yes, then the DISCONNECT | 0x04: the broker publishes the will too, the same NDEATH | 0x00: the will is discarded |
| The NDEATH publish failed | No | 0x04: the will is the only NDEATH | 0x00: no NDEATH reaches the hosts |
| Walk after an offline STATE of the primary host | Yes, when born | 0x04 | 0x00 |
| Before v0.13.0: the transport's resolver (`mqtt.ResolveFunc`) called `runtime.Goexit` on the transport's goroutine (since v0.11.0 the runtime's callbacks run elsewhere, and since v0.13.0 the resolver too: their `Goexit` keeps the connection) | Yes, when born | 0x04 | 0x00 |
| `Disconnect` or `Close` before the NBIRTH of the connection | No: no session to end | 0x04: the will carries a bdSeq no NBIRTH used, which a host ignores or keeps for an edge node it does not track | 0x00 |
| `Connect` fails after the transport connected | No | 0x04, as above | 0x00 |
| The NBIRTH publish failed, then `Disconnect` or `Close` | Yes: the node counts the session from the NBIRTH it handed to the transport | 0x04 | 0x00 |
| Lost connection | No: the node cannot publish | None: the broker publishes the will (MQTT 5.0, 3.1.2.5) | None: the broker publishes the will |

A host that receives the NDEATH and then the will sees the same NDEATH twice:
`host` and `app` report the death of the session once, and ignore an NDEATH
of an edge node that is already offline (since v0.10.0). The edge node does
not learn whether the broker published the will: a nil error of
`DisconnectWithWill` means the DISCONNECT was handed to the connection. A
transport whose connection cannot ask for the will returns an error matching
`errors.ErrUnsupported`, and the node sends a plain DISCONNECT instead.

## Host and application behaviour

| Situation | What the host (package `host`) and the application (package `app`) do |
|-----------|-------------------------------------------------------------|
| Messages of a node out of `seq` order | Held, at most 256 per node, 4096 and 8 MiB of payload over all nodes (the oldest dropped first), and 30 seconds, and applied in `seq` order once the gap is filled. MQTT orders messages per topic only, and NanoMQ and HiveMQ CE do deliver a node's DBIRTH before its NBIRTH and data out of order |
| Message behind the expected `seq` | Held for the node's next session and applied after its NBIRTH: a restarted node's DBIRTH may arrive before its NBIRTH. When no NBIRTH follows within 2 seconds, NCMD `Node Control/Rebirth` |
| Message out of sequence, older than the node's current NBIRTH | Dropped, up to 30 seconds after that NBIRTH, and held messages older than an NBIRTH are dropped when it arrives: they are of a session that has ended. Reading: Sparkplug has the payload timestamp be the time of publishing, and data messages carry no session number. A message without a timestamp is not judged, and one in sequence is applied. |
| Message applied to a session, newer than the NBIRTH that follows it, or a DBIRTH of the same millisecond | Applied again after that NBIRTH: it is of the new session, and arrived with the `seq` the session before expected |
| A gap that is not filled | NCMD `Node Control/Rebirth` after `ReorderTimeout` (host), at once without it |
| An NBIRTH within 250 ms of the NDEATH of its `bdSeq` | Dropped, and NCMD `Node Control/Rebirth` 2 seconds later: a will can overtake a rebirth in flight, seen with srad on HiveMQ CE. The specification does not cover this, and only the time separates it from a restart: srad and SparkplugNet start again at `bdSeq` 0, and SparkplugNet did not answer the rebirth after its restart |
| Data or DBIRTH from a node without a birth | NCMD `Node Control/Rebirth` |
| Any of the rebirth requests above | One pending per node: the next waits for the NBIRTH or 2 seconds, however many messages are out of order. At most 16 on their way over all nodes: a request beyond that is not sent, and the next message out of sequence asks again |
| NDEATH whose `bdSeq` is not the birth's | Ignored: it is the will of an earlier session, which a broker may deliver late |
| NDEATH of an edge node already offline | Ignored, not reported as a second death: the will that a DISCONNECT with reason code 0x04 asks for, after the NDEATH the edge node published, or the same NDEATH delivered twice |
| Data metric with only an alias | Stored by the name and datatype of its birth |
| A template that breaks Sparkplug: a definition outside the NBIRTH or with a `template_ref`, an instance of a definition the NBIRTH does not have, a member or parameter the definition lacks, a birth instance without all members, templates nested more than 32 deep | A warning on the `Logger`, and the message is applied and delivered. A definition is kept even when it breaks a rule, so that its instances are still checked against it |
| `GetNode`, `Nodes` | Return copies, safe to read while messages arrive |

## Verification status

Besides its own tests, the library is run on every pull request against six
independent implementations, in every role they have, on four MQTT brokers.
The reference builds are the images of
[otfabric/sparkplugb-interop v0.4.3](https://github.com/otfabric/sparkplugb-interop/releases/tag/v0.4.3),
pinned in [interop/images.go](interop/images.go):

| Reference | Version | go-sparkplugb host and application ← reference edge | go-sparkplugb edge → reference host |
|-----------|---------|------------------------------------------------------|-------------------------------------|
| Eclipse Tahu (Java) | 1.0.21 | pass | pass |
| pysparkplug | 0.6.1 | pass ¹ | pass ² ³ |
| SparkplugNet | 1.6.0 | pass | pass |
| srad | 0.7.0 | pass | pass ³ |
| Eclipse Tahu sparkplug-client (JavaScript) | 3.2.4 | pass | (edge only) |
| EvergenEnergy/sparkplughost | v0.4.0 | (host only) | pass ³ |

on Eclipse Mosquitto 2.1.4, HiveMQ CE 2026.5, EMQX 6.3.3 and NanoMQ 0.25.7.

The `composite` fixture runs DataSets, templates and properties with integers at
each type's limits. Tahu, tahu-js and SparkplugNet run it as edges against the
library's host and application, Tahu, SparkplugNet and sparkplughost as hosts
against its edge. The suite checks the form of each Int8 and Int16 on the wire, in
each of those places, and on every host its properties and UInt32 DataSet cells
(SparkplugNet 1.4.1 dropped the first and read the second from `long_value`
only; 1.5.0 fixed both). The host and application fail the test on any template
the library reports as breaking Sparkplug (`templateCheck` in
`interop/host_test.go`). SparkplugNet 1.4.1's edge sent its template definitions
with an empty `template_ref`, which Sparkplug requires to be omitted
(tck-id-payloads-template-definition-ref); 1.5.0 omits it. The Tahu, tahu-js and
SparkplugNet edges send their templates as Sparkplug requires, and the library's edge
passes its template checks on every fixture it serves to the Tahu, SparkplugNet
and sparkplughost hosts.

¹ pysparkplug's NDEATH on a clean stop carries `bdSeq + 1`, so the
node does not go offline on it; the will after a crash is checked instead.
² pysparkplug's host cannot decode a negative Int8 or Int16 sign-extended to
32 bits, as go-sparkplugb (and Tahu) encode it: the scalars fixture is
skipped. This is a [specification ambiguity](#negative-int8-and-int16), not
a defect of either side.
³ not on NanoMQ and HiveMQ CE: these hosts apply messages in arrival order,
and the brokers reorder messages across topics in some runs.

A reference that lacks a capability (a datatype, a call, a feature) skips
the steps that need it; each skip and known difference is logged with its
reason. The differences are described in
[sparkplugb-interop's COMPATIBILITY.md](https://github.com/otfabric/sparkplugb-interop/blob/main/docs/COMPATIBILITY.md).

The same suite runs against go-sparkplugb itself, as sparkplugb-interop publishes
it (`ghcr.io/otfabric/sparkplugb-interop-otfabric`, adapter `otfabric`), when
`SPARKPLUGB_INTEROP_OTFABRIC_IMAGE` names an image: the manual Self-interop
workflow runs this commit against `:latest`, in both roles, on Mosquitto. That
finds a change on the wire that breaks an earlier release. It is not
independent verification, never a required check, and nothing here pins the
image, so publishing it can never ask for a release of this library.

The suite (`make interop`, module `interop/`):

- **TestHost**, the go-sparkplugb host against each reference edge on each
  fixture: births, aliases, every update, writes by NCMD and DCMD, rebirth on
  request and by call, device death and birth, NDEATH on a clean stop, the
  will after a crash, and the edge's view of the primary host going offline.
- **TestApplication**, the go-sparkplugb application (no STATE) against each
  reference edge: births, updates, device death and birth, and the node's
  death.
- **TestEdge**, the go-sparkplugb edge against each reference host: births with
  aliases, alias-only data, the host's view of the node, commands, rebirth on
  request, device death and birth, NDEATH, the will, and the primary host's
  STATE going offline.
- **TestMQTT5**, the same over MQTT 5 (module `mqtt5`) on every broker: the
  host and application against each reference edge, and the edge against each
  reference host, on the baseline fixture (the references stay on their own
  MQTT version); and the User Properties of a message as the broker forwards
  them, in order, each classified `TrustUnverifiedClaim`, also a property
  that claims to be the broker's (`x-broker-user`), which a resolver cannot
  raise to `TrustBrokerAttested` without a `BrokerContract`. On Mosquitto,
  HiveMQ CE, EMQX and NanoMQ every step passes, except the hosts of footnote ³
  on NanoMQ and HiveMQ CE. This shows that the transport carries Sparkplug; it
  is not a conformance claim.

The two fixtures cover a node with two devices and writable metrics, and all
fourteen scalar datatypes at their limits. Templates, DataSets, arrays and
properties are covered by this repository's codec tests only: no fixture of
the reference images has them.

It has **not** been run against the Sparkplug TCK or commercial
implementations. Interoperability reports are welcome.
