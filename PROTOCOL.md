# Sparkplug B protocol introduction

For readers who do not know Sparkplug B yet. It explains the words and the
shape of the protocol that the other documents of `go-sparkplugb` assume. It
does not replace the Sparkplug specification.

## What it is

MQTT delivers messages by topic and leaves everything else open: how topics
are named, what a message contains, and how one learns that a sender is gone.
Sparkplug fills these gaps for industrial data. Gateways and machines publish
their values in one common form, and any application on the broker understands
them.

The Eclipse Foundation publishes the specification; version 3.0.0 is also
ISO/IEC 20237. "B" is the second and current format of the messages.

`go-sparkplugb` implements all roles below; [LIMITATIONS.md](LIMITATIONS.md)
lists what it does not do.

## Roles and data model

Nobody connects to anybody directly. All are clients of an MQTT **broker**.

| Role | What it is |
|---|---|
| **Edge node** | a gateway or controller that publishes data |
| **Device** | something behind an edge node: a sensor, a PLC. It does not speak MQTT itself |
| **Host application** | receives the data and may send commands, such as a SCADA system |
| **Primary host** | the one host application the edge nodes wait for |

Values are **metrics**: a name, a type, a value and a time, for example
`Motor/Speed`, Float, 1480.5.

The main idea is **state**. An edge node first publishes a **birth**, which
lists every metric it has. After that it sends only what changes. If its
connection breaks, the broker publishes its **death**, so everybody knows that
the last values are old.

## On the wire

```text
TCP port 1883, or 8883 with TLS
  └─ MQTT            topic and payload
       └─ Sparkplug       topic spBv1.0/group/type/node/device
            └─ Protobuf        timestamp, sequence number, metrics
```

| Type | Sent by | Meaning |
|---|---|---|
| NBIRTH, DBIRTH | edge node | I am, or my device is, online with these metrics |
| NDATA, DDATA | edge node | these metrics changed |
| NDEATH, DDEATH | broker, edge node | the node, or the device, is offline |
| NCMD, DCMD | host | write this metric |
| STATE | host | the host application is online or offline |

| Layer | Role | Package |
|---|---|---|
| MQTT | the connection to the broker | `mqtt` |
| Topics | names in the `spBv1.0` namespace | `topic` |
| Payload | metrics in Protobuf | `payload` |
| Roles | edge node, primary host, other application | `edge`, `host`, `app` |

## A typical exchange

```mermaid
sequenceDiagram
    participant E as Edge node
    participant B as Broker
    participant H as Host
    H->>B: STATE: online
    E->>B: connect, with NDEATH as the last will
    E->>B: NBIRTH (seq 0): all metrics of the node
    B->>H: NBIRTH
    E->>B: DBIRTH (seq 1): all metrics of the device
    B->>H: DBIRTH
    E->>B: DDATA (seq 2): Speed = 1480.5
    B->>H: DDATA
    H->>B: DCMD: Speed setpoint = 1500
    B->>E: DCMD
    Note over E,B: the connection breaks
    B->>H: NDEATH: the values are stale
```

- The **last will** is an MQTT feature: the edge node leaves a message with
  the broker, which publishes it when the node disappears.
- The sequence number `seq` runs from 0 to 255 and starts again. A host that
  sees a gap has missed something and asks for a **rebirth**.
- A host that starts later also asks for a rebirth, because it did not see the
  first one.

## Terms

| Term | Meaning |
|---|---|
| Broker | the MQTT server that all clients connect to |
| Birth, death certificate | the messages that begin and end a session |
| Session | the time from a birth to the death that belongs to it |
| `seq` | the number of a message in a session |
| `bdSeq` | the number that ties a death to its birth |
| Alias | a number that replaces the name of a metric after the birth |
| Rebirth | sending the birth again, on request of a host |
| Report by exception | sending only what changed |
| Template, DataSet | a metric that is a structure, and one that is a table |
| Stale | no longer current, because the node is offline |

## Security

Sparkplug adds none of its own and relies on MQTT: TLS for the connection, a
user name and password or a certificate for the client, and rules in the
broker for who may use which topic. The rules matter. Without them, every
client of the broker can send commands or announce the death of another node.
[SECURITY.md](SECURITY.md) has the settings of this library.

## What to read next

- [README.md](README.md): install and quick starts for each role
- [LIMITATIONS.md](LIMITATIONS.md): what is not implemented
- [docs/CONFORMANCE.md](docs/CONFORMANCE.md): the requirements, one by one
- the [specification](https://sparkplug.eclipse.org/specification/), free to
  download
