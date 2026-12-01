# ADR 0001: An MQTT 5 transport on Eclipse Paho, in a module of its own

- Status: Accepted (maintainer, 2026-11-30: dependency approved, no custom client)
- Date: 2026-12-01

## Context

go-sparkplugb speaks MQTT 3.1.1 through Eclipse Paho (`github.com/eclipse/paho.mqtt.golang`, `mqtt.PahoTransport`). The policy 1.7 review deferred "a publisher identity (MQTT 5)" (otfabric/engineering `audit/reviews/policy-1.7/go-sparkplugb.md`, Deferred): MQTT 3.1.1 tells a subscriber nothing about who published a message, so the Group, Edge Node and Device IDs of a topic are claims (SECURITY.md, "Identity"). MQTT 5 adds message properties, among them User Properties, which a broker forwards unchanged (MQTT 5.0, 3.3.2.3.7). That is metadata, not authentication: any client allowed to publish can set any User Property.

The maintainer decided on 2026-11-30:

- github.com/eclipse/paho.golang v0.24.0 as an optional MQTT 5 dependency, after dependency and licence review, with this ADR; no custom MQTT client.
- The MQTT 3.1.1 transport stays; the MQTT 5 transport is separate, so that consumers that do not use it do not pull the dependency; no forced migration.
- A typed trust classification: topic IDs are claimed logical identity; a publisher-supplied User Property is an unverified claim; broker-attested metadata is a trusted intermediary's assertion only under an explicit broker contract the application configures; a validated signature is verified only once a separately defined mechanism exists, and none does today.
- Typed message metadata and an application-owned identity-resolution hook. Topics and payloads do not change; MQTT 5 is not advertised as a Sparkplug conformance enhancement.

AGENTS.md rule 5 asks for an ADR for a new runtime dependency, and otfabric/engineering `standards/go.md` (Dependencies) asks that a library's third-party runtime dependency be justified in one.

## Decision

### A nested module

The transport is the module `github.com/otfabric/go-sparkplugb/mqtt5` in `mqtt5/` (package `mqtt5`), with its own `go.mod`, tagged `mqtt5/vX.Y.Z` and released by the Release workflow with `module: mqtt5` (`go-package-release.yml` `module-dir`, otfabric/engineering ADR-0017, rule 6). Its first version is `mqtt5/v0.1.0`.

- A package inside the root module would put paho.golang into the `go.mod` of every consumer of go-sparkplugb, and into their module graph, whether they import it or not. A nested module keeps the root `go.mod` unchanged: a program that does not import `mqtt5` does not require, download or build paho.golang. This is the pattern of otfabric/engineering ADR-0009 (bundled CLIs) and of go-ieee20305's `tlsccm` module.
- The repository already has a nested module, `interop/`, which shows that the layout works with the Makefile (`GOWORK=off`) and CI. `mqtt5/go.mod` requires the published root module (v0.9.0 today), without a `replace`, as the organisation's other nested modules do: the release gate (gorelease in `go-package-release.yml`) fails on a module whose `go.mod` replaces a requirement with a directory, since `go.sum` then lacks the sums of the published version. The transport uses only API that v0.9.0 has: `mqtt.Transport`, `mqtt.ConnectOpts`, `mqtt.MessageHandler`, `mqtt.ErrConnectionLost`, `topic.Parse`, `sparkplugb.Logger` and `sparkplugb.ErrCallbackExited`.
- CI: `ci.yaml` calls the shared `go-ci.yml` a second time with `module-dir: mqtt5` (lint, vet, tests with `-race` on Go 1.26 and 1.27, govulncheck, fuzz smoke, a 90 % coverage gate, its own Codecov upload), against the published root version. `make check` runs `make test-mqtt5`. The interop module replaces both the root module and the transport with this tree (`replace ../` and `../mqtt5`), so `TestMQTT5` runs the transport against the root as it is in the pull request.

### The client: github.com/eclipse/paho.golang v0.24.0

The transport implements `mqtt.Transport` on the low-level `paho` package (`paho.Client`), not on `autopaho`: Sparkplug needs the runtime to own reconnection (a new `bdSeq`, the will, the births), which `mqtt.Transport` already models, as docs/RESEARCH.md (section 7) records. The transport dials TCP or TLS itself and hands paho the connection.

| Property | Finding |
|---|---|
| Version | v0.24.0, published 2026-10-28 (`go list -m -json github.com/eclipse/paho.golang@v0.24.0`); `go 1.26.0` in its go.mod, the same as ours |
| Project | Eclipse Paho, the Eclipse Foundation project of the MQTT 3.1.1 client go-sparkplugb already uses; vulnerabilities are reported under the Eclipse Foundation Vulnerability Reporting Policy (its SECURITY.md) |
| Licence | the module's LICENSE: Eclipse Public License 2.0 and Eclipse Distribution License 1.0; the source files: `SPDX-License-Identifier: EPL-2.0 OR BSD-3-Clause`. Two files the transport compiles (`paho/topic_alias.go`, `paho/session/state/state.go`) say `(EPL-2.0 OR BSD-3-Clause) AND CC0-1.0`: their AI-generated portions are dedicated to the public domain |
| Packages compiled | `paho`, `paho/log`, `paho/session`, `paho/session/state`, `paho/store/memory`, `packets` (`go list -deps`): each imports only the standard library and these |
| Transitive modules | none in the build. paho.golang's go.mod requires `github.com/gorilla/websocket` v1.5.3 and `golang.org/x/net` v0.58.0 (for `autopaho`), and testify, go-cmp, goleak and yaml.v3 for its own tests; none of their packages is compiled into `mqtt5`. `mqtt5/go.sum` also has checksums of testify, go-cmp, go-spew, go-difflib and yaml.v3, which paho.golang's go.mod names for its own tests; no package of theirs is built. The other modules of `mqtt5/go.mod` are the root module's own (paho.mqtt.golang, gorilla/websocket, golang.org/x/net, golang.org/x/sync, protobuf) |

**Licence compatibility.** go-sparkplugb is MIT (LICENSE, REPO-001). The transport depends on paho.golang as a Go module and copies none of its source. paho.golang is offered under EPL-2.0 or under the EDL-1.0, which is the BSD 3-Clause licence (SPDX `BSD-3-Clause`); under the BSD-3-Clause option it combines with MIT code without conditions beyond keeping its notice in redistributions of source or binaries. The repository already depends on paho.mqtt.golang under the same dual licence (docs/LICENSING.md), and keeps EPL-2.0 for the Tahu Protobuf schema in `proto/`. CC0-1.0 adds no condition. Nothing changes the licence of go-sparkplugb or of the `mqtt5` module, which is MIT (`mqtt5/LICENSE`). docs/LICENSING.md lists the dependency; a binary that includes the transport carries paho.golang's notice like that of paho.mqtt.golang.

**Vulnerability tracking.** govulncheck runs on the `mqtt5` module in CI (`go-ci.yml` `run-govulncheck`) and in `make test-mqtt5`; on 2026-12-01 it reports no vulnerability at v0.24.0. govulncheck reads the Go vulnerability database (vuln.go.dev), which covers every public Go module, and reports the vulnerable code that the transport reaches. A new paho.golang version is taken in a pull request that runs the `mqtt5` CI and the interop suite (TestMQTT5) on the four pinned brokers, with a RELEASE.md section in `mqtt5/RELEASE.md`.

### Why not a custom MQTT 5 client

The maintainer ruled it out, and the reasons stand on their own:

- The transport parses the broker's packets, which are input from the network. An MQTT 5 codec has properties of seven encodings, variable byte integers, reason codes on every acknowledgement, topic aliases, flow control (Receive Maximum), enhanced authentication and session state; writing and fuzzing that is a project of its own, and a new parser of untrusted input is new attack surface.
- Sparkplug gains nothing from a second implementation: the transport only connects, publishes, subscribes and reads properties.
- paho.golang is maintained by the Eclipse project of the MQTT 3.1.1 client this library already depends on.

### What the transport exposes

- `Transport`, an `mqtt.Transport`: CONNECT with Clean Start and Session Expiry Interval 0 (what Sparkplug B 3.0.0 asks of MQTT 5 clients; `CleanSession: false` is refused), the will with the transport's User Properties, DISCONNECT with reason code 0x00, the ordering and connection-loss contract of `mqtt.Transport` as `PahoTransport` keeps it.
- `Transport.UserProperties`, sent with every PUBLISH and the will.
- `Metadata`: the PUBLISH properties of MQTT 5.0 (3.3.2.3), the User Properties in order, the parsed Sparkplug topic, and `Claims`, each with a `Trust`: `TrustClaimed` (topic IDs), `TrustUnverifiedClaim` (a User Property), `TrustBrokerAttested` (a User Property whose key a `BrokerContract` names, present once), `TrustVerified` (never assigned).
- `Transport.ResolveIdentity`, the application's resolution of the publisher, and `Transport.OnMessage`, which receives the `Metadata` with the resolved `Identity`. A resolver cannot raise trust: `TrustBrokerAttested` needs an attested claim, `TrustVerified` is refused (`ErrUnsupportedTrust`); a failure, a panic or an unsupported trust gives no identity.

The runtimes (`edge`, `host`, `app`) do not change: their decision points see the claimed IDs of the topic as before. An application that wants the resolved identity in a decision reads it in `OnMessage`, which runs on the transport's goroutine just before the runtime's handler for the same message.

## Consequences

- Programs that do not import `mqtt5` see no change: the root `go.mod` and API are unchanged.
- Two release lines: `vX.Y.Z` for the root module (RELEASE.md), `mqtt5/vX.Y.Z` for the transport (`mqtt5/RELEASE.md`). A change of the root API that the transport needs ships in a root release first; a follow-up pull request then moves the requirement of `mqtt5/go.mod` to that release.
- The interop suite runs the edge node, host application and application over MQTT 5 against every reference on the baseline fixture and every broker, and checks User Properties as the brokers forward them (`interop/mqtt5_test.go`). Those runs show that the transport carries Sparkplug; they are not a conformance claim.
- Not in the transport (LIMITATIONS.md): WebSocket brokers, sessions that outlive a connection, DISCONNECT with reason code 0x04 (`mqtt.Transport.Disconnect` has no reason; docs/CONFORMANCE.md keeps tck-id-message-flow-edge-node-termination-mqtt5 at N), enhanced authentication, outbound topic aliases, a limit on the size of an inbound packet. No end-to-end publisher authentication exists, with this transport or without it.

## Update (v0.10.0, 2026-12-01)

The maintainer decided on 2026-12-01 to close two of the gaps above with optional transport capabilities in the root module, leaving `mqtt.Transport` unchanged:

- `mqtt.WillDisconnecter`: the edge node sends its DISCONNECT with reason code 0x04 through a transport that implements it (tck-id-payloads-ndeath-will-message-publisher-disconnect-mqtt50; INTEROPERABILITY.md, "Disconnect and the will").
- `mqtt.IdentitySubscriber`: the decision points of the runtimes are told the resolved publisher identity (`sparkplugb.PublisherIdentity`). `Trust`, `ClaimSource` and `Identity` move to the root package, which the transport aliases, so that there is one identity model.

`mqtt5.Transport` implements both from mqtt5/v0.2.0, which requires root v0.10.0, as the second consequence above describes; mqtt5/v0.1.0 behaves as this ADR says.
