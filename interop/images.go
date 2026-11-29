// SPDX-License-Identifier: MIT

package interop

// InteropRelease is the release of otfabric/sparkplugb-interop the images
// below come from. Moving to another release means changing these constants;
// the Interop workflow pins the same references (TestWorkflowPins).
const InteropRelease = "v0.4.3"

// The reference implementations, as container images that follow the
// sparkplugb-interop container contract, pinned by digest. The environment
// variable named beside each overrides it (a local build or a candidate); an
// empty value leaves the adapter out.
const (
	// TahuImage is Eclipse Tahu (Java), edge node and host application.
	// Override: SPARKPLUGB_INTEROP_TAHU_IMAGE.
	TahuImage = "ghcr.io/otfabric/sparkplugb-interop-tahu:" + InteropRelease + "@sha256:c9a0783f0342ce4934d5a14cb920881a49b14948ac9dd3a6fac2196f4d62065a"
	// PysparkplugImage is pysparkplug (Python), edge node and host application.
	// Override: SPARKPLUGB_INTEROP_PYSPARKPLUG_IMAGE.
	PysparkplugImage = "ghcr.io/otfabric/sparkplugb-interop-pysparkplug:" + InteropRelease + "@sha256:ea1329d80bdfb8908c0bc0ce369724a12acf63a5f1a28961d2747ea3fd939813"
	// SparkplugNetImage is SparkplugNet (C#), edge node and host application.
	// Override: SPARKPLUGB_INTEROP_SPARKPLUGNET_IMAGE.
	SparkplugNetImage = "ghcr.io/otfabric/sparkplugb-interop-sparkplugnet:" + InteropRelease + "@sha256:29b91f582ac3d74e62e83921a1dacb8ebc066e4495f4233006bd0680b7ce0af2"
	// SradImage is srad (Rust), edge node and host application.
	// Override: SPARKPLUGB_INTEROP_SRAD_IMAGE.
	SradImage = "ghcr.io/otfabric/sparkplugb-interop-srad:" + InteropRelease + "@sha256:b04dff9a4caca39589dbdcf9df170a456f9c552c66953ac97a23009ff2c887d4"
	// TahuJSImage is Eclipse Tahu sparkplug-client (JavaScript), edge node.
	// Override: SPARKPLUGB_INTEROP_TAHU_JS_IMAGE.
	TahuJSImage = "ghcr.io/otfabric/sparkplugb-interop-tahu-js:" + InteropRelease + "@sha256:c834c2d842d0982b9f8adc84d856742053f0dacabec8187abf124d7abf9b4eeb"
	// SparkplugHostImage is sparkplughost (Go), host application.
	// Override: SPARKPLUGB_INTEROP_SPARKPLUGHOST_IMAGE.
	SparkplugHostImage = "ghcr.io/otfabric/sparkplugb-interop-sparkplughost:" + InteropRelease + "@sha256:925ae05e5872d515367953385a27981939c520b80c81aaaa1ee16578ad838c46"
)

// There is no default image of go-sparkplugb itself (sparkplugb-interop's
// otfabric adapter, ghcr.io/otfabric/sparkplugb-interop-otfabric): it runs only
// when SPARKPLUGB_INTEROP_OTFABRIC_IMAGE names one, as the Self-interop
// workflow does with :latest. A pass against it is not independent evidence.

// The MQTT brokers, pinned by multi-arch digest as sparkplugb-interop
// InteropRelease pins them (its manifest.json). Override with the variable
// named beside each.
const (
	// MosquittoImage is Eclipse Mosquitto 2.1.4.
	// Override: SPARKPLUGB_INTEROP_MOSQUITTO_IMAGE.
	MosquittoImage = "docker.io/library/eclipse-mosquitto:2.1.4-alpine@sha256:fa12172a051310efe5bcb7a6a11b77bd5faacb82cbacd7742aa758bf024fd8e4"
	// HiveMQCEImage is HiveMQ Community Edition 2026.5.
	// Override: SPARKPLUGB_INTEROP_HIVEMQ_CE_IMAGE.
	HiveMQCEImage = "docker.io/hivemq/hivemq-ce:2026.5@sha256:bac6d4d1d815bffe4bc9a7fca8d06ea12b32d34f84ef2f1851ff4548560ee67b"
	// EMQXImage is EMQX 6.3.3.
	// Override: SPARKPLUGB_INTEROP_EMQX_IMAGE.
	EMQXImage = "docker.io/emqx/emqx:6.3.3@sha256:54778dba62a5cbcb03ca381c9bceb3d8a87cab9e3da155ed3607d994454df900"
	// NanoMQImage is NanoMQ 0.25.7.
	// Override: SPARKPLUGB_INTEROP_NANOMQ_IMAGE.
	NanoMQImage = "docker.io/emqx/nanomq:0.25.7@sha256:ed5a9bb892f58e59aa4e47a9932fb7e056f5ae57ba201414c793b8c961587784"
)
