module github.com/otfabric/go-sparkplugb/interop

go 1.26.0

require github.com/otfabric/go-sparkplugb v0.0.0

require (
	github.com/eclipse/paho.mqtt.golang v1.5.1 // indirect
	github.com/gorilla/websocket v1.5.4-0.20240701034025-d67f41855da4 // indirect
	golang.org/x/net v0.62.0 // indirect
	golang.org/x/sync v0.24.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

// The library of this repository, as it is here.
replace github.com/otfabric/go-sparkplugb => ../
