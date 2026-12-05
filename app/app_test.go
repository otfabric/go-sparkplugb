// SPDX-License-Identifier: MIT

package app

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/otfabric/go-sparkplugb/mqtt"
	"github.com/otfabric/go-sparkplugb/payload"
	pb "github.com/otfabric/go-sparkplugb/proto"
	"github.com/otfabric/go-sparkplugb/topic"
)

type mockTransport struct {
	mu         sync.Mutex
	connected  bool
	published  []publishedMsg
	subscribed []subscribedTopic
	handlers   map[string]mqtt.MessageHandler
	opts       mqtt.ConnectOpts
	connectErr error
	settles    []func() // the delivery workers of the runtimes on it
	unsettled  bool     // deliveries do not wait for them (unsettle)
}

type publishedMsg struct {
	Topic   string
	Payload []byte
}

type subscribedTopic struct {
	Topic string
	QoS   byte
}

func newMockTransport() *mockTransport {
	return &mockTransport{handlers: make(map[string]mqtt.MessageHandler)}
}

func (m *mockTransport) Connect(_ context.Context, opts mqtt.ConnectOpts) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.connectErr != nil {
		return m.connectErr
	}
	m.connected = true
	m.opts = opts
	return nil
}

func (m *mockTransport) Publish(_ context.Context, t string, qos byte, retained bool, p []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.published = append(m.published, publishedMsg{t, p})
	return nil
}

func (m *mockTransport) Subscribe(_ context.Context, t string, qos byte, handler mqtt.MessageHandler) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.subscribed = append(m.subscribed, subscribedTopic{t, qos})
	m.handlers[t] = handler
	return nil
}

func (m *mockTransport) Disconnect(_ context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.connected = false
	return nil
}

func (m *mockTransport) deliver(topicStr string, data []byte) {
	m.mu.Lock()
	var handler mqtt.MessageHandler
	for sub, h := range m.handlers {
		if sub == topic.Namespace+"/#" {
			handler = h
			break
		}
		_ = sub
	}
	m.mu.Unlock()
	if handler != nil {
		handler(topicStr, data)
		m.settleAll()
	}
}

func (m *mockTransport) getPublished() []publishedMsg {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]publishedMsg, len(m.published))
	copy(out, m.published)
	return out
}

func encodeBirth(seq uint64, bdSeq uint64, metrics ...*pb.Payload_Metric) []byte {
	p := &pb.Payload{Seq: &seq}
	ts := uint64(time.Now().UnixMilli())
	p.Timestamp = &ts
	bdMetric := &pb.Payload_Metric{}
	bdMetric.Name = strPtr("bdSeq")
	dt := uint32(pb.DataType_Int64)
	bdMetric.Datatype = &dt
	bdMetric.Value = &pb.Payload_Metric_LongValue{LongValue: bdSeq}
	p.Metrics = append([]*pb.Payload_Metric{bdMetric}, metrics...)
	b, _ := payload.Encode(p)
	return b
}

func encodeData(seq uint64, metrics ...*pb.Payload_Metric) []byte {
	p := &pb.Payload{Seq: &seq, Metrics: metrics}
	ts := uint64(time.Now().UnixMilli())
	p.Timestamp = &ts
	b, _ := payload.Encode(p)
	return b
}

func encodeDeath(bdSeq uint64) []byte {
	p := &pb.Payload{}
	ts := uint64(time.Now().UnixMilli())
	p.Timestamp = &ts
	m := &pb.Payload_Metric{}
	m.Name = strPtr("bdSeq")
	dt := uint32(pb.DataType_Int64)
	m.Datatype = &dt
	m.Value = &pb.Payload_Metric_LongValue{LongValue: bdSeq}
	p.Metrics = []*pb.Payload_Metric{m}
	b, _ := payload.Encode(p)
	return b
}

func strPtr(s string) *string { return &s }

func TestNewApplicationRequiresBroker(t *testing.T) {
	_, err := New(newMockTransport(), Config{})
	if err == nil {
		t.Fatal("expected error for missing broker")
	}
}

func TestApplicationConnectDisconnect(t *testing.T) {
	mt := newMockTransport()
	a, err := New(mt, Config{BrokerURL: "tcp://localhost:1883"})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	if err := a.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if a.State() != Connected {
		t.Fatalf("expected Connected, got %s", a.State())
	}

	if err := a.Disconnect(ctx); err != nil {
		t.Fatal(err)
	}
	if a.State() != Disconnected {
		t.Fatalf("expected Disconnected, got %s", a.State())
	}
}

func TestApplicationServerURLsFallback(t *testing.T) {
	mt := newMockTransport()
	a, _ := New(mt, Config{ServerURLs: []string{"tcp://fallback:1883"}})
	closeAtEnd(t, a)

	ctx := context.Background()
	if err := a.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if mt.opts.BrokerURL != "tcp://fallback:1883" {
		t.Fatalf("expected fallback URL, got %s", mt.opts.BrokerURL)
	}
}

func TestApplicationNoSTATEPublished(t *testing.T) {
	mt := newMockTransport()
	a, _ := New(mt, Config{BrokerURL: "tcp://localhost:1883"})

	ctx := context.Background()
	a.Connect(ctx)
	defer a.Close(ctx)

	for _, msg := range mt.getPublished() {
		parsed, err := topic.Parse(msg.Topic)
		if err == nil && parsed.Type == topic.STATE {
			t.Fatal("Application must not publish STATE messages")
		}
	}
}

func TestApplicationSubscribesSparkplugNamespace(t *testing.T) {
	mt := newMockTransport()
	a, _ := New(mt, Config{BrokerURL: "tcp://localhost:1883"})

	ctx := context.Background()
	a.Connect(ctx)
	defer a.Close(ctx)

	found := false
	for _, sub := range mt.subscribed {
		if sub.Topic == topic.Namespace+"/#" {
			found = true
		}
	}
	if !found {
		t.Fatal("expected subscription to spBv1.0/#")
	}
}

func TestApplicationTracksNodeBirth(t *testing.T) {
	mt := newMockTransport()
	var birthGroup, birthNode string
	a, _ := New(mt, Config{
		BrokerURL: "tcp://localhost:1883",
		OnNodeBirth: func(g, n string, _ []*pb.Payload_Metric) {
			birthGroup = g
			birthNode = n
		},
	})

	ctx := context.Background()
	a.Connect(ctx)
	defer a.Close(ctx)

	tempMetric, _ := payload.NewMetric("temperature", pb.DataType_Double, float64(22.5))
	mt.deliver("spBv1.0/plant/NBIRTH/gw1", encodeBirth(0, 1, tempMetric))

	ns := a.GetNode("plant", "gw1")
	if ns == nil {
		t.Fatal("node not tracked")
	}
	if !ns.Online {
		t.Fatal("node should be online")
	}
	if ns.BdSeq != 1 {
		t.Fatalf("expected bdSeq=1, got %d", ns.BdSeq)
	}
	if _, ok := ns.Metrics["temperature"]; !ok {
		t.Fatal("temperature metric not stored")
	}
	if birthGroup != "plant" || birthNode != "gw1" {
		t.Fatalf("callback got group=%s node=%s", birthGroup, birthNode)
	}
}

func TestApplicationTracksNodeDeath(t *testing.T) {
	mt := newMockTransport()
	var deathCalled bool
	a, _ := New(mt, Config{
		BrokerURL: "tcp://localhost:1883",
		OnNodeDeath: func(g, n string) {
			deathCalled = true
		},
	})

	ctx := context.Background()
	a.Connect(ctx)
	defer a.Close(ctx)

	mt.deliver("spBv1.0/plant/NBIRTH/gw1", encodeBirth(0, 5))
	mt.deliver("spBv1.0/plant/NDEATH/gw1", encodeDeath(5))

	ns := a.GetNode("plant", "gw1")
	if ns == nil {
		t.Fatal("node not tracked")
	}
	if ns.Online {
		t.Fatal("node should be offline")
	}
	if !ns.Stale {
		t.Fatal("node should be stale")
	}
	if !deathCalled {
		t.Fatal("death callback not called")
	}
}

func TestApplicationNDEATHBdSeqMismatch(t *testing.T) {
	mt := newMockTransport()
	var deathCalled bool
	a, _ := New(mt, Config{
		BrokerURL: "tcp://localhost:1883",
		OnNodeDeath: func(g, n string) {
			deathCalled = true
		},
	})

	ctx := context.Background()
	a.Connect(ctx)
	defer a.Close(ctx)

	mt.deliver("spBv1.0/plant/NBIRTH/gw1", encodeBirth(0, 5))
	mt.deliver("spBv1.0/plant/NDEATH/gw1", encodeDeath(99))

	ns := a.GetNode("plant", "gw1")
	if !ns.Online {
		t.Fatal("node should still be online after bdSeq mismatch")
	}
	if deathCalled {
		t.Fatal("death callback should not be called for bdSeq mismatch")
	}
}

func TestApplicationTracksDeviceBirthDeath(t *testing.T) {
	mt := newMockTransport()
	var dbirthDev, ddeathDev string
	a, _ := New(mt, Config{
		BrokerURL: "tcp://localhost:1883",
		OnDeviceBirth: func(g, n, d string, _ []*pb.Payload_Metric) {
			dbirthDev = d
		},
		OnDeviceDeath: func(g, n, d string) {
			ddeathDev = d
		},
	})

	ctx := context.Background()
	a.Connect(ctx)
	defer a.Close(ctx)

	mt.deliver("spBv1.0/plant/NBIRTH/gw1", encodeBirth(0, 1))

	sensorMetric, _ := payload.NewMetric("rpm", pb.DataType_Int32, int32(1500))
	mt.deliver("spBv1.0/plant/DBIRTH/gw1/motor1", encodeData(1, sensorMetric))

	ns := a.GetNode("plant", "gw1")
	ds := ns.Devices["motor1"]
	if ds == nil {
		t.Fatal("device not tracked")
	}
	if !ds.Online {
		t.Fatal("device should be online")
	}
	if dbirthDev != "motor1" {
		t.Fatalf("expected motor1, got %s", dbirthDev)
	}

	mt.deliver("spBv1.0/plant/DDEATH/gw1/motor1", encodeData(2))
	if !ds.Online {
		t.Fatal("a snapshot must not change after GetNode")
	}
	ds = a.GetNode("plant", "gw1").Devices["motor1"]
	if ds.Online {
		t.Fatal("device should be offline")
	}
	if ddeathDev != "motor1" {
		t.Fatalf("expected motor1 death, got %s", ddeathDev)
	}
}

func TestApplicationNodeData(t *testing.T) {
	mt := newMockTransport()
	var dataCalled bool
	a, _ := New(mt, Config{
		BrokerURL: "tcp://localhost:1883",
		OnNodeData: func(g, n string, _ []*pb.Payload_Metric) {
			dataCalled = true
		},
	})

	ctx := context.Background()
	a.Connect(ctx)
	defer a.Close(ctx)

	tempMetric, _ := payload.NewMetric("temperature", pb.DataType_Double, float64(22.5))
	mt.deliver("spBv1.0/plant/NBIRTH/gw1", encodeBirth(0, 1, tempMetric))

	updated, _ := payload.NewMetric("temperature", pb.DataType_Double, float64(25.0))
	mt.deliver("spBv1.0/plant/NDATA/gw1", encodeData(1, updated))

	ns := a.GetNode("plant", "gw1")
	m := ns.Metrics["temperature"]
	if m.GetDoubleValue() != 25.0 {
		t.Fatalf("expected 25.0, got %f", m.GetDoubleValue())
	}
	if !dataCalled {
		t.Fatal("data callback not called")
	}
}

func TestApplicationDeviceData(t *testing.T) {
	mt := newMockTransport()
	var dataCalled bool
	a, _ := New(mt, Config{
		BrokerURL: "tcp://localhost:1883",
		OnDeviceData: func(g, n, d string, _ []*pb.Payload_Metric) {
			dataCalled = true
		},
	})

	ctx := context.Background()
	a.Connect(ctx)
	defer a.Close(ctx)

	mt.deliver("spBv1.0/plant/NBIRTH/gw1", encodeBirth(0, 1))

	rpmMetric, _ := payload.NewMetric("rpm", pb.DataType_Int32, int32(1500))
	mt.deliver("spBv1.0/plant/DBIRTH/gw1/motor1", encodeData(1, rpmMetric))

	updated, _ := payload.NewMetric("rpm", pb.DataType_Int32, int32(1600))
	mt.deliver("spBv1.0/plant/DDATA/gw1/motor1", encodeData(2, updated))

	ns := a.GetNode("plant", "gw1")
	m := ns.Devices["motor1"].Metrics["rpm"]
	if m.GetIntValue() != 1600 {
		t.Fatalf("expected 1600, got %d", m.GetIntValue())
	}
	if !dataCalled {
		t.Fatal("data callback not called")
	}
}

func TestApplicationSeqGapRequestsRebirth(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mt := newMockTransport()
		a, _ := New(mt, Config{BrokerURL: "tcp://localhost:1883"})

		ctx := context.Background()
		a.Connect(ctx)
		defer a.Close(ctx)

		mt.deliver("spBv1.0/plant/NBIRTH/gw1", encodeBirth(0, 1))
		mt.deliver("spBv1.0/plant/NDATA/gw1", encodeData(5))

		synctest.Wait() // the rebirth request

		pubs := mt.getPublished()
		found := false
		for _, p := range pubs {
			if p.Topic == "spBv1.0/plant/NCMD/gw1" {
				decoded, err := payload.Decode(p.Payload)
				if err != nil {
					t.Fatal(err)
				}
				for _, m := range decoded.Metrics {
					if m.GetName() == "Node Control/Rebirth" && m.GetBooleanValue() {
						found = true
					}
				}
			}
		}
		if !found {
			t.Fatal("expected rebirth request on seq gap")
		}
	})
}

func TestApplicationThrottlesSeqGapRebirths(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mt := newMockTransport()
		a, _ := New(mt, Config{BrokerURL: "tcp://localhost:1883"})

		ctx := context.Background()
		a.Connect(ctx)
		defer a.Close(ctx)

		mt.deliver("spBv1.0/plant/NBIRTH/gw1", encodeBirth(0, 1))
		for seq := uint64(5); seq < 10; seq++ {
			mt.deliver("spBv1.0/plant/NDATA/gw1", encodeData(seq))
		}

		synctest.Wait() // the rebirth requests

		var reqs int
		for _, p := range mt.getPublished() {
			if p.Topic == "spBv1.0/plant/NCMD/gw1" {
				reqs++
			}
		}
		if reqs != 1 {
			t.Fatalf("%d rebirth requests, want 1", reqs)
		}

		// The NBIRTH answers the request; the messages throttled while it was
		// pending may have been of this new session: one more request, then none.
		for range 2 {
			mt.deliver("spBv1.0/plant/NBIRTH/gw1", encodeBirth(0, 1))
		}
		synctest.Wait()
		reqs = 0
		for _, p := range mt.getPublished() {
			if p.Topic == "spBv1.0/plant/NCMD/gw1" {
				reqs++
			}
		}
		if reqs != 2 {
			t.Fatalf("%d rebirth requests after the NBIRTH, want 2", reqs)
		}
	})
}

func TestApplicationAppliesNextSessionDBIRTHBeforeNBIRTH(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mt := newMockTransport()
		a, _ := New(mt, Config{BrokerURL: "tcp://localhost:1883"})

		ctx := context.Background()
		a.Connect(ctx)
		defer a.Close(ctx)

		mt.deliver("spBv1.0/plant/NBIRTH/gw1", sessMsg(0, 1000, payload.BdSeqMetric(1)))
		for seq := uint64(1); seq <= 5; seq++ {
			mt.deliver("spBv1.0/plant/NDATA/gw1", sessMsg(seq, 1000))
		}
		// The node restarts; the broker delivers the DBIRTH of the new session
		// (seq 1, behind the current session's 6) before its NBIRTH.
		mt.deliver("spBv1.0/plant/DBIRTH/gw1/motor1", sessMsg(1, 1000))
		mt.deliver("spBv1.0/plant/NBIRTH/gw1", sessMsg(0, 1000, payload.BdSeqMetric(2)))

		ns := a.GetNode("plant", "gw1")
		if ns == nil || ns.BdSeq != 2 || ns.Devices["motor1"] == nil || !ns.Devices["motor1"].Online {
			t.Fatalf("node %+v: want the new session with device motor1 online", ns)
		}
		synctest.Wait() // the rebirth requests, were there any
		for _, p := range mt.getPublished() {
			if p.Topic == "spBv1.0/plant/NCMD/gw1" {
				t.Fatal("rebirth requested for a message of the next session")
			}
		}
	})
}

func TestApplicationAliasResolution(t *testing.T) {
	mt := newMockTransport()
	a, _ := New(mt, Config{BrokerURL: "tcp://localhost:1883"})

	ctx := context.Background()
	a.Connect(ctx)
	defer a.Close(ctx)

	alias := uint64(100)
	tempMetric := &pb.Payload_Metric{}
	tempMetric.Name = strPtr("temperature")
	dt := uint32(pb.DataType_Double)
	tempMetric.Datatype = &dt
	tempMetric.Alias = &alias
	tempMetric.Value = &pb.Payload_Metric_DoubleValue{DoubleValue: 22.5}

	mt.deliver("spBv1.0/plant/NBIRTH/gw1", encodeBirth(0, 1, tempMetric))

	name, ok := a.ResolveAlias("plant", "gw1", 100)
	if !ok || name != "temperature" {
		t.Fatalf("expected temperature, got %s (ok=%v)", name, ok)
	}

	_, ok = a.ResolveAlias("plant", "gw1", 999)
	if ok {
		t.Fatal("expected false for unknown alias")
	}
}

func TestApplicationSendNodeCommand(t *testing.T) {
	mt := newMockTransport()
	a, _ := New(mt, Config{BrokerURL: "tcp://localhost:1883"})

	ctx := context.Background()
	a.Connect(ctx)
	defer a.Close(ctx)

	m, _ := payload.NewMetric("Node Control/Rebirth", pb.DataType_Boolean, true)
	if err := a.SendNodeCommand(ctx, "plant", "gw1", []*pb.Payload_Metric{m}); err != nil {
		t.Fatal(err)
	}

	pubs := mt.getPublished()
	if len(pubs) == 0 {
		t.Fatal("expected publish")
	}
	if pubs[0].Topic != "spBv1.0/plant/NCMD/gw1" {
		t.Fatalf("expected NCMD topic, got %s", pubs[0].Topic)
	}
}

func TestApplicationSendDeviceCommand(t *testing.T) {
	mt := newMockTransport()
	a, _ := New(mt, Config{BrokerURL: "tcp://localhost:1883"})

	ctx := context.Background()
	a.Connect(ctx)
	defer a.Close(ctx)

	m, _ := payload.NewMetric("reset", pb.DataType_Boolean, true)
	if err := a.SendDeviceCommand(ctx, "plant", "gw1", "motor1", []*pb.Payload_Metric{m}); err != nil {
		t.Fatal(err)
	}

	pubs := mt.getPublished()
	if pubs[0].Topic != "spBv1.0/plant/DCMD/gw1/motor1" {
		t.Fatalf("expected DCMD topic, got %s", pubs[0].Topic)
	}
}

func TestApplicationNotConnectedCommand(t *testing.T) {
	mt := newMockTransport()
	a, _ := New(mt, Config{BrokerURL: "tcp://localhost:1883"})

	m, _ := payload.NewMetric("test", pb.DataType_Boolean, true)
	err := a.SendNodeCommand(context.Background(), "g", "n", []*pb.Payload_Metric{m})
	if err != ErrNotConnected {
		t.Fatalf("expected ErrNotConnected, got %v", err)
	}
}

func TestApplicationCloseIdempotent(t *testing.T) {
	mt := newMockTransport()
	a, _ := New(mt, Config{BrokerURL: "tcp://localhost:1883"})

	ctx := context.Background()
	a.Connect(ctx)
	a.Close(ctx)
	a.Close(ctx)

	if a.State() != Closed {
		t.Fatalf("expected Closed, got %s", a.State())
	}
}

func TestApplicationConnectAfterClose(t *testing.T) {
	mt := newMockTransport()
	a, _ := New(mt, Config{BrokerURL: "tcp://localhost:1883"})

	ctx := context.Background()
	a.Connect(ctx)
	a.Close(ctx)

	err := a.Connect(ctx)
	if err != ErrClosed {
		t.Fatalf("expected ErrClosed, got %v", err)
	}
}

func TestApplicationNodes(t *testing.T) {
	mt := newMockTransport()
	a, _ := New(mt, Config{BrokerURL: "tcp://localhost:1883"})

	ctx := context.Background()
	a.Connect(ctx)
	defer a.Close(ctx)

	mt.deliver("spBv1.0/plant/NBIRTH/gw1", encodeBirth(0, 1))
	mt.deliver("spBv1.0/plant/NBIRTH/gw2", encodeBirth(0, 2))

	nodes := a.Nodes()
	if len(nodes) != 2 {
		t.Fatalf("expected 2 nodes, got %d", len(nodes))
	}
}

func TestApplicationStateCallback(t *testing.T) {
	mt := newMockTransport()
	var transitions []string
	a, _ := New(mt, Config{
		BrokerURL: "tcp://localhost:1883",
		OnState: func(old, new State) {
			transitions = append(transitions, old.String()+"->"+new.String())
		},
	})

	ctx := context.Background()
	a.Connect(ctx)
	a.Disconnect(ctx)

	expected := []string{
		"disconnected->connecting",
		"connecting->connected",
		"connected->disconnected",
	}
	if len(transitions) != len(expected) {
		t.Fatalf("expected %d transitions, got %d: %v", len(expected), len(transitions), transitions)
	}
	for i, e := range expected {
		if transitions[i] != e {
			t.Fatalf("transition %d: expected %s, got %s", i, e, transitions[i])
		}
	}
}

func TestApplicationSTATEIgnored(t *testing.T) {
	mt := newMockTransport()
	a, _ := New(mt, Config{BrokerURL: "tcp://localhost:1883"})

	ctx := context.Background()
	a.Connect(ctx)
	defer a.Close(ctx)

	mt.deliver("spBv1.0/STATE/scada", []byte(`{"online":true,"timestamp":1234}`))
	// Should not panic or alter state
	if len(a.Nodes()) != 0 {
		t.Fatal("STATE should not create nodes")
	}
}

func TestApplicationRequestRebirth(t *testing.T) {
	mt := newMockTransport()
	a, _ := New(mt, Config{BrokerURL: "tcp://localhost:1883"})

	ctx := context.Background()
	a.Connect(ctx)
	defer a.Close(ctx)

	if err := a.RequestRebirth(ctx, "plant", "gw1"); err != nil {
		t.Fatal(err)
	}

	pubs := mt.getPublished()
	if len(pubs) != 1 {
		t.Fatalf("expected 1 publish, got %d", len(pubs))
	}
	decoded, _ := payload.Decode(pubs[0].Payload)
	for _, m := range decoded.Metrics {
		if m.GetName() == "Node Control/Rebirth" && m.GetBooleanValue() {
			return
		}
	}
	t.Fatal("rebirth metric not found")
}

func TestApplicationNodeReplacement(t *testing.T) {
	mt := newMockTransport()
	a, _ := New(mt, Config{BrokerURL: "tcp://localhost:1883"})

	ctx := context.Background()
	a.Connect(ctx)
	defer a.Close(ctx)

	m1, _ := payload.NewMetric("temp", pb.DataType_Double, float64(22.5))
	mt.deliver("spBv1.0/plant/NBIRTH/gw1", encodeBirth(0, 1, m1))

	m2, _ := payload.NewMetric("pressure", pb.DataType_Double, float64(1013.0))
	mt.deliver("spBv1.0/plant/NBIRTH/gw1", encodeBirth(0, 2, m2))

	ns := a.GetNode("plant", "gw1")
	if ns.BdSeq != 2 {
		t.Fatalf("expected bdSeq=2 after rebirth, got %d", ns.BdSeq)
	}
	if _, ok := ns.Metrics["temp"]; ok {
		t.Fatal("old metrics should be cleared on rebirth")
	}
	if _, ok := ns.Metrics["pressure"]; !ok {
		t.Fatal("new metric should be present")
	}
}

func TestApplicationConnectError(t *testing.T) {
	mt := newMockTransport()
	mt.connectErr = errors.New("connection refused")
	a, _ := New(mt, Config{BrokerURL: "tcp://localhost:1883"})

	err := a.Connect(context.Background())
	if err == nil {
		t.Fatal("expected connect error")
	}
	if a.State() != Disconnected {
		t.Fatalf("expected Disconnected after connect error, got %s", a.State())
	}
}

func TestApplicationNDATAWithAlias(t *testing.T) {
	mt := newMockTransport()
	a, _ := New(mt, Config{BrokerURL: "tcp://localhost:1883"})

	ctx := context.Background()
	a.Connect(ctx)
	defer a.Close(ctx)

	alias := uint64(42)
	tempMetric := &pb.Payload_Metric{}
	tempMetric.Name = strPtr("temperature")
	dt := uint32(pb.DataType_Double)
	tempMetric.Datatype = &dt
	tempMetric.Alias = &alias
	tempMetric.Value = &pb.Payload_Metric_DoubleValue{DoubleValue: 22.5}

	mt.deliver("spBv1.0/plant/NBIRTH/gw1", encodeBirth(0, 1, tempMetric))

	aliasOnly := &pb.Payload_Metric{}
	aliasOnly.Alias = &alias
	dt2 := uint32(pb.DataType_Double)
	aliasOnly.Datatype = &dt2
	aliasOnly.Value = &pb.Payload_Metric_DoubleValue{DoubleValue: 30.0}

	mt.deliver("spBv1.0/plant/NDATA/gw1", encodeData(1, aliasOnly))

	ns := a.GetNode("plant", "gw1")
	m := ns.Metrics["temperature"]
	if m.GetDoubleValue() != 30.0 {
		t.Fatalf("expected 30.0 via alias, got %f", m.GetDoubleValue())
	}
}

func TestApplicationDDATAWithAlias(t *testing.T) {
	mt := newMockTransport()
	a, _ := New(mt, Config{BrokerURL: "tcp://localhost:1883"})

	ctx := context.Background()
	a.Connect(ctx)
	defer a.Close(ctx)

	mt.deliver("spBv1.0/plant/NBIRTH/gw1", encodeBirth(0, 1))

	alias := uint64(77)
	rpmMetric := &pb.Payload_Metric{}
	rpmMetric.Name = strPtr("rpm")
	dt := uint32(pb.DataType_Int32)
	rpmMetric.Datatype = &dt
	rpmMetric.Alias = &alias
	rpmMetric.Value = &pb.Payload_Metric_IntValue{IntValue: 1500}

	mt.deliver("spBv1.0/plant/DBIRTH/gw1/motor1", encodeData(1, rpmMetric))

	aliasOnly := &pb.Payload_Metric{}
	aliasOnly.Alias = &alias
	dt2 := uint32(pb.DataType_Int32)
	aliasOnly.Datatype = &dt2
	aliasOnly.Value = &pb.Payload_Metric_IntValue{IntValue: 1800}

	mt.deliver("spBv1.0/plant/DDATA/gw1/motor1", encodeData(2, aliasOnly))

	ns := a.GetNode("plant", "gw1")
	m := ns.Devices["motor1"].Metrics["rpm"]
	if m.GetIntValue() != 1800 {
		t.Fatalf("expected 1800 via alias, got %d", m.GetIntValue())
	}
}

func TestApplicationResolveDeviceAlias(t *testing.T) {
	mt := newMockTransport()
	a, _ := New(mt, Config{BrokerURL: "tcp://localhost:1883"})

	ctx := context.Background()
	a.Connect(ctx)
	defer a.Close(ctx)

	mt.deliver("spBv1.0/plant/NBIRTH/gw1", encodeBirth(0, 1))

	alias := uint64(55)
	metric := &pb.Payload_Metric{}
	metric.Name = strPtr("voltage")
	dt := uint32(pb.DataType_Double)
	metric.Datatype = &dt
	metric.Alias = &alias
	metric.Value = &pb.Payload_Metric_DoubleValue{DoubleValue: 230.0}

	mt.deliver("spBv1.0/plant/DBIRTH/gw1/sensor1", encodeData(1, metric))

	name, ok := a.ResolveAlias("plant", "gw1", 55)
	if !ok || name != "voltage" {
		t.Fatalf("expected voltage from device alias, got %s (ok=%v)", name, ok)
	}
}

func TestApplicationDBIRTHNoNode(t *testing.T) {
	mt := newMockTransport()
	a, _ := New(mt, Config{BrokerURL: "tcp://localhost:1883"})

	ctx := context.Background()
	a.Connect(ctx)
	defer a.Close(ctx)

	mt.deliver("spBv1.0/plant/DBIRTH/unknown/dev1", encodeData(0))
	// Should not panic — silently ignored
}

func TestApplicationDDEATHNoNode(t *testing.T) {
	mt := newMockTransport()
	a, _ := New(mt, Config{BrokerURL: "tcp://localhost:1883"})

	ctx := context.Background()
	a.Connect(ctx)
	defer a.Close(ctx)

	mt.deliver("spBv1.0/plant/DDEATH/unknown/dev1", encodeData(0))
}

func TestApplicationNDATANoNode(t *testing.T) {
	mt := newMockTransport()
	a, _ := New(mt, Config{BrokerURL: "tcp://localhost:1883"})

	ctx := context.Background()
	a.Connect(ctx)
	defer a.Close(ctx)

	m, _ := payload.NewMetric("temp", pb.DataType_Double, float64(22.0))
	mt.deliver("spBv1.0/plant/NDATA/unknown", encodeData(0, m))
}

func TestApplicationDDATANoNode(t *testing.T) {
	mt := newMockTransport()
	a, _ := New(mt, Config{BrokerURL: "tcp://localhost:1883"})

	ctx := context.Background()
	a.Connect(ctx)
	defer a.Close(ctx)

	mt.deliver("spBv1.0/plant/DDATA/unknown/dev1", encodeData(0))
}

func TestApplicationDDATANoDevice(t *testing.T) {
	mt := newMockTransport()
	a, _ := New(mt, Config{BrokerURL: "tcp://localhost:1883"})

	ctx := context.Background()
	a.Connect(ctx)
	defer a.Close(ctx)

	mt.deliver("spBv1.0/plant/NBIRTH/gw1", encodeBirth(0, 1))
	mt.deliver("spBv1.0/plant/DDATA/gw1/nonexistent", encodeData(1))
}

func TestApplicationMalformedPayload(t *testing.T) {
	mt := newMockTransport()
	a, _ := New(mt, Config{
		BrokerURL: "tcp://localhost:1883",
		Logger:    &testLogger{},
	})

	ctx := context.Background()
	a.Connect(ctx)
	defer a.Close(ctx)

	garbage := []byte{0xFF, 0xFE, 0xFD}
	mt.deliver("spBv1.0/plant/NBIRTH/gw1", garbage)
	mt.deliver("spBv1.0/plant/NDEATH/gw1", garbage)
	mt.deliver("spBv1.0/plant/DBIRTH/gw1/dev1", garbage)
	mt.deliver("spBv1.0/plant/DDEATH/gw1/dev1", garbage)
	mt.deliver("spBv1.0/plant/NDATA/gw1", garbage)
	mt.deliver("spBv1.0/plant/DDATA/gw1/dev1", garbage)
}

func TestApplicationNDEATHNoNode(t *testing.T) {
	mt := newMockTransport()
	a, _ := New(mt, Config{BrokerURL: "tcp://localhost:1883"})

	ctx := context.Background()
	a.Connect(ctx)
	defer a.Close(ctx)

	mt.deliver("spBv1.0/plant/NDEATH/unknown", encodeDeath(0))
}

func TestApplicationResolveAliasNoNode(t *testing.T) {
	mt := newMockTransport()
	a, _ := New(mt, Config{BrokerURL: "tcp://localhost:1883"})

	_, ok := a.ResolveAlias("nosuch", "nonode", 1)
	if ok {
		t.Fatal("expected false for non-existent node")
	}
}

func TestApplicationWithLogger(t *testing.T) {
	mt := newMockTransport()
	logger := &testLogger{}
	a, _ := New(mt, Config{
		BrokerURL: "tcp://localhost:1883",
		Logger:    logger,
	})

	ctx := context.Background()
	a.Connect(ctx)
	a.Disconnect(ctx)
	a.settle() // the Logger's entries are the delivery worker's

	if len(logger.infos) == 0 {
		t.Fatal("expected logger info calls for state transitions")
	}
}

type testLogger struct {
	infos []string
	warns []string
}

func (l *testLogger) Debugf(format string, args ...any) {}
func (l *testLogger) Infof(format string, args ...any) {
	l.infos = append(l.infos, fmt.Sprintf(format, args...))
}
func (l *testLogger) Warnf(format string, args ...any) {
	l.warns = append(l.warns, fmt.Sprintf(format, args...))
}
func (l *testLogger) Errorf(format string, args ...any) {}

func TestStateString(t *testing.T) {
	tests := []struct {
		s    State
		want string
	}{
		{Disconnected, "disconnected"},
		{Connecting, "connecting"},
		{Connected, "connected"},
		{Closed, "closed"},
		{State(99), "unknown"},
	}
	for _, tt := range tests {
		if got := tt.s.String(); got != tt.want {
			t.Errorf("State(%d).String() = %s, want %s", tt.s, got, tt.want)
		}
	}
}

func TestApplicationConnectionLost(t *testing.T) {
	mt := newMockTransport()
	a, err := New(mt, Config{BrokerURL: "tcp://localhost:1883"})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := a.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	mt.opts.OnConnectionLost(mqtt.ErrConnectionLost)
	if a.State() != Disconnected {
		t.Fatalf("state = %s, want disconnected", a.State())
	}
	mt.opts.OnConnectionLost(mqtt.ErrConnectionLost)
	if a.State() != Disconnected {
		t.Fatalf("state = %s, want disconnected", a.State())
	}
}

func TestApplicationAppliesReorderedMessagesInSequence(t *testing.T) {
	mt := newMockTransport()
	a, _ := New(mt, Config{BrokerURL: "tcp://localhost:1883"})
	ctx := context.Background()
	_ = a.Connect(ctx)
	defer a.Close(ctx)

	x := func(v int32) *pb.Payload_Metric { m, _ := payload.NewMetric("x", pb.DataType_Int32, v); return m }
	y := func(v int32) *pb.Payload_Metric { m, _ := payload.NewMetric("y", pb.DataType_Int32, v); return m }

	// Published as NBIRTH 0, DBIRTH 1, NDATA 2, DDATA 3, NDATA 4; delivered
	// with the DBIRTH before the NBIRTH and NDATA 4 before NDATA 2.
	mt.deliver("spBv1.0/g1/DBIRTH/n1/d1", sessMsg(1, 1000, y(10)))
	mt.deliver("spBv1.0/g1/NBIRTH/n1", sessMsg(0, 1000, payload.BdSeqMetric(0), x(1)))
	mt.deliver("spBv1.0/g1/NDATA/n1", sessMsg(4, 1000, x(3)))
	mt.deliver("spBv1.0/g1/DDATA/n1/d1", sessMsg(3, 1000, y(11)))
	mt.deliver("spBv1.0/g1/NDATA/n1", sessMsg(2, 1000, x(2)))

	ns := a.GetNode("g1", "n1")
	if ns == nil || ns.Devices["d1"] == nil {
		t.Fatalf("node or device not tracked: %+v", ns)
	}
	if ns.LastSeq != 4 {
		t.Errorf("LastSeq = %d, want 4: every message applied", ns.LastSeq)
	}
	if v, _ := payload.GetValue(ns.Metrics["x"]); v != int32(3) {
		t.Errorf("x = %v, want 3 (the value of the last NDATA in sequence)", v)
	}
	if v, _ := payload.GetValue(ns.Devices["d1"].Metrics["y"]); v != int32(11) {
		t.Errorf("y = %v, want 11", v)
	}
}

func TestApplicationDropsHeldMessagesThatWaitedTooLong(t *testing.T) {
	mt := newMockTransport()
	a, _ := New(mt, Config{BrokerURL: "tcp://localhost:1883"})
	ctx := context.Background()
	_ = a.Connect(ctx)
	defer a.Close(ctx)

	x := func(v int32) *pb.Payload_Metric { m, _ := payload.NewMetric("x", pb.DataType_Int32, v); return m }
	mt.deliver("spBv1.0/g1/NBIRTH/n1", encodeBirth(0, 0, x(1)))
	mt.deliver("spBv1.0/g1/NDATA/n1", encodeData(3, x(3))) // ahead: held
	mt.deliver("spBv1.0/g1/NDATA/n1", encodeData(5, x(5))) // ahead: held

	a.mu.Lock()
	held := a.held[nodeKey("g1", "n1")]
	if len(held) != 2 {
		a.mu.Unlock()
		t.Fatalf("held %d messages, want 2", len(held))
	}
	held[1].at = time.Now().Add(-2 * heldMaxAge)
	a.mu.Unlock()

	mt.deliver("spBv1.0/g1/NDATA/n1", encodeData(1, x(10)))
	mt.deliver("spBv1.0/g1/NDATA/n1", encodeData(2, x(2)))

	ns := a.GetNode("g1", "n1")
	if ns.LastSeq != 3 {
		t.Errorf("LastSeq = %d, want 3: seq 3 applied, seq 5 dropped", ns.LastSeq)
	}
	if v, _ := payload.GetValue(ns.Metrics["x"]); v != int32(3) {
		t.Errorf("x = %v, want 3", v)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if n := len(a.held[nodeKey("g1", "n1")]); n != 0 {
		t.Errorf("%d messages still held, want 0", n)
	}
}

func TestConnectPassesCredentials(t *testing.T) {
	tr := newMockTransport()
	c, err := New(tr, Config{BrokerURL: "tcp://b:1883", Username: "u", Password: "p"})
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, c)
	if err := c.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	if tr.opts.Username != "u" || tr.opts.Password != "p" {
		t.Errorf("credentials %q, %q", tr.opts.Username, tr.opts.Password)
	}
}
