// SPDX-License-Identifier: MIT

package mqtt_test

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/edge"
	"github.com/otfabric/go-sparkplugb/host"
	"github.com/otfabric/go-sparkplugb/mqtt"
	"github.com/otfabric/go-sparkplugb/payload"
	pb "github.com/otfabric/go-sparkplugb/proto"
)

// pushBroker is a broker on loopback TCP that answers CONNECT, SUBSCRIBE,
// PUBLISH and PINGREQ, records the topics its clients publish to, and
// pushes PUBLISH packets to the client that connected last.
type pushBroker struct {
	ln   net.Listener
	subs chan string

	mu        sync.Mutex
	conn      net.Conn
	published []string
	ended     int // DISCONNECTs received
}

func (b *pushBroker) disconnects() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.ended
}

func startPushBroker(t *testing.T) *pushBroker {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	b := &pushBroker{ln: ln, subs: make(chan string, 64)}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go b.serve(c)
		}
	}()
	return b
}

func (b *pushBroker) url() string { return "tcp://" + b.ln.Addr().String() }

func (b *pushBroker) serve(c net.Conn) {
	defer func() { _ = c.Close() }()
	r := bufio.NewReader(c)
	for {
		first, err := r.ReadByte()
		if err != nil {
			return
		}
		size, err := binary.ReadUvarint(r)
		if err != nil {
			return
		}
		body := make([]byte, size)
		if _, err := io.ReadFull(r, body); err != nil {
			return
		}
		var reply []byte
		switch first >> 4 {
		case 1: // CONNECT
			b.mu.Lock()
			b.conn = c
			b.mu.Unlock()
			reply = []byte{0x20, 2, 0, 0}
		case 3: // PUBLISH
			n := int(binary.BigEndian.Uint16(body))
			b.mu.Lock()
			b.published = append(b.published, string(body[2:2+n]))
			b.mu.Unlock()
			if first&0x06 != 0 {
				reply = []byte{0x40, 2, body[2+n], body[3+n]}
			}
		case 8: // SUBSCRIBE
			n := int(binary.BigEndian.Uint16(body[2:]))
			b.subs <- string(body[4 : 4+n])
			reply = []byte{0x90, 3, body[0], body[1], 1}
		case 12: // PINGREQ
			reply = []byte{0xd0, 0}
		case 14: // DISCONNECT
			b.mu.Lock()
			b.ended++
			b.mu.Unlock()
			return
		}
		if reply != nil {
			b.mu.Lock()
			_, err := c.Write(reply)
			b.mu.Unlock()
			if err != nil {
				return
			}
		}
	}
}

// push sends a QoS 0 PUBLISH of payload on topic to the client.
func (b *pushBroker) push(t *testing.T, topic string, payload []byte) {
	t.Helper()
	body := binary.BigEndian.AppendUint16(nil, uint16(len(topic)))
	body = append(body, topic...)
	body = append(body, payload...)
	pkt := binary.AppendUvarint([]byte{0x30}, uint64(len(body)))
	pkt = append(pkt, body...)
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, err := b.conn.Write(pkt); err != nil {
		t.Fatal(err)
	}
}

func (b *pushBroker) count(part string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := 0
	for _, p := range b.published {
		if strings.Contains(p, part) {
			n++
		}
	}
	return n
}

func (b *pushBroker) waitSubs(t *testing.T, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		select {
		case <-b.subs:
		case <-time.After(5 * time.Second):
			t.Fatal("no SUBSCRIBE")
		}
	}
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("%s: not within 10 s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func encodeCmd(t *testing.T, metrics ...*pb.Payload_Metric) []byte {
	t.Helper()
	b, err := payload.Encode(&pb.Payload{Metrics: metrics})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestE2E_edgeAuthorizeCommand: over Paho, a refused NCMD neither rebirths
// the node nor reaches the handler, an allowed one does, and the reports
// say which.
func TestE2E_edgeAuthorizeCommand(t *testing.T) {
	b := startPushBroker(t)
	var handled atomic.Int32
	var mu sync.Mutex
	var reports []edge.CommandReport
	n, err := edge.New(mqtt.NewPahoTransport(), edge.Config{
		GroupID: "g", EdgeNodeID: "n", BrokerURL: b.url(),
		OnNodeCmd: func(string, []*pb.Payload_Metric) { handled.Add(1) },
		AuthorizeCommand: func(_ context.Context, cmd edge.Command) error {
			if cmd.Rebirth {
				return errors.New("no rebirth")
			}
			return nil
		},
		OnCommand: func(rep edge.CommandReport) {
			mu.Lock()
			reports = append(reports, rep)
			mu.Unlock()
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	defer n.Close(ctx)
	b.waitSubs(t, 2)
	if err := n.PublishBirth(ctx, nil); err != nil {
		t.Fatal(err)
	}
	sp, _ := payload.NewMetric("setpoint", pb.DataType_Int32, int32(1))
	b.push(t, "spBv1.0/g/NCMD/n", encodeCmd(t, payload.RebirthMetric(true), sp))
	b.push(t, "spBv1.0/g/NCMD/n", encodeCmd(t, sp))
	waitUntil(t, "two reports", func() bool { mu.Lock(); defer mu.Unlock(); return len(reports) == 2 })
	if handled.Load() != 1 || b.count("/NBIRTH/") != 1 {
		t.Errorf("handled %d, NBIRTHs %d: want the allowed command only", handled.Load(), b.count("/NBIRTH/"))
	}
	if reports[0].Outcome != edge.CommandRefused || reports[1].Outcome != edge.CommandHandled {
		t.Errorf("reports %+v", reports)
	}
}

// TestE2E_edgeGoexitKeepsConnection (C10): over Paho, a handler that ends
// its goroutine with runtime.Goexit ends the node's delivery worker, not
// Paho's delivery: the node stays online on the same connection, sends no
// NDEATH and handles the next command.
func TestE2E_edgeGoexitKeepsConnection(t *testing.T) {
	b := startPushBroker(t)
	var calls atomic.Int32
	n, err := edge.New(mqtt.NewPahoTransport(), edge.Config{
		GroupID: "g", EdgeNodeID: "n", BrokerURL: b.url(),
		OnNodeCmd: func(string, []*pb.Payload_Metric) {
			if calls.Add(1) == 1 {
				runtime.Goexit()
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	defer n.Close(ctx)
	b.waitSubs(t, 2)
	if err := n.PublishBirth(ctx, nil); err != nil {
		t.Fatal(err)
	}
	sp, _ := payload.NewMetric("setpoint", pb.DataType_Int32, int32(1))
	b.push(t, "spBv1.0/g/NCMD/n", encodeCmd(t, sp))
	b.push(t, "spBv1.0/g/NCMD/n", encodeCmd(t, sp))
	waitUntil(t, "the second command", func() bool { return calls.Load() == 2 })
	if n.State() != edge.Online || b.count("/NDEATH/") != 0 || b.disconnects() != 0 {
		t.Errorf("state %s, %d NDEATHs, %d DISCONNECTs: want the connection kept", n.State(), b.count("/NDEATH/"), b.disconnects())
	}
}

// TestE2E_edgeBlockedHandlerHoldsNoDelivery (C1, SPB-2): over Paho, while a
// command handler blocks, Paho's delivery goes on: the next command, which
// asks for a rebirth, is decided and its NBIRTH published, and its handler
// runs once the first returns.
func TestE2E_edgeBlockedHandlerHoldsNoDelivery(t *testing.T) {
	b := startPushBroker(t)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	var calls atomic.Int32
	n, err := edge.New(mqtt.NewPahoTransport(), edge.Config{
		GroupID: "g", EdgeNodeID: "n", BrokerURL: b.url(),
		OnNodeCmd: func(string, []*pb.Payload_Metric) {
			calls.Add(1)
			once.Do(func() { close(entered); <-release })
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	defer n.Close(ctx)
	defer close(release)
	b.waitSubs(t, 2)
	if err := n.PublishBirth(ctx, nil); err != nil {
		t.Fatal(err)
	}
	sp, _ := payload.NewMetric("setpoint", pb.DataType_Int32, int32(1))
	b.push(t, "spBv1.0/g/NCMD/n", encodeCmd(t, sp))
	<-entered
	b.push(t, "spBv1.0/g/NCMD/n", encodeCmd(t, payload.RebirthMetric(true), sp))
	waitUntil(t, "the rebirth while the handler blocks", func() bool { return b.count("/NBIRTH/") == 2 })
	if n.State() != edge.Online || calls.Load() != 1 {
		t.Errorf("state %s, %d calls while the first blocks", n.State(), calls.Load())
	}
	release <- struct{}{}
	waitUntil(t, "the second handler", func() bool { return calls.Load() == 2 })
}

// TestE2E_hostBlockedCallbackHoldsNoDelivery (C1, SPB-2, the scenario of
// the gap assessment's probe): over Paho, while the host's OnNodeData blocks,
// Paho's delivery goes on and the host applies the next messages; their
// callbacks run once the first returns.
func TestE2E_hostBlockedCallbackHoldsNoDelivery(t *testing.T) {
	b := startPushBroker(t)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	var calls atomic.Int32
	h, err := host.New(mqtt.NewPahoTransport(), host.Config{
		HostID: "h", BrokerURL: b.url(),
		OnNodeData: func(string, string, []*pb.Payload_Metric) {
			calls.Add(1)
			once.Do(func() { close(entered); <-release })
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := h.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	defer h.Close(ctx)
	defer close(release)
	msg := func(seq uint64, metrics ...*pb.Payload_Metric) []byte {
		p := payload.NewPayload(seq)
		p.Metrics = metrics
		b, err := payload.Encode(p)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	b.push(t, "spBv1.0/g/NBIRTH/n", msg(0, payload.BdSeqMetric(0)))
	b.push(t, "spBv1.0/g/NDATA/n", msg(1))
	<-entered
	for seq := uint64(2); seq < 6; seq++ {
		b.push(t, "spBv1.0/g/NDATA/n", msg(seq))
	}
	waitUntil(t, "the messages after the blocked callback", func() bool {
		ns := h.GetNode("g", "n")
		return ns != nil && ns.LastSeq == 5
	})
	if h.State() != host.Connected || calls.Load() != 1 {
		t.Errorf("state %s, %d calls while the first blocks", h.State(), calls.Load())
	}
	release <- struct{}{}
	waitUntil(t, "the callbacks after it", func() bool { return calls.Load() == 5 })
}

// TestE2E_hostAuthorizeNode: over Paho, the host refuses the messages of an
// edge node its AuthorizeNode does not admit: no rebirth request goes out
// to it, and it is not tracked; an admitted one is.
func TestE2E_hostAuthorizeNode(t *testing.T) {
	b := startPushBroker(t)
	var mu sync.Mutex
	var events []sparkplugb.NodeEvent
	h, err := host.New(mqtt.NewPahoTransport(), host.Config{
		HostID: "h", BrokerURL: b.url(),
		AuthorizeNode: func(_ context.Context, req sparkplugb.NodeRequest) error {
			if req.EdgeNodeID != "known" {
				return errors.New("not ours")
			}
			return nil
		},
		OnNodeEvent: func(e sparkplugb.NodeEvent) {
			mu.Lock()
			events = append(events, e)
			mu.Unlock()
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := h.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	defer h.Close(ctx)
	data := func(seq uint64) []byte {
		p, _ := payload.Encode(payload.NewPayload(seq))
		return p
	}
	b.push(t, "spBv1.0/g/NDATA/stranger", data(1))
	b.push(t, "spBv1.0/g/NDATA/known", data(1))
	waitUntil(t, "a rebirth request to the admitted node", func() bool { return b.count("/NCMD/known") == 1 })
	// The edge nodes are decided each in its own lane, in either order, and
	// the rebirth request's event can come before the other node's
	// decision: wait for a decision of each.
	kinds := map[string]sparkplugb.NodeEventKind{}
	waitUntil(t, "a decision for each edge node", func() bool {
		mu.Lock()
		defer mu.Unlock()
		for _, e := range events {
			if e.Kind == sparkplugb.EventNodeRefused || e.Kind == sparkplugb.EventNodeAllowed {
				kinds[e.EdgeNodeID] = e.Kind
			}
		}
		return len(kinds) == 2
	})
	if b.count("/NCMD/stranger") != 0 {
		t.Error("a rebirth request to a refused edge node")
	}
	mu.Lock()
	defer mu.Unlock()
	if kinds["stranger"] != sparkplugb.EventNodeRefused || kinds["known"] != sparkplugb.EventNodeAllowed {
		t.Errorf("events %+v", events)
	}
}
