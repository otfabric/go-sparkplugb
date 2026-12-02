// SPDX-License-Identifier: MIT

package mqtt5

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/edge"
	"github.com/otfabric/go-sparkplugb/host"
	"github.com/otfabric/go-sparkplugb/payload"
	pb "github.com/otfabric/go-sparkplugb/proto"
)

// TestE2E_edgeAndHost runs an edge node and a host application over the
// transport, through the fake broker: the host's STATE reaches the edge
// (retained), the births and data reach the host with the edge's User
// Properties as unverified claims, resolved for the host's decision, an
// intentional disconnect sends NDEATH and a DISCONNECT 0x04, whose will the
// host does not count as a second death, and a dropped edge node's will
// carries its User Properties.
func TestE2E_edgeAndHost(t *testing.T) {
	b := startFakeBroker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var mu sync.Mutex
	var seen []string
	add := func(s string) {
		mu.Lock()
		seen = append(seen, s)
		mu.Unlock()
	}
	saw := func(s string) func() bool {
		return func() bool { mu.Lock(); defer mu.Unlock(); return slices.Contains(seen, s) }
	}
	var obs observed
	ht := &Transport{OnMessage: obs.add, ResolveIdentity: func(m Metadata) (Identity, error) {
		for _, c := range m.Claims {
			if c.Key == "x-publisher" {
				return Identity{Name: c.Value, Trust: c.Trust}, nil
			}
		}
		return Identity{}, nil
	}}
	var decided []sparkplugb.PublisherIdentity
	h, err := host.New(ht, host.Config{
		HostID: "h", BrokerURL: b.url(), ClientID: "host",
		AuthorizeNode: func(_ context.Context, req sparkplugb.NodeRequest) error {
			mu.Lock()
			decided = append(decided, req.Publisher)
			mu.Unlock()
			return req.Publisher.Require(TrustUnverifiedClaim)
		},
		OnNodeBirth: func(_, n string, _ []*pb.Payload_Metric) { add("NBIRTH/" + n) },
		OnNodeData:  func(_, n string, _ []*pb.Payload_Metric) { add("NDATA/" + n) },
		OnNodeDeath: func(_, n string) { add("NDEATH/" + n) },
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := h.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	defer h.Close(ctx)

	newEdge := func(id string) *edge.Node {
		et := New()
		et.UserProperties = []UserProperty{{"x-publisher", id}}
		n, err := edge.New(et, edge.Config{GroupID: "g", EdgeNodeID: id, BrokerURL: b.url(), ClientID: id, PrimaryHostID: "h"})
		if err != nil {
			t.Fatal(err)
		}
		if err := n.Connect(ctx); err != nil {
			t.Fatal(err)
		}
		waitUntil(t, id+" online", func() bool { return n.State() == edge.Online })
		m, err := payload.NewMetric("v", pb.DataType_Int32, int32(1))
		if err != nil {
			t.Fatal(err)
		}
		if err := n.PublishBirth(ctx, []*pb.Payload_Metric{m}); err != nil {
			t.Fatal(err)
		}
		return n
	}

	n := newEdge("e1")
	waitUntil(t, "the NBIRTH at the host", saw("NBIRTH/e1"))
	m, _ := payload.NewMetric("v", pb.DataType_Int32, int32(2))
	if err := n.PublishNodeData(ctx, []*pb.Payload_Metric{m}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the NDATA at the host", saw("NDATA/e1"))
	before := len(b.disconnects())
	if err := n.Close(ctx); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the NDEATH at the host", saw("NDEATH/e1"))
	waitUntil(t, "the edge's DISCONNECT", func() bool { return len(b.disconnects()) == before+1 })
	if d := b.disconnects(); d[len(d)-1] != 0x04 {
		t.Errorf("DISCONNECT reason code 0x%02X, want 0x04", d[len(d)-1])
	}
	// The broker publishes the will, the same NDEATH: the host sees it and
	// reports one death.
	waitUntil(t, "the will of e1", func() bool {
		n := 0
		for _, msg := range obs.wait(t, 1) {
			if msg.Topic == "spBv1.0/g/NDEATH/e1" {
				n++
			}
		}
		return n == 2
	})
	mu.Lock()
	deaths := 0
	for _, s := range seen {
		if s == "NDEATH/e1" {
			deaths++
		}
	}
	want := sparkplugb.PublisherIdentity{
		Result:   sparkplugb.IdentityResolved,
		Identity: Identity{Name: "e1", Trust: TrustUnverifiedClaim},
		Source:   SourceUserProperty,
	}
	if deaths != 1 || len(decided) == 0 || decided[0] != want {
		t.Errorf("deaths %d, decisions %+v; want 1 death and the NBIRTH decided for %+v", deaths, decided, want)
	}
	mu.Unlock()

	var birth *Message
	for _, msg := range obs.wait(t, 3) {
		if msg.Topic == "spBv1.0/g/NBIRTH/e1" {
			birth = &msg
			break
		}
	}
	if birth == nil || birth.Identity != (Identity{Name: "e1", Trust: TrustUnverifiedClaim}) {
		t.Fatalf("the NBIRTH observed as %+v", birth)
	}

	// A dropped edge node: the broker publishes its will, with the User
	// Properties of the transport.
	n2 := newEdge("e2")
	defer n2.Close(ctx)
	waitUntil(t, "the NBIRTH of e2", saw("NBIRTH/e2"))
	b.mu.Lock()
	for c := range b.clients {
		if c.id == "e2" {
			_ = c.c.Close()
		}
	}
	b.mu.Unlock()
	waitUntil(t, "the will of e2", saw("NDEATH/e2"))
	var will *Message
	for _, msg := range obs.wait(t, 1) {
		if msg.Topic == "spBv1.0/g/NDEATH/e2" {
			will = &msg
		}
	}
	if will == nil || will.Identity.Name != "e2" || will.Identity.Trust != TrustUnverifiedClaim {
		t.Errorf("the will observed as %+v", will)
	}
}

// TestE2E_edgeDisconnectBeforeBirth: an edge node that closes before its
// NBIRTH sends a DISCONNECT with reason code 0x04 and no NDEATH of its own,
// and the broker publishes the will. Sparkplug B 3.0.0, 6.4.25 (printed page
// 93), tck-id-payloads-ndeath-will-message-publisher-disconnect-mqtt50,
// makes no exception before the NBIRTH.
func TestE2E_edgeDisconnectBeforeBirth(t *testing.T) {
	b := startFakeBroker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var got received
	sub := New()
	connect(t, sub, opts(b, "sub", nil))
	defer func() { _ = sub.Disconnect(ctx) }()
	subscribe(t, sub, "spBv1.0/g/NDEATH/e", got.handler)

	n, err := edge.New(New(), edge.Config{GroupID: "g", EdgeNodeID: "e", BrokerURL: b.url(), ClientID: "e"})
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	before := len(b.disconnects())
	if err := n.Close(ctx); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the edge's DISCONNECT", func() bool { return len(b.disconnects()) == before+1 })
	if d := b.disconnects(); d[len(d)-1] != 0x04 {
		t.Errorf("DISCONNECT reason code 0x%02X, want 0x04", d[len(d)-1])
	}
	waitUntil(t, "the will", func() bool { return got.count() == 1 })
	for _, p := range b.published() {
		if p.Topic == "spBv1.0/g/NDEATH/e" || p.Topic == "spBv1.0/g/NBIRTH/e" {
			t.Errorf("the edge node published %s", p.Topic)
		}
	}
}
