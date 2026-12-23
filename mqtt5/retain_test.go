// SPDX-License-Identifier: MIT

package mqtt5

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/packets"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/edge"
	"github.com/otfabric/go-sparkplugb/mqtt"
	"github.com/otfabric/go-sparkplugb/payload"
	pb "github.com/otfabric/go-sparkplugb/proto"
)

// heapMiB is the heap in use, in MiB, once what is unreachable is freed.
func heapMiB() int {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int(m.HeapAlloc >> 20)
}

// userIdentity resolves a publisher from the User Property "user".
func userIdentity(m Metadata) (Identity, error) {
	for _, c := range m.Claims {
		if c.Key == "user" {
			return Identity{Name: c.Value, Trust: c.Trust}, nil
		}
	}
	return Identity{}, errUnknown
}

// A ResolveFunc that a runtime keeps holds the Metadata of its message, not
// the payload, and still resolves the publisher.
func TestResolveFuncDoesNotHoldThePayload(t *testing.T) {
	const messages, size = 100, 1 << 20
	b := startFakeBroker(t)
	tr := &Transport{ResolveIdentity: userIdentity}
	connect(t, tr, opts(b, "sub", nil))
	var mu sync.Mutex
	var kept []mqtt.ResolveFunc
	count := func() int { mu.Lock(); defer mu.Unlock(); return len(kept) }
	if err := tr.SubscribeIdentity(context.Background(), "t/+", 0, func(_ string, _ []byte, resolve mqtt.ResolveFunc) {
		mu.Lock()
		defer mu.Unlock()
		kept = append(kept, resolve)
	}); err != nil {
		t.Fatal(err)
	}
	before := heapMiB()
	data := make([]byte, size)
	for range messages {
		b.inject("t/x", data, packets.User{Key: "user", Value: "u1"})
	}
	waitUntil(t, "every message at the handler", func() bool { return count() == messages })
	if grown := heapMiB() - before; grown > messages/4 {
		t.Errorf("%d kept ResolveFuncs of messages of 1 MiB hold %d MiB", messages, grown)
	}
	for _, resolve := range kept {
		if p := resolve(); p.Result != sparkplugb.IdentityResolved || p.Identity.Name != "u1" {
			t.Fatalf("publisher %+v", p)
		}
	}
}

// A runtime does not get to keep more Metadata of a message than
// MaxPublisherMetadataBytes: its publisher has failed, unasked. OnMessage
// gets the message and its Identity.
func TestPublisherMetadataBound(t *testing.T) {
	many := make([]packets.User, MaxPublisherMetadataBytes/userPropertySize)
	for _, tc := range []struct {
		name  string
		extra []packets.User
		fails bool
	}{
		{"fits", []packets.User{{Key: "k", Value: strings.Repeat("v", MaxPublisherMetadataBytes/2)}}, false},
		{"a large value", []packets.User{{Key: "k", Value: strings.Repeat("v", MaxPublisherMetadataBytes)}}, true},
		{"many empty properties", many, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := startFakeBroker(t)
			var obs observed
			tr := &Transport{ResolveIdentity: userIdentity, OnMessage: obs.add}
			connect(t, tr, opts(b, "sub", nil))
			got := make(chan mqtt.ResolveFunc, 1)
			if err := tr.SubscribeIdentity(context.Background(), "t/+", 0, func(_ string, _ []byte, resolve mqtt.ResolveFunc) {
				got <- resolve
			}); err != nil {
				t.Fatal(err)
			}
			b.inject("t/x", nil, append([]packets.User{{Key: "user", Value: "u1"}}, tc.extra...)...)
			p := (<-got)()
			if tc.fails != (p.Result == sparkplugb.IdentityFailed) || tc.fails != errors.Is(p.Err, ErrMetadataTooLarge) {
				t.Errorf("publisher %v, %v", p.Result, p.Err)
			}
			if m := obs.wait(t, 1)[0]; m.Identity.Name != "u1" || m.IdentityErr != nil {
				t.Errorf("OnMessage got %+v, %v", m.Identity, m.IdentityErr)
			}
		})
	}
}

// An edge node over the transport whose OnCommand blocks does not keep the
// payloads of the commands it has yet to report.
func TestBlockedReportsDoNotHoldThePayloads(t *testing.T) {
	const messages, size = 100, 1 << 20
	b := startFakeBroker(t)
	release := make(chan struct{})
	var once sync.Once
	open := func() { once.Do(func() { close(release) }) }
	defer open()
	tr := &Transport{ResolveIdentity: userIdentity}
	reports := make(chan edge.CommandReport, messages)
	n, err := edge.New(tr, edge.Config{GroupID: "g", EdgeNodeID: "e", BrokerURL: b.url(), ClientID: "e", OnCommand: func(r edge.CommandReport) {
		<-release
		reports <- r
	}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	defer n.Close(ctx)
	// Another subscriber of the transport tells when a command was handled:
	// its handler runs after the node's, which subscribed first.
	var handled atomic.Int64
	subscribe(t, tr, "spBv1.0/g/NCMD/#", func(string, []byte) { handled.Add(1) })

	before := heapMiB()
	m, err := payload.NewMetric("x", pb.DataType_String, strings.Repeat("v", size))
	if err != nil {
		t.Fatal(err)
	}
	cmd, err := payload.Encode(&pb.Payload{Metrics: []*pb.Payload_Metric{m}})
	if err != nil {
		t.Fatal(err)
	}
	for range messages {
		b.inject("spBv1.0/g/NCMD/e", cmd, packets.User{Key: "user", Value: "u1"})
	}
	waitUntil(t, "every command at the node", func() bool { return handled.Load() == messages })
	if grown := heapMiB() - before; grown > messages/4 {
		t.Errorf("the reports of %d commands of 1 MiB hold %d MiB", messages, grown)
	}
	open()
	if r := <-reports; r.Outcome != edge.CommandNoHandler || r.Publisher.Identity.Name != "u1" {
		t.Errorf("report %v of %+v", r.Outcome, r.Publisher)
	}
}
