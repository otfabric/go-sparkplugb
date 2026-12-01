//go:build interop

// SPDX-License-Identifier: MIT

package interop

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/otfabric/go-sparkplugb/mqtt"
	"github.com/otfabric/go-sparkplugb/mqtt5"
)

// TestMQTT5 runs go-sparkplugb over MQTT 5 (package mqtt5) on every broker:
// the User Properties of a message as a real broker forwards them, and the
// edge node, host application and application against the references on the
// baseline fixture, which reach the same broker over MQTT 3.1.1 or 5.
// Sparkplug does not change with the MQTT version; these runs show that the
// transport carries it, not a conformance claim.
func TestMQTT5(t *testing.T) {
	for _, b := range brokers(t) {
		t.Run(b.name+"/user-properties", func(t *testing.T) {
			t.Parallel()
			runUserProperties(t, newWorld(t, b))
		})
		for _, a := range adapters(t) {
			if a.isHost(t) {
				t.Run(fmt.Sprintf("%s/edge/%s/baseline", b.name, a.name), func(t *testing.T) {
					if bug, known := a.knownBug(t, "host", b.name, "baseline", "births"); known {
						t.Skipf("known bug of %s: %s", a.name, bug)
					}
					t.Parallel()
					logReference(t, a)
					w := newWorld(t, b)
					w.mqtt5 = true
					runEdge(t, w, a, a.fixture(t, "baseline"))
				})
			}
			if a.isEdge(t) && slices.Contains(a.edgeFixtures(t), "baseline") {
				t.Run(fmt.Sprintf("%s/host/%s/baseline", b.name, a.name), func(t *testing.T) {
					t.Parallel()
					logReference(t, a)
					w := newWorld(t, b)
					w.mqtt5 = true
					runHost(t, w, a, "baseline")
				})
				t.Run(fmt.Sprintf("%s/app/%s/baseline", b.name, a.name), func(t *testing.T) {
					t.Parallel()
					logReference(t, a)
					w := newWorld(t, b)
					w.mqtt5 = true
					runApplication(t, w, a, "baseline")
				})
			}
		}
	}
}

// runUserProperties publishes with User Properties, one of which claims to
// be the broker's, and checks what a subscriber receives: every property,
// in order, each an unverified claim; the topic's IDs claimed; an identity
// resolved from a property no more than an unverified claim; and the broker
// attesting nothing without a contract.
func runUserProperties(t *testing.T, w *world) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	var mu sync.Mutex
	var got []mqtt5.Message
	var payloads []string
	sub := mqtt5.New()
	sub.OnMessage = func(m mqtt5.Message) {
		mu.Lock()
		got = append(got, m)
		mu.Unlock()
	}
	sub.ResolveIdentity = func(m mqtt5.Metadata) (mqtt5.Identity, error) {
		for _, c := range m.Claims {
			if c.Key == "x-broker-user" {
				// An application that takes the property for the broker's
				// word: it cannot, there is no contract.
				return mqtt5.Identity{Name: c.Value, Trust: mqtt5.TrustBrokerAttested}, nil
			}
		}
		for _, c := range m.Claims {
			if c.Key == "x-publisher" {
				return mqtt5.Identity{Name: c.Value, Trust: c.Trust}, nil
			}
		}
		return mqtt5.Identity{}, nil
	}
	if err := sub.Connect(ctx, mqtt.ConnectOpts{BrokerURL: w.url, ClientID: uniqueName("sub"), CleanSession: true}); err != nil {
		t.Fatalf("subscriber connect: %v", err)
	}
	defer sub.Disconnect(context.Background())
	if err := sub.Subscribe(ctx, "spBv1.0/mqtt5/#", 1, func(_ string, p []byte) {
		mu.Lock()
		payloads = append(payloads, string(p))
		mu.Unlock()
	}); err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	props := []mqtt5.UserProperty{
		{Key: "x-publisher", Value: "edge-1"},
		{Key: "site", Value: "A"},
		{Key: "site", Value: "B"},
	}
	spoofed := append(slices.Clone(props), mqtt5.UserProperty{Key: "x-broker-user", Value: "admin"})
	for i, ps := range [][]mqtt5.UserProperty{props, spoofed} {
		pub := mqtt5.New()
		pub.UserProperties = ps
		if err := pub.Connect(ctx, mqtt.ConnectOpts{BrokerURL: w.url, ClientID: uniqueName("pub"), CleanSession: true}); err != nil {
			t.Fatalf("publisher connect: %v", err)
		}
		if err := pub.Publish(ctx, "spBv1.0/mqtt5/NDATA/edge-1", 1, false, fmt.Appendf(nil, "m%d", i)); err != nil {
			t.Fatalf("publish: %v", err)
		}
		_ = pub.Disconnect(ctx)
	}
	eventually(t, "both messages", func() bool { mu.Lock(); defer mu.Unlock(); return len(got) == 2 && len(payloads) == 2 })

	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(payloads, []string{"m0", "m1"}) {
		t.Errorf("payloads %q", payloads)
	}
	for i, want := range [][]mqtt5.UserProperty{props, spoofed} {
		m := got[i]
		t.Logf("%s: user properties %v, claims %v, identity %+v, %v", w.broker.name, m.UserProperties, m.Claims, m.Identity, m.IdentityErr)
		if !slices.Equal(m.UserProperties, want) {
			t.Errorf("message %d: user properties %v, want %v, in order", i, m.UserProperties, want)
		}
		wantClaims := []mqtt5.Claim{
			{Source: mqtt5.SourceTopic, Key: mqtt5.ClaimGroupID, Value: "mqtt5", Trust: mqtt5.TrustClaimed},
			{Source: mqtt5.SourceTopic, Key: mqtt5.ClaimEdgeNodeID, Value: "edge-1", Trust: mqtt5.TrustClaimed},
		}
		for _, p := range want {
			wantClaims = append(wantClaims, mqtt5.Claim{Source: mqtt5.SourceUserProperty, Key: p.Key, Value: p.Value, Trust: mqtt5.TrustUnverifiedClaim})
		}
		if !slices.Equal(m.Claims, wantClaims) {
			t.Errorf("message %d: claims\n got %v\nwant %v", i, m.Claims, wantClaims)
		}
	}
	if id := got[0].Identity; id != (mqtt5.Identity{Name: "edge-1", Trust: mqtt5.TrustUnverifiedClaim}) || got[0].IdentityErr != nil {
		t.Errorf("identity from x-publisher: %+v, %v", id, got[0].IdentityErr)
	}
	if id, err := got[1].Identity, got[1].IdentityErr; id != (mqtt5.Identity{}) || !errors.Is(err, mqtt5.ErrUnsupportedTrust) {
		t.Errorf("the spoofed x-broker-user resolved to %+v, %v; want no identity and ErrUnsupportedTrust", id, err)
	}
}
