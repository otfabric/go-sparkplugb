// SPDX-License-Identifier: MIT

package mqtt5

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/eclipse/paho.golang/packets"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/mqtt"
)

// DisconnectWithWill sends a DISCONNECT with reason code 0x04, and the
// broker publishes the will; OnConnectionLost is called as for Disconnect.
// Without a connection it does nothing.
func TestDisconnectWithWill(t *testing.T) {
	b := startFakeBroker(t)
	var got received
	sub := New()
	connect(t, sub, opts(b, "sub", nil))
	subscribe(t, sub, "spBv1.0/g/NDEATH/e", got.handler)

	var lost lostLog
	tr := New()
	o := opts(b, "e", &lost)
	o.WillTopic, o.WillPayload, o.WillQoS = "spBv1.0/g/NDEATH/e", []byte("will"), 1
	connect(t, tr, o)
	if err := tr.DisconnectWithWill(context.Background()); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the DISCONNECT", func() bool { return slices.Contains(b.disconnects(), packets.DisconnectDisconnectWithWillMessage) })
	waitUntil(t, "the will", func() bool { return slices.Equal(got.all(), []string{"spBv1.0/g/NDEATH/e will"}) })
	if errs := lost.get(); len(errs) != 1 || !errors.Is(errs[0], mqtt.ErrConnectionLost) {
		t.Errorf("lost %v", errs)
	}
	if err := tr.DisconnectWithWill(context.Background()); err != nil {
		t.Errorf("without a connection: %v", err)
	}
}

// identityLog records the identity each handler call resolved.
type identityLog struct {
	mu  sync.Mutex
	ids []sparkplugb.PublisherIdentity
	nil int // calls without a ResolveFunc
}

func (l *identityLog) handler(_ string, _ []byte, resolve mqtt.ResolveFunc) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if resolve == nil {
		l.nil++
		return
	}
	// A runtime asks once; asking again gives the same answer.
	id := resolve()
	if again := resolve(); again != id {
		l.ids = append(l.ids, sparkplugb.PublisherIdentity{})
	}
	l.ids = append(l.ids, id)
}

func (l *identityLog) get() ([]sparkplugb.PublisherIdentity, int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.ids), l.nil
}

// SubscribeIdentity hands each message a ResolveFunc that resolves its
// publisher once, shared with OnMessage, and maps the result to a
// sparkplugb.PublisherIdentity.
func TestSubscribeIdentity(t *testing.T) {
	failed := errors.New("unknown")
	for _, tc := range []struct {
		name      string
		resolve   IdentityResolver
		onMessage bool
		want      sparkplugb.PublisherIdentity
	}{
		{"claimed", func(m Metadata) (Identity, error) {
			return Identity{Name: m.Sparkplug.EdgeNodeID, Trust: TrustClaimed}, nil
		}, false, sparkplugb.PublisherIdentity{Result: sparkplugb.IdentityResolved, Identity: Identity{Name: "e", Trust: TrustClaimed}, Source: sparkplugb.SourceTopic}},
		{"unverified, with OnMessage", func(m Metadata) (Identity, error) {
			return Identity{Name: m.UserProperties[0].Value, Trust: TrustUnverifiedClaim}, nil
		}, true, sparkplugb.PublisherIdentity{Result: sparkplugb.IdentityResolved, Identity: Identity{Name: "edge-1", Trust: TrustUnverifiedClaim}, Source: sparkplugb.SourceUserProperty}},
		{"none", func(Metadata) (Identity, error) { return Identity{}, nil }, false,
			sparkplugb.PublisherIdentity{Result: sparkplugb.IdentityResolved}},
		{"error", func(Metadata) (Identity, error) { return Identity{}, failed }, true,
			sparkplugb.PublisherIdentity{Result: sparkplugb.IdentityFailed, Err: failed}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := startFakeBroker(t)
			calls := 0
			var obs observed
			tr := &Transport{ResolveIdentity: func(m Metadata) (Identity, error) {
				calls++
				return tc.resolve(m)
			}}
			if tc.onMessage {
				tr.OnMessage = obs.add
			}
			connect(t, tr, opts(b, "sub", nil))
			var log identityLog
			if err := tr.SubscribeIdentity(context.Background(), "spBv1.0/#", 0, log.handler); err != nil {
				t.Fatal(err)
			}
			b.inject("spBv1.0/g/NDATA/e", []byte("1"), packets.User{Key: "x-user", Value: "edge-1"})
			waitUntil(t, "the handler", func() bool { ids, _ := log.get(); return len(ids) == 1 })
			ids, _ := log.get()
			if ids[0] != tc.want {
				t.Errorf("identity %+v, want %+v", ids[0], tc.want)
			}
			if calls != 1 {
				t.Errorf("resolver called %d times, want 1", calls)
			}
			if tc.onMessage {
				if m := obs.wait(t, 1)[0]; m.Identity != tc.want.Identity || !errors.Is(m.IdentityErr, tc.want.Err) {
					t.Errorf("OnMessage %+v, %v", m.Identity, m.IdentityErr)
				}
			}
		})
	}
}

// Without ResolveIdentity the handler gets no ResolveFunc, and the runtimes
// see the publisher unresolved; a handler that does not ask costs no
// resolution.
func TestSubscribeIdentityWithoutResolver(t *testing.T) {
	b := startFakeBroker(t)
	tr := New()
	connect(t, tr, opts(b, "sub", nil))
	var log identityLog
	if err := tr.SubscribeIdentity(context.Background(), "t", 0, log.handler); err != nil {
		t.Fatal(err)
	}
	b.inject("t", nil)
	waitUntil(t, "the handler", func() bool { _, n := log.get(); return n == 1 })

	calls := 0
	tr2 := &Transport{ResolveIdentity: func(Metadata) (Identity, error) { calls++; return Identity{}, nil }}
	connect(t, tr2, opts(b, "sub2", nil))
	var got received
	subscribe(t, tr2, "t", got.handler)
	b.inject("t", nil)
	waitUntil(t, "the handler", func() bool { return got.count() == 1 })
	if calls != 0 {
		t.Errorf("resolver called %d times for a handler that did not ask", calls)
	}
}

func TestSourceOf(t *testing.T) {
	for tr, want := range map[Trust]ClaimSource{
		TrustNone: 0, TrustClaimed: SourceTopic, TrustUnverifiedClaim: SourceUserProperty,
		TrustBrokerAttested: SourceUserProperty, TrustVerified: 0,
	} {
		if got := sourceOf(tr); got != want {
			t.Errorf("sourceOf(%s) = %v, want %v", tr, got, want)
		}
	}
}
