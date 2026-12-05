// SPDX-License-Identifier: MIT

package mqtt5

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"math/big"
	"net"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/packets"
	"github.com/eclipse/paho.golang/paho"
	"go.uber.org/goleak"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/mqtt"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

// lostLog records the errors a connection's OnConnectionLost receives.
type lostLog struct {
	mu   sync.Mutex
	errs []error
}

func (l *lostLog) add(err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.errs = append(l.errs, err)
}

func (l *lostLog) get() []error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.errs)
}

func opts(b *fakeBroker, id string, lost *lostLog) mqtt.ConnectOpts {
	o := mqtt.ConnectOpts{BrokerURL: b.url(), ClientID: id, CleanSession: true}
	if lost != nil {
		o.OnConnectionLost = lost.add
	}
	return o
}

func connect(t *testing.T, tr *Transport, o mqtt.ConnectOpts) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := tr.Connect(ctx, o); err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = tr.Disconnect(context.Background()) })
}

// received is a handler that records what it gets.
type received struct {
	mu   sync.Mutex
	msgs []string
	pays [][]byte
}

func (r *received) handler(topic string, payload []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.msgs = append(r.msgs, topic+" "+string(payload))
	r.pays = append(r.pays, payload)
}

func (r *received) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.msgs)
}

func (r *received) all() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.msgs)
}

// observed records what OnMessage gets.
type observed struct {
	mu   sync.Mutex
	msgs []Message
}

func (o *observed) add(m Message) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.msgs = append(o.msgs, m)
}

func (o *observed) wait(t *testing.T, n int) []Message {
	t.Helper()
	waitUntil(t, "observed messages", func() bool {
		o.mu.Lock()
		defer o.mu.Unlock()
		return len(o.msgs) >= n
	})
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Clone(o.msgs)
}

func subscribe(t *testing.T, tr *Transport, filter string, h mqtt.MessageHandler) {
	t.Helper()
	if err := tr.Subscribe(context.Background(), filter, 1, h); err != nil {
		t.Fatalf("subscribe %s: %v", filter, err)
	}
}

func TestUserPropertiesRoundTrip(t *testing.T) {
	b := startFakeBroker(t)
	var obs observed
	sub := &Transport{OnMessage: obs.add}
	connect(t, sub, opts(b, "sub", nil))
	var got received
	subscribe(t, sub, "spBv1.0/#", got.handler)

	pub := New()
	pub.UserProperties = []UserProperty{{"site", "A"}, {"x-publisher", "edge-1"}, {"site", "B"}}
	connect(t, pub, opts(b, "pub", nil))
	for qos := byte(0); qos <= 1; qos++ {
		if err := pub.Publish(context.Background(), "spBv1.0/g/DDATA/e1/d1", qos, false, []byte("x")); err != nil {
			t.Fatalf("publish QoS %d: %v", qos, err)
		}
	}
	msgs := obs.wait(t, 2)
	waitUntil(t, "delivery to the handler", func() bool { return got.count() == 2 })
	m := msgs[0]
	if !slices.Equal(m.UserProperties, pub.UserProperties) {
		t.Errorf("user properties %v, want %v in order", m.UserProperties, pub.UserProperties)
	}
	want := []Claim{
		{SourceTopic, ClaimGroupID, "g", TrustClaimed},
		{SourceTopic, ClaimEdgeNodeID, "e1", TrustClaimed},
		{SourceTopic, ClaimDeviceID, "d1", TrustClaimed},
		{SourceUserProperty, "site", "A", TrustUnverifiedClaim},
		{SourceUserProperty, "x-publisher", "edge-1", TrustUnverifiedClaim},
		{SourceUserProperty, "site", "B", TrustUnverifiedClaim},
	}
	if !slices.Equal(m.Claims, want) {
		t.Errorf("claims\n got %v\nwant %v", m.Claims, want)
	}
	if m.Sparkplug == nil || m.Sparkplug.DeviceID != "d1" || m.Topic != "spBv1.0/g/DDATA/e1/d1" {
		t.Errorf("topic %q, Sparkplug %+v", m.Topic, m.Sparkplug)
	}
	if m.Identity != (Identity{}) || m.IdentityErr != nil {
		t.Errorf("identity %+v, %v without a resolver", m.Identity, m.IdentityErr)
	}
	for _, p := range b.published() {
		if len(p.Properties.User) != 3 {
			t.Errorf("the broker got %d user properties", len(p.Properties.User))
		}
	}
}

func TestConnectPacket(t *testing.T) {
	b := startFakeBroker(t)
	tr := New()
	tr.UserProperties = []UserProperty{{"k", "v"}}
	o := opts(b, "edge", nil)
	o.Username, o.Password = "user", "secret"
	o.WillTopic, o.WillPayload, o.WillQoS, o.WillRetained = "spBv1.0/g/NDEATH/e", []byte("death"), 1, false
	connect(t, tr, o)
	cp := b.lastConnect(t)
	if !cp.CleanStart || cp.KeepAlive != keepAlive || cp.ProtocolVersion != 5 || cp.ClientID != "edge" {
		t.Errorf("CONNECT %v", cp)
	}
	if cp.Properties != nil && cp.Properties.SessionExpiryInterval != nil && *cp.Properties.SessionExpiryInterval != 0 {
		t.Errorf("session expiry %d", *cp.Properties.SessionExpiryInterval)
	}
	if !cp.UsernameFlag || cp.Username != "user" || !cp.PasswordFlag || string(cp.Password) != "secret" {
		t.Errorf("login %q/%q", cp.Username, cp.Password)
	}
	if !cp.WillFlag || cp.WillTopic != o.WillTopic || string(cp.WillMessage) != "death" || cp.WillQOS != 1 || cp.WillRetain {
		t.Errorf("will %v", cp)
	}
	if cp.WillProperties == nil || len(cp.WillProperties.User) != 1 || cp.WillProperties.User[0] != (packets.User{Key: "k", Value: "v"}) {
		t.Errorf("will properties %v", cp.WillProperties)
	}
}

func TestSpoofedUserPropertyIsUnverified(t *testing.T) {
	b := startFakeBroker(t)
	var plain, contracted observed
	t1 := &Transport{OnMessage: plain.add}
	t2 := &Transport{OnMessage: contracted.add, BrokerContract: &BrokerContract{AttestedKeys: []string{"x-broker-user"}}}
	connect(t, t1, opts(b, "plain", nil))
	connect(t, t2, opts(b, "contracted", nil))
	subscribe(t, t1, "#", func(string, []byte) {})
	subscribe(t, t2, "#", func(string, []byte) {})

	// A publisher that claims the broker's property: no contract, no trust.
	b.inject("spBv1.0/STATE/h", []byte("{}"), packets.User{Key: "x-broker-user", Value: "admin"})
	// Under a contract, once: attested; twice: the contract is broken.
	b.inject("spBv1.0/g/NBIRTH/e", nil, packets.User{Key: "x-broker-user", Value: "edge-1"})
	b.inject("other/topic", nil,
		packets.User{Key: "x-broker-user", Value: "admin"}, packets.User{Key: "x-broker-user", Value: "edge-1"})

	p := plain.wait(t, 3)
	if c := p[0].Claims; len(c) != 2 || c[0] != (Claim{SourceTopic, ClaimHostID, "h", TrustClaimed}) ||
		c[1] != (Claim{SourceUserProperty, "x-broker-user", "admin", TrustUnverifiedClaim}) {
		t.Errorf("STATE claims without a contract: %v", c)
	}
	if c := p[1].Claims; c[2].Trust != TrustUnverifiedClaim {
		t.Errorf("claims without a contract: %v", c)
	}
	k := contracted.wait(t, 3)
	if c := k[1].Claims; len(c) != 3 || c[2] != (Claim{SourceUserProperty, "x-broker-user", "edge-1", TrustBrokerAttested}) {
		t.Errorf("claims under the contract: %v", c)
	}
	if k[2].Sparkplug != nil || len(k[2].Claims) != 2 || k[2].Claims[0].Trust != TrustUnverifiedClaim || k[2].Claims[1].Trust != TrustUnverifiedClaim {
		t.Errorf("a key of the contract twice: %+v", k[2])
	}
}

func TestMessageProperties(t *testing.T) {
	b := startFakeBroker(t)
	var obs observed
	tr := &Transport{OnMessage: obs.add}
	connect(t, tr, opts(b, "sub", nil))
	subscribe(t, tr, "a/+", func(string, []byte) {})
	format, expiry, subID := byte(1), uint32(60), 7
	b.route(&packets.Publish{Topic: "a/b", QoS: 0, Payload: []byte("p"), Properties: &packets.Properties{
		ContentType: "application/json", ResponseTopic: "r/t", CorrelationData: []byte{1, 2},
		PayloadFormat: &format, MessageExpiry: &expiry, SubscriptionIdentifier: &subID,
	}})
	m := obs.wait(t, 1)[0]
	if m.ContentType != "application/json" || m.ResponseTopic != "r/t" || string(m.CorrelationData) != "\x01\x02" ||
		m.PayloadFormat == nil || *m.PayloadFormat != 1 || m.MessageExpiry == nil || *m.MessageExpiry != 60 ||
		m.SubscriptionIdentifier == nil || *m.SubscriptionIdentifier != 7 {
		t.Errorf("metadata %+v", m.Metadata)
	}
	if m.UserProperties != nil || m.Claims == nil || len(m.Claims) != 0 || m.Retain || m.Duplicate || m.QoS != 0 {
		t.Errorf("metadata %+v", m.Metadata)
	}
}

func TestResolveIdentity(t *testing.T) {
	cases := []struct {
		name     string
		contract bool
		resolve  IdentityResolver
		want     Identity
		err      error
	}{
		{"claimed", false, func(m Metadata) (Identity, error) {
			return Identity{Name: m.Sparkplug.EdgeNodeID, Trust: TrustClaimed}, nil
		}, Identity{Name: "e", Trust: TrustClaimed}, nil},
		{"unverified", false, func(m Metadata) (Identity, error) {
			return Identity{Name: m.UserProperties[0].Value, Trust: TrustUnverifiedClaim}, nil
		}, Identity{Name: "edge-1", Trust: TrustUnverifiedClaim}, nil},
		{"attested without a contract", false, func(Metadata) (Identity, error) {
			return Identity{Name: "edge-1", Trust: TrustBrokerAttested}, nil
		}, Identity{}, ErrUnsupportedTrust},
		{"attested under a contract", true, func(Metadata) (Identity, error) {
			return Identity{Name: "edge-1", Trust: TrustBrokerAttested}, nil
		}, Identity{Name: "edge-1", Trust: TrustBrokerAttested}, nil},
		{"verified", true, func(Metadata) (Identity, error) {
			return Identity{Name: "edge-1", Trust: TrustVerified}, nil
		}, Identity{}, ErrUnsupportedTrust},
		{"out of range", true, func(Metadata) (Identity, error) {
			return Identity{Name: "edge-1", Trust: Trust(42)}, nil
		}, Identity{}, ErrUnsupportedTrust},
		{"error", false, func(Metadata) (Identity, error) {
			return Identity{Name: "edge-1", Trust: TrustClaimed}, errUnknown
		}, Identity{}, errUnknown},
		{"panic", false, func(Metadata) (Identity, error) { panic("boom") }, Identity{}, ErrResolverPanicked},
	}
	b := startFakeBroker(t)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var obs observed
			var got received
			tr := &Transport{OnMessage: obs.add, ResolveIdentity: tc.resolve, Logger: sparkplugb.NopLogger()}
			if tc.contract {
				tr.BrokerContract = &BrokerContract{AttestedKeys: []string{"x-broker-user"}}
			}
			connect(t, tr, opts(b, "sub-"+tc.name, nil))
			subscribe(t, tr, "spBv1.0/g/+/e", got.handler)
			b.inject("spBv1.0/g/NDATA/e", []byte("1"), packets.User{Key: "x-broker-user", Value: "edge-1"})
			m := obs.wait(t, 1)[0]
			if m.Identity != tc.want || !errors.Is(m.IdentityErr, tc.err) || (tc.err == nil) != (m.IdentityErr == nil) {
				t.Errorf("identity %+v, %v; want %+v, %v", m.Identity, m.IdentityErr, tc.want, tc.err)
			}
			waitUntil(t, "the handler", func() bool { return got.count() == 1 })
		})
	}
}

var errUnknown = errors.New("unknown publisher")

func TestOnMessagePanicChangesNothing(t *testing.T) {
	b := startFakeBroker(t)
	var got received
	tr := &Transport{OnMessage: func(Message) { panic("observer") }}
	connect(t, tr, opts(b, "sub", nil))
	subscribe(t, tr, "t", got.handler)
	b.inject("t", []byte("1"))
	b.inject("t", []byte("2"))
	waitUntil(t, "both messages", func() bool { return got.count() == 2 })
}

// A callback that calls runtime.Goexit ends the observation of its message
// only: the handlers receive every message, OnMessage the next ones, and
// the connection goes on.
func TestObserverGoexit(t *testing.T) {
	for _, where := range []string{"OnMessage", "ResolveIdentity"} {
		t.Run(where, func(t *testing.T) {
			b := startFakeBroker(t)
			var got received
			var lost lostLog
			var obs observed
			tr := &Transport{Logger: sparkplugb.NopLogger()}
			if where == "OnMessage" {
				tr.OnMessage = func(m Message) {
					obs.add(m)
					if m.Topic == "t/1" {
						runtime.Goexit()
					}
				}
			} else {
				tr.OnMessage = obs.add
				tr.ResolveIdentity = func(m Metadata) (Identity, error) {
					if m.Topic == "t/1" {
						runtime.Goexit()
					}
					return Identity{}, nil
				}
			}
			connect(t, tr, opts(b, "sub", &lost))
			subscribe(t, tr, "t/+", got.handler)
			b.inject("t/1", []byte("1"))
			b.inject("t/2", []byte("2"))
			waitUntil(t, "both messages", func() bool { return got.count() == 2 })
			want := map[string]int{"OnMessage": 2, "ResolveIdentity": 1}[where]
			if msgs := obs.wait(t, want); len(msgs) != want || msgs[want-1].Topic != "t/2" {
				t.Errorf("observed %+v", msgs)
			}
			if errs := lost.get(); len(errs) != 0 {
				t.Errorf("lost: %v", errs)
			}
			if err := tr.Publish(context.Background(), "t", 0, false, nil); err != nil {
				t.Errorf("publish: %v", err)
			}
		})
	}
}

func TestHandlersGetPayloadsOfTheirOwn(t *testing.T) {
	b := startFakeBroker(t)
	var one, two, none received
	tr := New()
	connect(t, tr, opts(b, "sub", nil))
	subscribe(t, tr, "a/#", one.handler)
	subscribe(t, tr, "+/b", two.handler)
	subscribe(t, tr, "c", none.handler)
	b.inject("a/b", []byte("x"))
	waitUntil(t, "both handlers", func() bool { return one.count() == 1 && two.count() == 1 })
	one.pays[0][0] = 'y'
	if string(two.pays[0]) != "x" || none.count() != 0 {
		t.Errorf("payloads %q %q, %d", one.pays[0], two.pays[0], none.count())
	}
}

func TestDisconnect(t *testing.T) {
	b := startFakeBroker(t)
	var lost lostLog
	var got received
	tr := New()
	connect(t, tr, opts(b, "c", &lost))
	subscribe(t, tr, "t", got.handler)
	if err := tr.Disconnect(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := tr.Disconnect(context.Background()); err != nil {
		t.Fatal(err)
	}
	if errs := lost.get(); len(errs) != 1 || !errors.Is(errs[0], mqtt.ErrConnectionLost) {
		t.Errorf("lost %v", errs)
	}
	waitUntil(t, "the DISCONNECT", func() bool { return slices.Equal(b.disconnects(), []byte{0}) })
	if err := tr.Publish(context.Background(), "t", 0, false, nil); !errors.Is(err, errNotConnected) {
		t.Errorf("publish: %v", err)
	}
	if err := tr.Subscribe(context.Background(), "t", 0, got.handler); !errors.Is(err, errNotConnected) {
		t.Errorf("subscribe: %v", err)
	}
}

// TestDisconnectFromTwoGoroutines (L2): two Disconnects at once both
// return nil; the connection ends once, with one DISCONNECT and one
// OnConnectionLost.
func TestDisconnectFromTwoGoroutines(t *testing.T) {
	b := startFakeBroker(t)
	var lost lostLog
	tr := New()
	connect(t, tr, opts(b, "c", &lost))
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for range 2 {
		wg.Go(func() { errs <- tr.Disconnect(context.Background()) })
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Errorf("Disconnect: %v", err)
		}
	}
	waitUntil(t, "the DISCONNECT", func() bool { return len(b.disconnects()) == 1 })
	if errs := lost.get(); len(errs) != 1 {
		t.Errorf("OnConnectionLost called %d times, want once", len(errs))
	}
	if d := b.disconnects(); len(d) != 1 {
		t.Errorf("DISCONNECTs %v, want one", d)
	}
}

func TestReceiverAfterTheEnd(t *testing.T) {
	var got received
	tr := New()
	c := newConn()
	c.addSub("t", func(topic string, payload []byte, _ mqtt.ResolveFunc) { got.handler(topic, payload) })
	c.end()
	if handled, err := tr.receiver(c)(paho.PublishReceived{Packet: &paho.Publish{Topic: "t"}}); handled || err != nil || got.count() != 0 {
		t.Errorf("delivered after the end: %v %v", handled, err)
	}
}

func TestConnectReplacesTheConnection(t *testing.T) {
	b := startFakeBroker(t)
	var lost1, lost2 lostLog
	tr := New()
	connect(t, tr, opts(b, "c", &lost1))
	connect(t, tr, opts(b, "c", &lost2))
	waitUntil(t, "the first DISCONNECT", func() bool { return slices.Equal(b.disconnects(), []byte{0}) })
	if err := tr.Publish(context.Background(), "t", 1, false, nil); err != nil {
		t.Fatal(err)
	}
	if err := tr.Disconnect(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(lost1.get()) != 0 || len(lost2.get()) != 1 {
		t.Errorf("lost %v %v", lost1.get(), lost2.get())
	}
}

func TestConnectionLostCause(t *testing.T) {
	cases := []struct {
		name string
		end  func(c *client)
		want string
	}{
		{"server DISCONNECT", func(c *client) { c.kick(0x8E) }, "reason code 0x8E"},
		{"dropped", func(c *client) { _ = c.c.Close() }, "connection lost: "},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := startFakeBroker(t)
			var lost lostLog
			tr := &Transport{Logger: sparkplugb.NopLogger()}
			connect(t, tr, opts(b, "c", &lost))
			tc.end(b.waitClient(t))
			waitUntil(t, "the end", func() bool { return len(lost.get()) == 1 })
			if err := lost.get()[0]; !errors.Is(err, mqtt.ErrConnectionLost) || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("lost: %v", err)
			}
		})
	}
}

func TestCause(t *testing.T) {
	c := newConn()
	if c.cause() != nil {
		t.Error("cause of a connection without a network connection")
	}
	_ = c.sess.ConnectionLost(&packets.Disconnect{ReasonCode: 0xFF})
	if err := c.cause(); err == nil || !strings.HasSuffix(err.Error(), "0xFF") {
		t.Errorf("cause %v", err)
	}
	_ = c.sess.Close()
	c.end()
}

func TestConnectErrors(t *testing.T) {
	b := startFakeBroker(t)
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	closed, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closedURL := "tcp://" + closed.Addr().String()
	_ = closed.Close()

	cases := []struct {
		name string
		ctx  context.Context
		o    mqtt.ConnectOpts
		want error
		text string
	}{
		{"ended context", ended, opts(b, "c", nil), context.Canceled, ""},
		{"persistent session", context.Background(), mqtt.ConnectOpts{BrokerURL: b.url()}, ErrCleanSessionRequired, ""},
		{"websocket", context.Background(), mqtt.ConnectOpts{BrokerURL: "ws://h/mqtt", CleanSession: true}, nil, "not supported"},
		{"no host", context.Background(), mqtt.ConnectOpts{BrokerURL: "tcp://:1883", CleanSession: true}, nil, "no host"},
		{"bad URL", context.Background(), mqtt.ConnectOpts{BrokerURL: "tcp://h:x:y", CleanSession: true}, nil, "broker URL"},
		{"refused", context.Background(), mqtt.ConnectOpts{BrokerURL: closedURL, CleanSession: true}, nil, "refused"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := New().Connect(tc.ctx, tc.o)
			if err == nil || (tc.want != nil && !errors.Is(err, tc.want)) || !strings.Contains(err.Error(), tc.text) {
				t.Errorf("connect: %v", err)
			}
		})
	}
}

func TestConnectRefusedByTheBroker(t *testing.T) {
	b := startFakeBroker(t)
	b.set(func(b *fakeBroker) { b.connack = 0x87 })
	if err := New().Connect(context.Background(), opts(b, "c", nil)); err == nil || !strings.Contains(err.Error(), "0x87") {
		t.Errorf("connect: %v", err)
	}
}

func TestConnectTimeoutAndAbort(t *testing.T) {
	b := startFakeBroker(t)
	b.set(func(b *fakeBroker) { b.silentConnect = true })

	tr := &Transport{ConnectTimeout: 100 * time.Millisecond}
	if err := tr.Connect(context.Background(), opts(b, "c", nil)); !errors.Is(err, errConnectTimeout) {
		t.Errorf("timeout: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := New().Connect(ctx, opts(b, "c", nil)); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("context: %v", err)
	}

	tr = New()
	done := make(chan error, 1)
	go func() { done <- tr.Connect(context.Background(), opts(b, "c", nil)) }()
	waitUntil(t, "the CONNECT", func() bool { b.mu.Lock(); defer b.mu.Unlock(); return len(b.connects) == 3 })
	if err := tr.Disconnect(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, mqtt.ErrConnectionLost) {
		t.Errorf("aborted: %v", err)
	}
}

func TestConnectWaitsForTheOneInProgress(t *testing.T) {
	b := startFakeBroker(t)
	b.set(func(b *fakeBroker) { b.silentConnect = true })
	tr := New()
	done := make(chan error, 1)
	go func() { done <- tr.Connect(context.Background(), opts(b, "c", nil)) }()
	waitUntil(t, "the CONNECT", func() bool { b.mu.Lock(); defer b.mu.Unlock(); return len(b.connects) == 1 })
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := tr.Connect(ctx, opts(b, "c", nil)); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("second connect: %v", err)
	}
	_ = tr.Disconnect(context.Background())
	<-done
}

func TestSetAfterTheEnd(t *testing.T) {
	c := newConn()
	c.end()
	a, z := net.Pipe()
	defer z.Close()
	if c.setNet(newNetConn(a, time.Second)) || c.setClient(&paho.Client{}) {
		t.Error("set after the end")
	}
	_ = a.Close()
	_ = c.sess.Close()
}

func TestPublishErrors(t *testing.T) {
	b := startFakeBroker(t)
	b.set(func(b *fakeBroker) { b.refusePub = "refused" })
	tr := &Transport{PublishTimeout: 200 * time.Millisecond}
	connect(t, tr, opts(b, "c", nil))

	ended, cancel := context.WithCancel(context.Background())
	cancel()
	if err := tr.Publish(ended, "t", 1, false, nil); !errors.Is(err, context.Canceled) {
		t.Errorf("ended context: %v", err)
	}
	if err := tr.Publish(context.Background(), "refused", 1, false, nil); err == nil || !strings.Contains(err.Error(), "sparkplugb: publish") {
		t.Errorf("refused: %v", err)
	}
	if err := tr.Publish(context.Background(), "t", 2, false, nil); err != nil {
		// The fake broker does not do QoS 2: it is refused or times out.
		t.Logf("QoS 2: %v", err)
	}

	b.set(func(b *fakeBroker) { b.silentAcks = true })
	if err := tr.Publish(context.Background(), "t", 1, false, nil); !errors.Is(err, errPublishTimeout) {
		t.Errorf("timeout: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := tr.Publish(ctx, "t", 1, false, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("context: %v", err)
	}

	go func() {
		time.Sleep(50 * time.Millisecond)
		_ = tr.Disconnect(context.Background())
	}()
	tr.PublishTimeout = 5 * time.Second
	if err := tr.Publish(context.Background(), "t", 1, false, nil); !errors.Is(err, mqtt.ErrConnectionLost) {
		t.Errorf("connection lost: %v", err)
	}
}

func TestSubscribeErrors(t *testing.T) {
	b := startFakeBroker(t)
	b.set(func(b *fakeBroker) { b.refuseSub = "refused" })
	tr := &Transport{PublishTimeout: 200 * time.Millisecond}
	connect(t, tr, opts(b, "c", nil))
	var got received

	ended, cancel := context.WithCancel(context.Background())
	cancel()
	if err := tr.Subscribe(ended, "t", 1, got.handler); !errors.Is(err, context.Canceled) {
		t.Errorf("ended context: %v", err)
	}
	if err := tr.Subscribe(context.Background(), "refused", 1, got.handler); err == nil {
		t.Error("refused filter")
	}
	b.inject("refused", []byte("1"))
	b.set(func(b *fakeBroker) { b.silentAcks = true })
	if err := tr.Subscribe(context.Background(), "t", 1, got.handler); !errors.Is(err, errSubTimeout) {
		t.Errorf("timeout: %v", err)
	}
	b.set(func(b *fakeBroker) { b.silentAcks = false })
	subscribe(t, tr, "check", got.handler)
	b.inject("check", []byte("1"))
	waitUntil(t, "the message", func() bool { return got.count() == 1 })
	if got.all()[0] != "check 1" {
		t.Errorf("a failed subscription kept its handler: %v", got.all())
	}
}

func TestZeroValueTransport(t *testing.T) {
	var tr Transport
	if tr.connectTimeout() != defaultConnectTimeout || tr.publishTimeout() != defaultPublishTimeout {
		t.Error("defaults")
	}
	n := New()
	if n.ConnectTimeout != defaultConnectTimeout || n.PublishTimeout != defaultPublishTimeout {
		t.Error("New")
	}
	b := startFakeBroker(t)
	connect(t, &tr, opts(b, "c", nil))
}

// selfSigned returns a server certificate for 127.0.0.1 and a pool that
// trusts it.
func selfSigned(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "broker"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		KeyUsage:     x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, pool
}

func TestTLS(t *testing.T) {
	cert, pool := selfSigned(t)
	b := startFakeBrokerTLS(t, &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12})
	url := "mqtts://" + b.ln.Addr().String()

	if err := New().Connect(context.Background(), mqtt.ConnectOpts{BrokerURL: url, CleanSession: true}); err == nil {
		t.Error("connected to a broker whose certificate is not trusted")
	}
	cfg := &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	tr := &Transport{TLSConfig: cfg}
	connect(t, tr, mqtt.ConnectOpts{BrokerURL: url, ClientID: "c", CleanSession: true})
	if cfg.ServerName != "" {
		t.Error("the caller's TLS configuration was changed")
	}
	if err := tr.Publish(context.Background(), "t", 1, false, []byte("x")); err != nil {
		t.Fatal(err)
	}
	_, port, _ := net.SplitHostPort(b.ln.Addr().String())
	if _, err := parseBroker("ssl://localhost"); err != nil {
		t.Error(err)
	}
	if br, _ := parseBroker("tls://127.0.0.1:" + port); !br.tls || br.server != "127.0.0.1" {
		t.Errorf("broker %+v", br)
	}
	if br, _ := parseBroker("mqtt://h"); br.tls || br.addr != "h:1883" {
		t.Errorf("broker %+v", br)
	}
	if br, _ := parseBroker("mqtts://h"); br.addr != "h:8883" {
		t.Errorf("broker %+v", br)
	}
}

func TestLostError(t *testing.T) {
	if err := lostError(nil); err != mqtt.ErrConnectionLost {
		t.Errorf("no cause: %v", err)
	}
	if err := lostError(errUnknown); !errors.Is(err, mqtt.ErrConnectionLost) || !errors.Is(err, errUnknown) {
		t.Errorf("cause: %v", err)
	}
}

// TestDisconnectAsConnectEnds aborts a Connect after its dial and after its
// CONNACK: it fails with mqtt.ErrConnectionLost, and a connection that was
// up gets its DISCONNECT.
func TestDisconnectAsConnectEnds(t *testing.T) {
	for _, at := range []string{"dialed", "connected"} {
		t.Run(at, func(t *testing.T) {
			b := startFakeBroker(t)
			tr := New()
			hook := &testHookDialed
			if at == "connected" {
				hook = &testHookConnected
			}
			*hook = func() { _ = tr.Disconnect(context.Background()) }
			defer func() { *hook = func() {} }()
			var lost lostLog
			if err := tr.Connect(context.Background(), opts(b, "c", &lost)); !errors.Is(err, mqtt.ErrConnectionLost) {
				t.Errorf("connect: %v", err)
			}
			if at == "connected" {
				waitUntil(t, "the DISCONNECT", func() bool { return slices.Equal(b.disconnects(), []byte{0}) })
			}
			if len(lost.get()) != 0 {
				t.Errorf("lost %v", lost.get())
			}
			if _, client := tr.current(); client != nil {
				t.Error("connected")
			}
		})
	}
}

// observing returns the number of messages of the current connection that
// wait for OnMessage.
func (t *Transport) observing() int {
	c, _ := t.current()
	if c == nil {
		return 0
	}
	c.obs.mu.Lock()
	defer c.obs.mu.Unlock()
	return len(c.obs.queue)
}
