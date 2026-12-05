// SPDX-License-Identifier: MIT

package mqtt5

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/edge"
	"github.com/otfabric/go-sparkplugb/mqtt"
)

// tlsBroker starts the broker behind TLS, asking for a client certificate,
// and returns its URL and a client configuration that trusts it.
func tlsBroker(t *testing.T) (*fakeBroker, string, *tls.Config) {
	t.Helper()
	cert, pool := selfSigned(t)
	b := startFakeBrokerTLS(t, &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12, ClientAuth: tls.RequestClientCert})
	return b, "mqtts://" + b.ln.Addr().String(), &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
}

// hung sets the callback name of cfg to one that blocks until release, and
// counts its calls.
func hung(cfg *tls.Config, name string, calls *atomic.Int32, release <-chan struct{}) {
	wait := func() { calls.Add(1); <-release }
	switch name {
	case "VerifyPeerCertificate":
		cfg.VerifyPeerCertificate = func([][]byte, [][]*x509.Certificate) error { wait(); return nil }
	case "VerifyConnection":
		cfg.VerifyConnection = func(tls.ConnectionState) error { wait(); return nil }
	case "GetClientCertificate":
		cfg.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			wait()
			return &tls.Certificate{}, nil
		}
	}
}

// TestConnectWithHungTLSCallback (C1, C6): a TLSConfig callback that does
// not return fails its Connect at the ConnectTimeout; it goes on running,
// counted, until it returns. Before mqtt5/v0.3.0 Connect waited for it
// without bound.
func TestConnectWithHungTLSCallback(t *testing.T) {
	for _, name := range []string{"VerifyPeerCertificate", "VerifyConnection", "GetClientCertificate"} {
		t.Run(name, func(t *testing.T) {
			_, url, cfg := tlsBroker(t)
			var calls atomic.Int32
			release := make(chan struct{})
			defer close(release)
			hung(cfg, name, &calls, release)
			tr := &Transport{TLSConfig: cfg, ConnectTimeout: 200 * time.Millisecond}
			done := make(chan error, 1)
			go func() {
				done <- tr.Connect(context.Background(), mqtt.ConnectOpts{BrokerURL: url, ClientID: "c", CleanSession: true})
			}()
			select {
			case err := <-done:
				if !errors.Is(err, errConnectTimeout) {
					t.Errorf("Connect: %v, want the connect timeout", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("Connect waited for the TLS callback past its ConnectTimeout")
			}
			if s := tr.Stats(); s.TLSCallbacksAbandoned != 1 || s.TLSCallbacksRunning != 1 || calls.Load() != 1 {
				t.Errorf("stats %+v, calls %d; want one abandoned and running", s, calls.Load())
			}
		})
	}
}

// TestTLSCallbackBudget (C5): while MaxAbandonedTLSCallbacks callbacks run
// abandoned, the next Connect fails at once without calling its callback;
// once they return, callbacks are called again.
func TestTLSCallbackBudget(t *testing.T) {
	_, url, cfg := tlsBroker(t)
	var calls atomic.Int32
	release := make(chan struct{})
	hung(cfg, "VerifyPeerCertificate", &calls, release)
	tr := &Transport{TLSConfig: cfg, ConnectTimeout: 100 * time.Millisecond}
	o := mqtt.ConnectOpts{BrokerURL: url, ClientID: "c", CleanSession: true}
	for range MaxAbandonedTLSCallbacks {
		if err := tr.Connect(context.Background(), o); !errors.Is(err, errConnectTimeout) {
			t.Fatalf("Connect: %v, want the connect timeout", err)
		}
	}
	start := time.Now()
	if err := tr.Connect(context.Background(), o); err == nil || !strings.Contains(err.Error(), errTLSCallbackBusy.Error()) {
		t.Errorf("Connect beyond the budget: %v, want %v", err, errTLSCallbackBusy)
	}
	if d := time.Since(start); d >= 100*time.Millisecond {
		t.Errorf("Connect beyond the budget took %v, want at once", d)
	}
	if s := tr.Stats(); s.TLSCallbacksRunning != MaxAbandonedTLSCallbacks || s.TLSCallbacksNotCalled != 1 || int(calls.Load()) != MaxAbandonedTLSCallbacks {
		t.Errorf("stats %+v, calls %d", s, calls.Load())
	}
	close(release)
	waitUntil(t, "the abandoned callbacks returned", func() bool { return tr.Stats().TLSCallbacksRunning == 0 })
	cfg.VerifyPeerCertificate = nil
	connect(t, tr, o)
}

// TestTLSCallbackFails: a TLSConfig callback that panics or calls
// runtime.Goexit fails the handshake, and the transport goes on.
func TestTLSCallbackFails(t *testing.T) {
	for name, f := range map[string]func(){
		"panic":  func() { panic("callback") },
		"goexit": func() { runtime.Goexit() },
	} {
		t.Run(name, func(t *testing.T) {
			_, url, cfg := tlsBroker(t)
			cfg.VerifyConnection = func(tls.ConnectionState) error { f(); return nil }
			tr := &Transport{TLSConfig: cfg}
			err := tr.Connect(context.Background(), mqtt.ConnectOpts{BrokerURL: url, ClientID: "c", CleanSession: true})
			switch {
			case err == nil:
				t.Fatal("connected")
			case name == "panic" && !strings.Contains(err.Error(), "TLSConfig.VerifyConnection panicked"):
				t.Errorf("Connect: %v, want the panic", err)
			case name == "goexit" && !errors.Is(err, sparkplugb.ErrCallbackExited):
				t.Errorf("Connect: %v, want ErrCallbackExited", err)
			}
			if s := tr.Stats(); s.TLSCallbacksAbandoned != 0 {
				t.Errorf("stats %+v", s)
			}
		})
	}
}

// TestConnectWithTLSCallbacks: callbacks that return are called with the
// handshake's values, on copies, and the connection is made.
func TestConnectWithTLSCallbacks(t *testing.T) {
	_, url, cfg := tlsBroker(t)
	var peer, conn, client atomic.Bool
	cfg.VerifyPeerCertificate = func(raw [][]byte, _ [][]*x509.Certificate) error {
		peer.Store(len(raw) == 1)
		raw[0][0] ^= 0xFF // a copy: the handshake does not see it
		return nil
	}
	cfg.VerifyConnection = func(cs tls.ConnectionState) error {
		conn.Store(len(cs.PeerCertificates) == 1)
		return nil
	}
	cfg.GetClientCertificate = func(cri *tls.CertificateRequestInfo) (*tls.Certificate, error) {
		client.Store(cri.Context() != nil)
		return &tls.Certificate{}, nil
	}
	cfg.EncryptedClientHelloRejectionVerify = func(tls.ConnectionState) error { return nil }
	tr := &Transport{TLSConfig: cfg}
	connect(t, tr, mqtt.ConnectOpts{BrokerURL: url, ClientID: "c", CleanSession: true})
	if !peer.Load() || !conn.Load() || !client.Load() {
		t.Errorf("callbacks called with VerifyPeerCertificate %v, VerifyConnection %v, GetClientCertificate %v", peer.Load(), conn.Load(), client.Load())
	}
}

// TestTLSCallbackAfterConnectEnded: a callback whose Connect has ended is
// not called.
func TestTLSCallbackAfterConnectEnded(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	called := false
	tr := &Transport{}
	if err := tr.tlsCall(ctx, "f", func() error { called = true; return nil }); !errors.Is(err, context.Canceled) || called {
		t.Errorf("tlsCall: %v, called %v", err, called)
	}
	if tr.tlsConfig(ctx) != nil {
		t.Error("a configuration without TLSConfig")
	}
}

// TestWalkWithHungTLSCallback (C1, C11): an edge node walking to another
// server after its primary host's offline STATE, whose TLSConfig callback
// does not return, is not held by it: the walk's Connect fails at the
// ConnectTimeout, and the node's Disconnect, Connect and Close go on.
// Before mqtt5/v0.3.0 the walk's goroutine waited in the callback, and
// held the transport and the node's next connection.
func TestWalkWithHungTLSCallback(t *testing.T) {
	b, url, cfg := tlsBroker(t)
	var block atomic.Bool
	entered := make(chan struct{}, 16)
	release := make(chan struct{})
	defer close(release)
	cfg.VerifyPeerCertificate = func([][]byte, [][]*x509.Certificate) error {
		if block.Load() {
			entered <- struct{}{}
			<-release
		}
		return nil
	}
	tr := &Transport{TLSConfig: cfg, ConnectTimeout: 200 * time.Millisecond}
	n, err := edge.New(tr, edge.Config{
		GroupID: "g", EdgeNodeID: "e", BrokerURL: url, ClientID: "e", PrimaryHostID: "h",
		Logger:      sparkplugb.NopLogger(),
		RetryPolicy: sparkplugb.NoRetry(),
	})
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = n.Connect(context.Background()) }()
	waitUntil(t, "waiting for the primary host", func() bool { return n.State() == edge.WaitingForPrimaryHost })
	// The node waits for its primary host before it subscribes to its
	// STATE: the STATE goes out once the broker holds the subscription.
	waitUntil(t, "the STATE subscription", func() bool { return b.subscribed("spBv1.0/STATE/h") })
	b.inject("spBv1.0/STATE/h", []byte(`{"online":true,"timestamp":1}`))
	waitUntil(t, "online", func() bool { return n.State() == edge.Online })
	block.Store(true)
	b.inject("spBv1.0/STATE/h", []byte(`{"online":false,"timestamp":2}`))
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the walk did not reach the TLS callback")
	}
	waitUntil(t, "the walk's Connect ended", func() bool { return n.State() == edge.Disconnected })
	block.Store(false)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := n.Disconnect(ctx); err != nil {
		t.Errorf("Disconnect: %v", err)
	}
	connected := make(chan error, 1)
	go func() { connected <- n.Connect(ctx) }()
	waitUntil(t, "waiting for the primary host again", func() bool { return n.State() == edge.WaitingForPrimaryHost })
	if err := n.Close(ctx); err != nil {
		t.Errorf("Close: %v", err)
	}
	<-connected
	if s := tr.Stats(); s.TLSCallbacksAbandoned != 1 {
		t.Errorf("stats %+v, want the walk's callback abandoned", s)
	}
}

// TestTLSConfigWrappers: the wrapped callbacks a handshake does not reach
// here (EncryptedClientHelloRejectionVerify) call the configured one, on a
// copy of their input.
func TestTLSConfigWrappers(t *testing.T) {
	var got tls.ConnectionState
	tr := &Transport{TLSConfig: &tls.Config{
		EncryptedClientHelloRejectionVerify: func(cs tls.ConnectionState) error { got = cs; return errors.New("rejected") },
	}}
	cs := tls.ConnectionState{PeerCertificates: []*x509.Certificate{{}}}
	if err := tr.tlsConfig(context.Background()).EncryptedClientHelloRejectionVerify(cs); err == nil || err.Error() != "rejected" {
		t.Errorf("EncryptedClientHelloRejectionVerify: %v", err)
	}
	if len(got.PeerCertificates) != 1 || &got.PeerCertificates[0] == &cs.PeerCertificates[0] {
		t.Error("the callback did not get a copy of the state")
	}
	if cloneChains(nil) != nil || cloneRaw(nil) != nil {
		t.Error("a copy of nil")
	}
}
