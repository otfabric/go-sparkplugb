// SPDX-License-Identifier: MIT

package mqtt_test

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
	"sync/atomic"
	"testing"
	"time"

	"github.com/otfabric/go-sparkplugb/mqtt"
)

// startTLSBroker accepts TLS connections with a self-signed certificate,
// asks for a client certificate, and answers the CONNECT of each with a
// CONNACK.
func startTLSBroker(t *testing.T) string {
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
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
		ClientAuth:   tls.RequestClientCert,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				buf := make([]byte, 256)
				if _, err := c.Read(buf); err != nil { // the CONNECT, or the end of a failed handshake
					return
				}
				_, _ = c.Write([]byte{0x20, 0x02, 0x00, 0x00})
				_, _ = c.Read(buf) // until the client ends it
			}()
		}
	}()
	return "ssl://" + ln.Addr().String()
}

// TestConnectWithHungTLSCallback (SPB-9): a TLSConfig callback that does
// not return fails the handshake of its Connect at the ConnectTimeout and
// runs on, counted; once MaxAbandonedTLSCallbacks of them run, the next
// Connects fail without calling it. Before v0.13.0 it ran on Paho's
// connect goroutine, uncounted, a goroutine more for every attempt.
func TestConnectWithHungTLSCallback(t *testing.T) {
	url := startTLSBroker(t)
	release := make(chan struct{})
	var calls atomic.Int32
	tr := mqtt.NewPahoTransport()
	tr.ConnectTimeout = 200 * time.Millisecond
	tr.TLSConfig = &tls.Config{
		InsecureSkipVerify: true, // the callback verifies
		VerifyPeerCertificate: func([][]byte, [][]*x509.Certificate) error {
			calls.Add(1)
			<-release
			return nil
		},
	}
	for range mqtt.MaxAbandonedTLSCallbacks + 2 {
		start := time.Now()
		if err := tr.Connect(context.Background(), mqtt.ConnectOpts{BrokerURL: url, ClientID: "c", CleanSession: true}); err == nil {
			t.Fatal("connected while the TLS callback hangs")
		}
		if d := time.Since(start); d > 2*time.Second {
			t.Errorf("Connect returned after %v", d)
		}
	}
	// A handshake that starts while the budget is not spent yet calls it:
	// Paho's fallback to MQTT 3.1 can overlap the next Connect.
	deadline := time.Now().Add(5 * time.Second) // a handshake still waiting for its callback
	for tr.Stats().TLSCallbacksAbandoned != uint64(calls.Load()) && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	got := calls.Load()
	if got < mqtt.MaxAbandonedTLSCallbacks || got >= mqtt.MaxAbandonedTLSCallbacks+2 {
		t.Errorf("callback called %d times, want about MaxAbandonedTLSCallbacks", got)
	}
	s := tr.Stats()
	if s.TLSCallbacksRunning != int(got) || s.TLSCallbacksAbandoned != uint64(got) || s.TLSCallbacksNotCalled == 0 {
		t.Errorf("stats %+v, %d calls", s, got)
	}
	close(release)
	deadline = time.Now().Add(5 * time.Second)
	for tr.Stats().TLSCallbacksRunning != 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if r := tr.Stats().TLSCallbacksRunning; r != 0 {
		t.Errorf("%d still running once released", r)
	}
}

// TestConnectWithTLSCallbacks: callbacks that return let the handshake
// through, the client certificate included.
func TestConnectWithTLSCallbacks(t *testing.T) {
	url := startTLSBroker(t)
	var verified, asked atomic.Bool
	tr := mqtt.NewPahoTransport()
	tr.TLSConfig = &tls.Config{
		InsecureSkipVerify: true,
		VerifyConnection: func(cs tls.ConnectionState) error {
			if len(cs.PeerCertificates) == 0 {
				return errors.New("no certificate")
			}
			verified.Store(true)
			return nil
		},
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			asked.Store(true)
			return &tls.Certificate{}, nil
		},
	}
	ctx := context.Background()
	if err := tr.Connect(ctx, mqtt.ConnectOpts{BrokerURL: url, ClientID: "c", CleanSession: true}); err != nil {
		t.Fatal(err)
	}
	defer tr.Disconnect(ctx)
	if !verified.Load() || !asked.Load() {
		t.Errorf("verified %v, asked %v", verified.Load(), asked.Load())
	}
}
