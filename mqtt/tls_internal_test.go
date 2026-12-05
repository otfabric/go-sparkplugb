// SPDX-License-Identifier: MIT

package mqtt

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/internal/callback"
)

// The callbacks of the copy of TLSConfig get copies of their inputs, and
// their answers; a panic and a runtime.Goexit fail the handshake.
func TestTLSConfigCallbacks(t *testing.T) {
	cert := &tls.Certificate{}
	var gotRaw [][]byte
	var gotState []tls.ConnectionState
	var gotCRI *tls.CertificateRequestInfo
	tr := &PahoTransport{TLSConfig: &tls.Config{
		VerifyPeerCertificate: func(raw [][]byte, _ [][]*x509.Certificate) error {
			gotRaw = raw
			return nil
		},
		VerifyConnection: func(cs tls.ConnectionState) error {
			gotState = append(gotState, cs)
			return errors.New("refused")
		},
		EncryptedClientHelloRejectionVerify: func(cs tls.ConnectionState) error {
			gotState = append(gotState, cs)
			return nil
		},
		GetClientCertificate: func(cri *tls.CertificateRequestInfo) (*tls.Certificate, error) {
			gotCRI = cri
			return cert, nil
		},
	}}
	c := tr.tlsConfig(context.Background(), time.Second)
	raw := [][]byte{{1, 2}}
	if err := c.VerifyPeerCertificate(raw, [][]*x509.Certificate{{}}); err != nil {
		t.Fatal(err)
	}
	raw[0][0] = 9
	if gotRaw[0][0] != 1 {
		t.Error("VerifyPeerCertificate got the handshake's buffer, not a copy")
	}
	if err := c.VerifyConnection(tls.ConnectionState{TLSUnique: []byte{1}}); err == nil || err.Error() != "refused" {
		t.Errorf("VerifyConnection: %v", err)
	}
	if err := c.EncryptedClientHelloRejectionVerify(tls.ConnectionState{}); err != nil {
		t.Errorf("EncryptedClientHelloRejectionVerify: %v", err)
	}
	if len(gotState) != 2 || gotState[0].TLSUnique[0] != 1 {
		t.Errorf("states %+v", gotState)
	}
	cri := &tls.CertificateRequestInfo{AcceptableCAs: [][]byte{{3}}}
	got, err := c.GetClientCertificate(cri)
	if err != nil || got != cert || gotCRI != cri {
		t.Errorf("GetClientCertificate: %v, %v", got, err)
	}
	if c.VerifyPeerCertificate == nil || tr.TLSConfig.VerifyPeerCertificate == nil {
		t.Fatal("callbacks lost")
	}

	// A panic, a Goexit and an error of GetClientCertificate.
	tr = &PahoTransport{TLSConfig: &tls.Config{
		VerifyPeerCertificate: func([][]byte, [][]*x509.Certificate) error { panic("verify") },
		VerifyConnection:      func(tls.ConnectionState) error { runtime.Goexit(); return nil },
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			return cert, errors.New("none")
		},
	}}
	c = tr.tlsConfig(context.Background(), time.Second)
	var fail *callback.Failure
	if err := c.VerifyPeerCertificate(nil, nil); !errors.As(err, &fail) {
		t.Errorf("a panic: %v", err)
	}
	if err := c.VerifyConnection(tls.ConnectionState{}); !errors.Is(err, sparkplugb.ErrCallbackExited) {
		t.Errorf("a Goexit: %v", err)
	}
	if got, err := c.GetClientCertificate(&tls.CertificateRequestInfo{}); got != nil || err == nil {
		t.Errorf("GetClientCertificate: %v, %v", got, err)
	}
	if c.EncryptedClientHelloRejectionVerify != nil {
		t.Error("an unset callback was set")
	}
}

// A TLS callback that does not return within the ConnectTimeout fails its
// handshake and runs on, counted; while MaxAbandonedTLSCallbacks of them
// run, the next is not called.
func TestTLSCallbackBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var calls atomic.Int32
		tr := &PahoTransport{TLSConfig: &tls.Config{VerifyPeerCertificate: func([][]byte, [][]*x509.Certificate) error {
			calls.Add(1)
			<-release
			return nil
		}}}
		c := tr.tlsConfig(context.Background(), time.Second)
		for i := range MaxAbandonedTLSCallbacks {
			start := time.Now()
			if err := c.VerifyPeerCertificate(nil, nil); !errors.Is(err, errTLSCallbackTimeout) {
				t.Errorf("call %d: %v", i, err)
			}
			if d := time.Since(start); d != time.Second {
				t.Errorf("call %d waited %v", i, d)
			}
		}
		for range 2 {
			if err := c.VerifyPeerCertificate(nil, nil); !errors.Is(err, errTLSCallbackBusy) {
				t.Errorf("beyond the budget: %v", err)
			}
		}
		want := PahoStats{TLSCallbacksAbandoned: MaxAbandonedTLSCallbacks, TLSCallbacksRunning: MaxAbandonedTLSCallbacks, TLSCallbacksNotCalled: 2}
		if s := tr.Stats(); s != want || calls.Load() != MaxAbandonedTLSCallbacks {
			t.Errorf("stats %+v, %d calls; want %+v", s, calls.Load(), want)
		}
		close(release)
		synctest.Wait()
		if s := tr.Stats(); s.TLSCallbacksRunning != 0 {
			t.Errorf("running %d once released", s.TLSCallbacksRunning)
		}
	})
}
