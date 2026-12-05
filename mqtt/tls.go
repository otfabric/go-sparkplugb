// SPDX-License-Identifier: MIT

package mqtt

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"slices"
	"time"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/internal/callback"
	"github.com/otfabric/go-sparkplugb/internal/deliver"
)

// MaxAbandonedTLSCallbacks bounds the callbacks of a PahoTransport's
// TLSConfig that did not return within its ConnectTimeout and still run,
// over all its connections (since v0.13.0). While that many run, a
// handshake that would call one fails at once, without calling it; only
// handshakes already in their callback then, at most two per Connect (Paho
// falls back to MQTT 3.1), can add to them. A callback that does not
// return holds a goroutine each, and no more.
const MaxAbandonedTLSCallbacks = 4

var (
	errTLSCallbackTimeout = errors.New("sparkplugb: TLS callback did not return within the ConnectTimeout")
	errTLSCallbackBusy    = errors.New("sparkplugb: TLS callback not called: too many earlier ones did not return")
)

// PahoStats are counters of a PahoTransport, across its connections (since
// v0.13.0).
type PahoStats struct {
	// TLSCallbacksAbandoned counts the callbacks of the TLSConfig that did
	// not return within the ConnectTimeout: their handshake failed, and they
	// went on unwaited for. TLSCallbacksRunning are those of them still
	// running.
	TLSCallbacksAbandoned uint64
	TLSCallbacksRunning   int
	// TLSCallbacksNotCalled counts the callbacks not called, their handshake
	// failed, while MaxAbandonedTLSCallbacks ran.
	TLSCallbacksNotCalled uint64
}

// Stats returns the counters of t. It is safe to call at any time.
func (t *PahoTransport) Stats() PahoStats {
	running, abandoned, notCalled := t.tlsDecider().Stats()
	return PahoStats{TLSCallbacksAbandoned: abandoned, TLSCallbacksRunning: running, TLSCallbacksNotCalled: notCalled}
}

// tlsConfig returns a copy of TLSConfig whose client-side callbacks
// (VerifyPeerCertificate, VerifyConnection, GetClientCertificate,
// EncryptedClientHelloRejectionVerify) run on a goroutine of their own,
// each waited for within timeout and ctx, with copies of their inputs: Paho
// runs the handshake on a goroutine of its own, which Connect cannot stop.
func (t *PahoTransport) tlsConfig(ctx context.Context, timeout time.Duration) *tls.Config {
	c := t.TLSConfig.Clone()
	if f := c.VerifyPeerCertificate; f != nil {
		c.VerifyPeerCertificate = func(raw [][]byte, chains [][]*x509.Certificate) error {
			raw = cloneRaw(raw)
			chains = cloneChains(chains)
			return t.tlsCall(ctx, timeout, "TLSConfig.VerifyPeerCertificate", func() error { return f(raw, chains) })
		}
	}
	if f := c.VerifyConnection; f != nil {
		c.VerifyConnection = func(cs tls.ConnectionState) error {
			cs = cloneState(cs)
			return t.tlsCall(ctx, timeout, "TLSConfig.VerifyConnection", func() error { return f(cs) })
		}
	}
	if f := c.EncryptedClientHelloRejectionVerify; f != nil {
		c.EncryptedClientHelloRejectionVerify = func(cs tls.ConnectionState) error {
			cs = cloneState(cs)
			return t.tlsCall(ctx, timeout, "TLSConfig.EncryptedClientHelloRejectionVerify", func() error { return f(cs) })
		}
	}
	if f := c.GetClientCertificate; f != nil {
		c.GetClientCertificate = func(cri *tls.CertificateRequestInfo) (*tls.Certificate, error) {
			// The request keeps its context; what it holds of the
			// handshake's buffers is copied.
			cri.AcceptableCAs = cloneRaw(cri.AcceptableCAs)
			cri.SignatureSchemes = slices.Clone(cri.SignatureSchemes)
			var cert *tls.Certificate
			err := t.tlsCall(ctx, timeout, "TLSConfig.GetClientCertificate", func() (err error) {
				cert, err = f(cri)
				return err
			})
			if err != nil { // cert is not read: an abandoned callback may still set it
				return nil, err
			}
			return cert, nil
		}
	}
	return c
}

// tlsCall calls f, the TLSConfig callback name, on a goroutine of its own
// and waits for it within timeout and ctx, Connect's. One that does not
// return in time is abandoned, counted until it returns; while
// MaxAbandonedTLSCallbacks of them run, f is not called. A panic or a
// runtime.Goexit fails the handshake.
func (t *PahoTransport) tlsCall(ctx context.Context, timeout time.Duration, name string, f func() error) error {
	var err error
	derr := t.tlsDecider().Decide(ctx, timeout, func(context.Context) {
		if fail := callback.Try(name, func() { err = f() }); fail != nil {
			err = fail
		}
	})
	switch {
	case derr == nil:
		return err
	case errors.Is(derr, deliver.ErrBusy):
		return errTLSCallbackBusy
	case errors.Is(derr, deliver.ErrExited):
		return fmt.Errorf("sparkplugb: %s: %w", name, sparkplugb.ErrCallbackExited)
	default:
		return fmt.Errorf("%w: %w", errTLSCallbackTimeout, derr)
	}
}

// tlsDecider returns the Decider of the TLS callbacks, made once.
func (t *PahoTransport) tlsDecider() *deliver.Decider {
	t.tlsMu.Lock()
	defer t.tlsMu.Unlock()
	if t.tlsDecide == nil {
		t.tlsDecide = deliver.NewDecider(&t.tlsGroup, MaxAbandonedTLSCallbacks)
	}
	return t.tlsDecide
}

func cloneRaw(raw [][]byte) [][]byte {
	if raw == nil {
		return nil
	}
	out := make([][]byte, len(raw))
	for i, b := range raw {
		out[i] = slices.Clone(b)
	}
	return out
}

func cloneChains(chains [][]*x509.Certificate) [][]*x509.Certificate {
	if chains == nil {
		return nil
	}
	out := make([][]*x509.Certificate, len(chains))
	for i, c := range chains {
		out[i] = slices.Clone(c)
	}
	return out
}

// cloneState copies the slices of cs that the handshake owns.
func cloneState(cs tls.ConnectionState) tls.ConnectionState {
	cs.PeerCertificates = slices.Clone(cs.PeerCertificates)
	cs.VerifiedChains = cloneChains(cs.VerifiedChains)
	cs.SignedCertificateTimestamps = cloneRaw(cs.SignedCertificateTimestamps)
	cs.OCSPResponse = slices.Clone(cs.OCSPResponse)
	cs.TLSUnique = slices.Clone(cs.TLSUnique)
	return cs
}
