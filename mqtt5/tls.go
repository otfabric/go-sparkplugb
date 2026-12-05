// SPDX-License-Identifier: MIT

package mqtt5

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"slices"
	"sync"

	sparkplugb "github.com/otfabric/go-sparkplugb"
)

// MaxAbandonedTLSCallbacks bounds the callbacks of a Transport's TLSConfig
// that did not return within their Connect's ConnectTimeout and still run,
// over all its connections (since mqtt5/v0.3.0). While that many run, a
// handshake that would call one fails at once, without calling it. A
// callback that does not return holds a goroutine each, and no more.
const MaxAbandonedTLSCallbacks = 4

var (
	errTLSCallbackTimeout = errors.New("sparkplugb: mqtt5: TLS callback did not return within the Connect")
	errTLSCallbackBusy    = errors.New("sparkplugb: mqtt5: TLS callback not called: too many earlier ones did not return")
)

// tlsCallbacks counts the TLS callbacks abandoned by their Connect.
type tlsCallbacks struct {
	mu        sync.Mutex
	running   int    // abandoned, still running
	abandoned uint64 // abandoned in all
	notCalled uint64 // not called while running reached the bound
}

// tlsConfig returns a copy of TLSConfig, or nil, whose client-side
// callbacks (VerifyPeerCertificate, VerifyConnection, GetClientCertificate,
// EncryptedClientHelloRejectionVerify) run on a goroutine of their own,
// each waited for within ctx, the Connect's, with copies of their inputs.
// So a callback that does not return holds neither the goroutine that
// called Connect, which may be one of a runtime's (an edge node's walk to
// another server), nor the Connects after it.
func (t *Transport) tlsConfig(ctx context.Context) *tls.Config {
	c := t.TLSConfig.Clone()
	if c == nil {
		return nil
	}
	if f := c.VerifyPeerCertificate; f != nil {
		c.VerifyPeerCertificate = func(raw [][]byte, chains [][]*x509.Certificate) error {
			raw = cloneRaw(raw)
			chains = cloneChains(chains)
			return t.tlsCall(ctx, "TLSConfig.VerifyPeerCertificate", func() error { return f(raw, chains) })
		}
	}
	if f := c.VerifyConnection; f != nil {
		c.VerifyConnection = func(cs tls.ConnectionState) error {
			cs = cloneState(cs)
			return t.tlsCall(ctx, "TLSConfig.VerifyConnection", func() error { return f(cs) })
		}
	}
	if f := c.EncryptedClientHelloRejectionVerify; f != nil {
		c.EncryptedClientHelloRejectionVerify = func(cs tls.ConnectionState) error {
			cs = cloneState(cs)
			return t.tlsCall(ctx, "TLSConfig.EncryptedClientHelloRejectionVerify", func() error { return f(cs) })
		}
	}
	if f := c.GetClientCertificate; f != nil {
		c.GetClientCertificate = func(cri *tls.CertificateRequestInfo) (*tls.Certificate, error) {
			// The request keeps its context; what it holds of the
			// handshake's buffers is copied.
			cri.AcceptableCAs = cloneRaw(cri.AcceptableCAs)
			cri.SignatureSchemes = slices.Clone(cri.SignatureSchemes)
			var cert *tls.Certificate
			err := t.tlsCall(ctx, "TLSConfig.GetClientCertificate", func() (err error) {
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
// and waits for it within ctx. One that has not returned when ctx ends is
// abandoned, and counted until it returns; while MaxAbandonedTLSCallbacks
// of them run, f is not called. A panic or a runtime.Goexit fails the
// handshake.
func (t *Transport) tlsCall(ctx context.Context, name string, f func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b := &t.tlsb
	b.mu.Lock()
	if b.running >= MaxAbandonedTLSCallbacks {
		b.notCalled++
		b.mu.Unlock()
		return errTLSCallbackBusy
	}
	b.mu.Unlock()
	done := make(chan struct{})
	var err error
	finished, gaveUp := false, false // under b.mu
	go func() {
		returned := false
		defer func() {
			r := recover()
			b.mu.Lock()
			defer b.mu.Unlock()
			switch {
			case returned:
			case r != nil:
				err = fmt.Errorf("sparkplugb: mqtt5: %s panicked: %v", name, r)
			default:
				err = fmt.Errorf("sparkplugb: mqtt5: %s: %w", name, sparkplugb.ErrCallbackExited)
			}
			finished = true
			if gaveUp {
				b.running--
			}
			close(done)
		}()
		e := f()
		b.mu.Lock()
		err = e
		b.mu.Unlock()
		returned = true
	}()
	select {
	case <-done:
	case <-ctx.Done():
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if finished {
		return err
	}
	gaveUp = true
	b.running++
	b.abandoned++
	return fmt.Errorf("%w: %w", errTLSCallbackTimeout, context.Cause(ctx))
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
