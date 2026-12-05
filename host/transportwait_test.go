// SPDX-License-Identifier: MIT

package host

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/internal/fake"
	"github.com/otfabric/go-sparkplugb/topic"
)

// isBirth accepts the STATE birth of the host.
func isBirth(t string, p []byte) bool {
	return t == topic.ForState("testHost") && bytes.Contains(p, []byte(`"online":true`))
}

// TestDisconnectBoundsItsWaitForTheStateBirth (C11): Disconnect waits for a
// Connect whose STATE birth is in a transport that does not return when its
// context ends at most MaxTransportWait, then publishes the STATE death,
// counted. Before v0.13.0 it waited without bound, and so did Close.
func TestDisconnectBoundsItsWaitForTheStateBirth(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &fake.Transport{}
		cfg := testConfig()
		cfg.Logger = sparkplugb.NopLogger()
		a, err := New(tr, cfg)
		if err != nil {
			t.Fatal(err)
		}
		g := tr.StallPublish(isBirth)
		connected := make(chan error, 1)
		go func() { connected <- a.Connect(context.Background()) }()
		<-g.Arrived
		start := time.Now()
		if err := a.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
		if d := time.Since(start); d != sparkplugb.MaxTransportWait {
			t.Errorf("Close returned after %v, want MaxTransportWait", d)
		}
		if n := len(tr.Published(func(p fake.Pub) bool { return isDeath(p.Topic, p.Payload) })); n != 1 {
			t.Errorf("%d STATE deaths, want 1", n)
		}
		if got := a.DeliveryStats().TransportWaitsAbandoned; got != 1 {
			t.Errorf("TransportWaitsAbandoned %d, want 1", got)
		}
		g.Open()
		if err := <-connected; !errors.Is(err, ErrClosed) {
			t.Errorf("Connect: %v, want ErrClosed", err)
		}
	})
}

// TestConnectWaitsForTheStateLockWithinItsContext: a Connect that waits for
// the STATE lock gives up when its ctx ends, or with Close.
func TestConnectWaitsForTheStateLockWithinItsContext(t *testing.T) {
	for _, closing := range []bool{false, true} {
		t.Run(map[bool]string{false: "ctx", true: "Close"}[closing], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				tr := &fake.Transport{}
				cfg := testConfig()
				cfg.Logger = sparkplugb.NopLogger()
				a, err := New(tr, cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer a.Close(context.Background())
				// Held as a Disconnect in a transport that does not
				// return holds it, once Connect has subscribed.
				tr.AfterSubscribe = func(s string) {
					if s == topic.Namespace+"/#" && !a.stateMu.TryLock() {
						t.Error("the STATE lock is held")
					}
				}
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				if closing {
					go func() {
						time.Sleep(time.Millisecond)
						_ = a.Close(context.Background())
					}()
					ctx = context.Background()
				}
				err = a.Connect(ctx)
				want := error(context.DeadlineExceeded)
				if closing {
					want = ErrClosed
				}
				if !errors.Is(err, want) {
					t.Errorf("Connect: %v, want %v", err, want)
				}
				a.stateMu.Unlock()
			})
		})
	}
}
