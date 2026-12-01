// SPDX-License-Identifier: MIT

package host

import (
	"bytes"
	"context"
	"errors"
	"runtime"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/otfabric/go-sparkplugb/internal/fake"
	"github.com/otfabric/go-sparkplugb/mqtt"
	"github.com/otfabric/go-sparkplugb/payload"
	"github.com/otfabric/go-sparkplugb/topic"
)

// The tests of this file put the end of one connection and the start of the
// next in a fixed order, in a testing/synctest bubble, as those of package
// edge do. Before connection generations (v0.10.0), a Connect during the
// STATE death of the previous connection had that connection's Disconnect
// end the new one, and a late OnConnectionLost of an earlier connection made
// the host Disconnected on a connection that was up.

// isDeath accepts the STATE death of the host.
func isDeath(t string, p []byte) bool {
	return t == topic.ForState("testHost") && bytes.Contains(p, []byte(`"online":false`))
}

// genRuntime returns a runtime on a fake transport, connected on connection 1.
func genRuntime(t *testing.T, tr *fake.Transport, edit func(*Config)) *App {
	t.Helper()
	cfg := testConfig()
	if edit != nil {
		edit(&cfg)
	}
	a, err := New(tr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	return a
}

// async runs f on a goroutine and returns its result on a channel.
func async(f func() error) <-chan error {
	ch := make(chan error, 1)
	go func() { ch <- f() }()
	return ch
}

// pending fails the test when ch has a value: the call has returned.
func pending(t *testing.T, what string, ch <-chan error) {
	t.Helper()
	select {
	case err := <-ch:
		t.Fatalf("%s returned (%v) before the previous connection was retired", what, err)
	default:
	}
}

// checkSecondUp checks that connection 2 is up with the runtime connected on
// it, and that nothing of connection 1 went out on it.
func checkSecondUp(t *testing.T, tr *fake.Transport, a *App) {
	t.Helper()
	if c := tr.Conn(); c != 2 {
		t.Errorf("connection up = %d, want 2: the end of connection 1 ended it", c)
	}
	if s := a.State(); s != Connected {
		t.Errorf("state %s, want connected", s)
	}
	for _, p := range tr.Published(fake.On(2, "STATE")) {
		if isDeath(p.Topic, p.Payload) {
			t.Error("a STATE death went out on connection 2")
		}
	}
}

// Disconnect and Connect on two goroutines: the Connect waits until the
// previous connection is retired.
func TestGenerationDisconnectThenConnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &fake.Transport{}
		a := genRuntime(t, tr, nil)
		defer a.Close(context.Background())
		ctx := context.Background()

		g := tr.HoldPublish(isDeath)
		defer g.Open() // a failed test leaves no call held
		disconnected := async(func() error { return a.Disconnect(ctx) })
		synctest.Wait()
		if s := a.State(); s != Disconnected {
			t.Fatalf("state %s while the connection ends, want disconnected", s)
		}
		connected := async(func() error { return a.Connect(ctx) })
		synctest.Wait()
		pending(t, "Connect", connected)
		if c := tr.Conns(); c != 1 {
			t.Fatalf("Connect reached the transport (%d connections) before the end of the previous one", c)
		}

		g.Open()
		if err := <-disconnected; err != nil {
			t.Fatal(err)
		}
		if err := <-connected; err != nil {
			t.Fatal(err)
		}
		if d := tr.Disconnects(); d != 1 {
			t.Errorf("%d Disconnects, want 1", d)
		}
		checkSecondUp(t, tr, a)
	})
}

// A transport slow to close its connection: Connect waits for its
// Disconnect, as long as its ctx allows.
func TestGenerationSlowDisconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &fake.Transport{}
		a := genRuntime(t, tr, nil)
		defer a.Close(context.Background())

		g := tr.HoldDisconnect()
		defer g.Open() // a failed test leaves no call held
		disconnected := async(func() error { return a.Disconnect(context.Background()) })
		synctest.Wait()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := a.Connect(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Connect while the transport disconnects: %v, want DeadlineExceeded", err)
		}
		if s := a.State(); s != Disconnected {
			t.Errorf("state %s after the Connect gave up, want disconnected", s)
		}
		g.Open()
		if err := <-disconnected; err != nil {
			t.Fatal(err)
		}
		if err := a.Connect(context.Background()); err != nil {
			t.Fatal(err)
		}
		checkSecondUp(t, tr, a)
	})
}

// Connect from OnState with Disconnected, after Disconnect and after a lost
// connection: the connection it opens stays up.
func TestGenerationReconnectFromOnState(t *testing.T) {
	for _, end := range []string{"Disconnect", "lost"} {
		t.Run(end, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				tr := &fake.Transport{}
				var a *App
				var once sync.Once
				again := make(chan error, 1)
				a = genRuntime(t, tr, func(c *Config) {
					c.OnState = func(old, new State) {
						if old == Connected && new == Disconnected {
							once.Do(func() { again <- a.Connect(context.Background()) })
						}
					}
				})
				defer a.Close(context.Background())
				if end == "Disconnect" {
					if err := a.Disconnect(context.Background()); err != nil {
						t.Fatal(err)
					}
				} else {
					tr.Lose(1)
				}
				synctest.Wait()
				if err := <-again; err != nil {
					t.Fatal(err)
				}
				checkSecondUp(t, tr, a)
			})
		})
	}
}

// The callbacks of connection 1 that run after connection 2 started change
// nothing of it: a late OnConnectionLost, a late message, the cleanup after
// a Goexit.
func TestGenerationStaleCallbacks(t *testing.T) {
	birth, err := payload.Encode(payload.NewPayload(0, payload.BdSeqMetric(1)))
	if err != nil {
		t.Fatal(err)
	}
	nbirth := topic.Topic{GroupID: "g1", Type: topic.NBIRTH, EdgeNodeID: "n1"}.String()
	for _, tc := range []struct {
		name  string
		stale func(t *testing.T, tr *fake.Transport, a *App)
	}{
		{"OnConnectionLost", func(_ *testing.T, tr *fake.Transport, _ *App) { tr.Lose(1) }},
		{"NBIRTH", func(t *testing.T, tr *fake.Transport, a *App) {
			if !tr.Deliver(1, nbirth, birth) {
				t.Fatal("no handler")
			}
			if a.GetNode("g1", "n1") != nil {
				t.Error("an NBIRTH delivered on connection 1 was applied")
			}
		}},
		{"Goexit cleanup", func(_ *testing.T, _ *fake.Transport, a *App) { a.callbackExited(1) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				tr := &fake.Transport{}
				a := genRuntime(t, tr, nil)
				defer a.Close(context.Background())
				if err := a.Disconnect(context.Background()); err != nil {
					t.Fatal(err)
				}
				if err := a.Connect(context.Background()); err != nil {
					t.Fatal(err)
				}
				tc.stale(t, tr, a)
				synctest.Wait()
				if d := tr.Disconnects(); d != 1 {
					t.Errorf("%d Disconnects, want 1", d)
				}
				checkSecondUp(t, tr, a)
				if !tr.Deliver(2, nbirth, birth) || a.GetNode("g1", "n1") == nil {
					t.Error("an NBIRTH on connection 2 was not applied")
				}
			})
		})
	}
}

// Disconnect while a Connect waits for its Subscribe: the Connect returns an
// error that matches mqtt.ErrConnectionLost and leaves the next connection
// alone.
func TestGenerationDisconnectDuringConnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &fake.Transport{}
		a, err := New(tr, testConfig())
		if err != nil {
			t.Fatal(err)
		}
		defer a.Close(context.Background())
		ctx := context.Background()

		g := tr.HoldSubscribe(topic.Namespace + "/#")
		defer g.Open() // a failed test leaves no call held
		first := async(func() error { return a.Connect(ctx) })
		synctest.Wait()
		if err := a.Disconnect(ctx); err != nil {
			t.Fatal(err)
		}
		second := async(func() error { return a.Connect(ctx) })
		synctest.Wait()
		pending(t, "the second Connect", second)
		g.Open()
		if err := <-first; !errors.Is(err, mqtt.ErrConnectionLost) {
			t.Errorf("the first Connect: %v, want ErrConnectionLost", err)
		}
		if err := <-second; err != nil {
			t.Fatal(err)
		}
		if d := tr.Disconnects(); d != 1 {
			t.Errorf("%d Disconnects, want 1", d)
		}
		checkSecondUp(t, tr, a)
	})
}

// WaitDisconnected waits while the runtime is connected and while it retires
// a connection, and returns once it is done or Closed.
func TestWaitDisconnected(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &fake.Transport{}
		a, err := New(tr, testConfig())
		if err != nil {
			t.Fatal(err)
		}
		if err := a.WaitDisconnected(context.Background()); err != nil {
			t.Errorf("WaitDisconnected before Connect: %v", err)
		}
		if err := a.Connect(context.Background()); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := a.WaitDisconnected(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("WaitDisconnected while connected: %v", err)
		}
		g := tr.HoldDisconnect()
		defer g.Open() // a failed test leaves no call held
		closed := async(func() error { return a.Close(context.Background()) })
		synctest.Wait()
		waited := async(func() error { return a.WaitDisconnected(context.Background()) })
		synctest.Wait()
		pending(t, "WaitDisconnected", waited)
		g.Open()
		if err := <-waited; err != nil {
			t.Fatal(err)
		}
		if tr.Conn() != 0 {
			t.Error("WaitDisconnected returned before the Disconnect")
		}
		if err := <-closed; err != nil {
			t.Fatal(err)
		}
		if err := a.WaitDisconnected(context.Background()); err != nil {
			t.Errorf("WaitDisconnected after Close: %v", err)
		}
	})
}

// Close while the transport's Connect is under way, which then fails: the
// Connect returns ErrClosed.
func TestGenerationCloseWhileConnectFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &fake.Transport{}
		a, err := New(tr, testConfig())
		if err != nil {
			t.Fatal(err)
		}
		g := tr.HoldConnect()
		defer g.Open()
		ctx, cancel := context.WithCancel(context.Background())
		connected := async(func() error { return a.Connect(ctx) })
		synctest.Wait()
		if err := a.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
		cancel() // the transport's Connect fails
		if err := <-connected; !errors.Is(err, ErrClosed) {
			t.Errorf("Connect: %v, want ErrClosed", err)
		}
		if s := a.State(); s != Closed {
			t.Errorf("state %s, want closed", s)
		}
	})
}

// A connection lost right after a Subscribe of Connect succeeded: the
// Connect returns an error that matches mqtt.ErrConnectionLost.
func TestGenerationLostAfterSubscribe(t *testing.T) {
	tr := &fake.Transport{}
	tr.AfterSubscribe = func(topic string) { tr.Lose(1) }
	a, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close(context.Background())
	if err := a.Connect(context.Background()); !errors.Is(err, mqtt.ErrConnectionLost) {
		t.Errorf("Connect: %v, want ErrConnectionLost", err)
	}
	if s := a.State(); s != Disconnected {
		t.Errorf("state %s, want disconnected", s)
	}
}

// Close while the STATE birth is on its way: the STATE death goes out after
// it, and Connect returns ErrClosed.
func TestGenerationCloseDuringStateBirth(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &fake.Transport{}
		a, err := New(tr, testConfig())
		if err != nil {
			t.Fatal(err)
		}
		g := tr.HoldPublish(func(t string, p []byte) bool { return !isDeath(t, p) })
		defer g.Open()
		connected := async(func() error { return a.Connect(context.Background()) })
		synctest.Wait()
		closed := async(func() error { return a.Close(context.Background()) })
		// Close waits for the STATE birth (stateMu), which synctest.Wait
		// does not see as blocked: wait until it has closed the host.
		for !a.isClosed() {
			runtime.Gosched()
		}
		g.Open()
		if err := <-connected; !errors.Is(err, ErrClosed) {
			t.Errorf("Connect: %v, want ErrClosed", err)
		}
		if err := <-closed; err != nil {
			t.Fatal(err)
		}
		pubs := tr.Published(nil)
		if len(pubs) != 2 || isDeath(pubs[0].Topic, pubs[0].Payload) || !isDeath(pubs[1].Topic, pubs[1].Payload) {
			t.Errorf("published %+v, want the STATE birth, then the death", pubs)
		}
	})
}

// isClosed reports whether Close was called.
func (a *App) isClosed() bool {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.closed
}
