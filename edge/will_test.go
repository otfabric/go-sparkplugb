// SPDX-License-Identifier: MIT

package edge

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"testing"
	"testing/synctest"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/internal/fake"
	"github.com/otfabric/go-sparkplugb/mqtt"
)

// Sparkplug B 3.0, 6.4.25 (tck-id-payloads-ndeath-will-message-publisher-
// disconnect-mqtt50): over MQTT 5.0, the DISCONNECT of an edge node carries
// the reason code "Disconnect with Will Message" (0x04). Over MQTT 3.1.1
// (-mqtt311) the node publishes its NDEATH before the DISCONNECT, which
// discards the will. The tests of this file check each way the node ends a
// connection, on a transport that can ask for the will and on one that
// cannot.

// noWillTransport hides the WillDisconnecter of the transport it wraps and
// keeps its IdentitySubscriber, whose resolver the node calls.
type noWillTransport struct {
	plainTransport
	mqtt.IdentitySubscriber
}

// reasons fails the test unless the transport's DISCONNECTs carried want.
func reasons(t *testing.T, tr *fake.Transport, want ...byte) {
	t.Helper()
	if got := tr.Reasons(); !slices.Equal(got, want) {
		t.Errorf("DISCONNECT reason codes %#v, want %#v", got, want)
	}
}

// Disconnect after the birth: the NDEATH goes out first, then the
// DISCONNECT with the will.
func TestWillDisconnectAfterBirth(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &fake.Transport{}
		n := genNode(t, tr, nil)
		defer n.Close(context.Background())
		g := tr.HoldDisconnect()
		defer g.Open()
		done := async(func() error { return n.Disconnect(context.Background()) })
		<-g.Arrived
		if p := tr.Published(fake.On(1, "/NDEATH/")); len(p) != 1 {
			t.Errorf("%d NDEATHs before the DISCONNECT, want 1", len(p))
		}
		g.Open()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		reasons(t, tr, fake.ReasonWithWill)
	})
}

// Every way the node ends a connection sends the DISCONNECT with the will:
// Close, a walk after an offline STATE, the end of the connection after a
// runtime.Goexit, a Disconnect before the birth, one whose NDEATH failed,
// and a Connect that fails after the transport connected.
func TestWillTerminationPaths(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*Config)
		end  func(t *testing.T, tr *fake.Transport, n *Node)
		// ndeaths is the number of NDEATHs the node publishes.
		ndeaths int
	}{
		{"Close", nil, func(t *testing.T, _ *fake.Transport, n *Node) {
			if err := n.Close(context.Background()); err != nil {
				t.Fatal(err)
			}
		}, 1},
		{"walk", func(c *Config) { c.PrimaryHostID = "host" }, func(t *testing.T, tr *fake.Transport, n *Node) {
			tr.Deliver(1, stateTopic, hostState(false, 2))
			synctest.Wait()
			if err := n.Close(context.Background()); err != nil {
				t.Fatal(err)
			}
		}, 1},
		{"Goexit", nil, func(t *testing.T, tr *fake.Transport, n *Node) {
			// The transport's resolver ends the transport's goroutine.
			tr.Resolve = func(string) sparkplugb.PublisherIdentity { runtime.Goexit(); return sparkplugb.PublisherIdentity{} }
			done := make(chan struct{})
			go func() {
				defer close(done)
				tr.Deliver(1, genNCMD, command(t, boolMetric("valve", true)))
			}()
			<-done
			if err := n.WaitDisconnected(context.Background()); err != nil {
				t.Fatal(err)
			}
		}, 1},
		{"Disconnect before birth", nil, func(t *testing.T, tr *fake.Transport, n *Node) {
			// genNode published the birth: a second connection without one.
			if err := n.Disconnect(context.Background()); err != nil {
				t.Fatal(err)
			}
			if err := n.Connect(context.Background()); err != nil {
				t.Fatal(err)
			}
			if err := n.Disconnect(context.Background()); err != nil {
				t.Fatal(err)
			}
		}, 1},
		{"failed NDEATH", nil, func(t *testing.T, tr *fake.Transport, n *Node) {
			tr.FailPublish(fake.Topic("/NDEATH/"))
			if err := n.Disconnect(context.Background()); err != nil {
				t.Fatal(err)
			}
		}, 0},
		{"failed Connect", nil, func(t *testing.T, tr *fake.Transport, n *Node) {
			if err := n.Disconnect(context.Background()); err != nil {
				t.Fatal(err)
			}
			tr.AfterSubscribe = func(string) { tr.Lose(tr.Conn()) }
			if err := n.Connect(context.Background()); err == nil {
				t.Fatal("Connect succeeded on a lost connection")
			}
		}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				tr := &fake.Transport{}
				n := genNode(t, tr, tc.edit)
				defer n.Close(context.Background())
				tc.end(t, tr, n)
				synctest.Wait()
				if p := tr.Published(fake.On(1, "/NDEATH/")); len(p) != tc.ndeaths {
					t.Errorf("%d NDEATHs, want %d", len(p), tc.ndeaths)
				}
				for i, r := range tr.Reasons() {
					if r != fake.ReasonWithWill {
						t.Errorf("DISCONNECT %d: reason code %#x, want 0x04", i+1, r)
					}
				}
				if len(tr.Reasons()) == 0 {
					t.Error("no DISCONNECT")
				}
			})
		})
	}
}

// A connection that cannot ask for the will (errors.ErrUnsupported), and a
// transport without the capability, get a plain DISCONNECT after the
// NDEATH, as over MQTT 3.1.1.
func TestWillUnsupported(t *testing.T) {
	for name, wrap := range map[string]bool{"unsupported connection": false, "transport without the capability": true} {
		t.Run(name, func(t *testing.T) {
			tr := &fake.Transport{WillErr: fmt.Errorf("fake: MQTT 3.1.1: %w", errors.ErrUnsupported)}
			var n *Node
			if wrap {
				tr.WillErr = nil
				cfg := testConfig()
				var err error
				if n, err = New(plainTransport{tr}, cfg); err != nil {
					t.Fatal(err)
				}
				if err := n.Connect(context.Background()); err != nil {
					t.Fatal(err)
				}
				if err := n.PublishBirth(context.Background(), nil); err != nil {
					t.Fatal(err)
				}
			} else {
				n = genNode(t, tr, nil)
			}
			if err := n.Disconnect(context.Background()); err != nil {
				t.Fatal(err)
			}
			reasons(t, tr, fake.ReasonNormal)
			if p := tr.Published(fake.On(1, "/NDEATH/")); len(p) != 1 {
				t.Errorf("%d NDEATHs, want 1", len(p))
			}
			if c := tr.Conn(); c != 0 {
				t.Errorf("connection %d still up", c)
			}
		})
	}
}

// An error of DisconnectWithWill other than errors.ErrUnsupported is the
// error of Disconnect: the connection ended, and no second DISCONNECT goes
// out.
func TestWillDisconnectError(t *testing.T) {
	boom := errors.New("write failed")
	tr := &fake.Transport{WillErr: boom}
	n := genNode(t, tr, nil)
	defer n.Close(context.Background())
	if err := n.Disconnect(context.Background()); !errors.Is(err, boom) {
		t.Fatalf("Disconnect: %v, want %v", err, boom)
	}
	reasons(t, tr, fake.ReasonWithWill)
}

// TestWillBeforeBirth is the regression test of a DISCONNECT before the
// NBIRTH. Sparkplug B 3.0.0, 6.4.25 (printed page 93),
// tck-id-payloads-ndeath-will-message-publisher-disconnect-mqtt50: an edge
// node over MQTT 5.0 that sends a DISCONNECT MUST set the reason code
// "Disconnect with Will Message". The requirement has no exception for a
// node that has not published an NBIRTH on the connection, so the node sends
// 0x04 then too, without an NDEATH of its own: the broker publishes the will,
// whose bdSeq no NBIRTH used. A transport without the capability gets the
// plain DISCONNECT (0x00), as before.
//
// Each case ends one or more connections, none of them born when it ends,
// along a different path: Disconnect and Close (disconnect), a walk after
// an offline STATE (walkServers), a transport resolver that called runtime.Goexit
// (callbackExited), a Connect that fails after the transport connected
// (abortConnect), a walk's Connect that a callback ended (abandonConnect),
// and a connection whose born predecessor was lost (makeConnLostHandler).
func TestWillBeforeBirth(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*Config)
		run  func(t *testing.T, tr *fake.Transport, n *Node)
		// disconnects is the number of DISCONNECTs, ndeaths that of the
		// NDEATHs the node publishes, and births that of its NBIRTHs.
		disconnects, ndeaths, births int
	}{
		{"Disconnect", nil, func(t *testing.T, _ *fake.Transport, n *Node) {
			mustConnect(t, n)
			if err := n.Disconnect(context.Background()); err != nil {
				t.Fatal(err)
			}
		}, 1, 0, 0},
		{"Close", nil, func(t *testing.T, _ *fake.Transport, n *Node) {
			mustConnect(t, n)
			if err := n.Close(context.Background()); err != nil {
				t.Fatal(err)
			}
		}, 1, 0, 0},
		{"Close waiting for the primary host", func(c *Config) { c.PrimaryHostID = "host" }, func(t *testing.T, _ *fake.Transport, n *Node) {
			mustConnect(t, n)
			if s := n.State(); s != WaitingForPrimaryHost {
				t.Fatalf("state %v, want WaitingForPrimaryHost", s)
			}
			if err := n.Close(context.Background()); err != nil {
				t.Fatal(err)
			}
		}, 1, 0, 0},
		// The NBIRTH failed on its way to the broker. The node counts the
		// session from the NBIRTH it handed to the transport, and publishes
		// its NDEATH: what this case pins is the DISCONNECT after it.
		{"failed NBIRTH", nil, func(t *testing.T, tr *fake.Transport, n *Node) {
			mustConnect(t, n)
			tr.FailPublish(fake.Topic("/NBIRTH/"))
			if err := n.PublishBirth(context.Background(), nil); !errors.Is(err, fake.ErrPublish) {
				t.Fatalf("PublishBirth: %v, want %v", err, fake.ErrPublish)
			}
			if err := n.Disconnect(context.Background()); err != nil {
				t.Fatal(err)
			}
		}, 1, 1, 0},
		// The primary host goes offline before the node published its
		// NBIRTH: the walk ends connection 1, and Close connection 2, which
		// waits for the host.
		{"walk", func(c *Config) { c.PrimaryHostID = "host" }, func(t *testing.T, tr *fake.Transport, n *Node) {
			mustConnect(t, n)
			tr.Deliver(1, stateTopic, hostState(true, 1))
			tr.Deliver(1, stateTopic, hostState(false, 2))
			synctest.Wait()
			if c := tr.Conn(); c != 2 {
				t.Fatalf("connection up = %d, want 2", c)
			}
			if err := n.Close(context.Background()); err != nil {
				t.Fatal(err)
			}
		}, 2, 0, 0},
		{"Goexit", func(c *Config) { c.PrimaryHostID = "host" }, func(t *testing.T, tr *fake.Transport, n *Node) {
			mustConnect(t, n)
			// The transport's resolver ends the transport's goroutine.
			tr.Resolve = func(string) sparkplugb.PublisherIdentity { runtime.Goexit(); return sparkplugb.PublisherIdentity{} }
			done := make(chan struct{})
			go func() {
				defer close(done)
				tr.Deliver(1, stateTopic, hostState(true, 1))
			}()
			<-done
			if err := n.WaitDisconnected(context.Background()); err != nil {
				t.Fatal(err)
			}
		}, 1, 0, 0},
		{"failed Connect", nil, func(t *testing.T, tr *fake.Transport, n *Node) {
			tr.AfterSubscribe = func(string) { tr.Lose(tr.Conn()) }
			if err := n.Connect(context.Background()); err == nil {
				t.Fatal("Connect succeeded on a lost connection")
			}
		}, 1, 0, 0},
		{"abandoned Connect", func(c *Config) { c.PrimaryHostID = "host" }, func(t *testing.T, _ *fake.Transport, n *Node) {
			mustConnect(t, n)
			n.abandonConnect(context.Background(), 1)
			if s := n.State(); s != Disconnected {
				t.Fatalf("state %v, want Disconnected", s)
			}
		}, 1, 0, 0},
		// Connection 1 is born and lost, which sends no DISCONNECT; the node
		// connects again and disconnects before the NBIRTH of connection 2.
		{"lost, then Disconnect before the rebirth", nil, func(t *testing.T, tr *fake.Transport, n *Node) {
			mustConnect(t, n)
			if err := n.PublishBirth(context.Background(), nil); err != nil {
				t.Fatal(err)
			}
			tr.Lose(1)
			mustConnect(t, n)
			if err := n.Disconnect(context.Background()); err != nil {
				t.Fatal(err)
			}
		}, 1, 0, 1},
	} {
		for _, will := range []bool{true, false} {
			name, reason := tc.name+"/WillDisconnecter", fake.ReasonWithWill
			if !will {
				name, reason = tc.name+"/transport without the capability", fake.ReasonNormal
			}
			t.Run(name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					tr := &fake.Transport{}
					cfg := testConfig()
					if tc.edit != nil {
						tc.edit(&cfg)
					}
					var mt mqtt.Transport = tr
					if !will {
						mt = noWillTransport{plainTransport{tr}, tr}
					}
					n, err := New(mt, cfg)
					if err != nil {
						t.Fatal(err)
					}
					defer n.Close(context.Background())
					tc.run(t, tr, n)
					synctest.Wait()
					reasons(t, tr, slices.Repeat([]byte{reason}, tc.disconnects)...)
					if p := tr.Published(topicHas("/NDEATH/")); len(p) != tc.ndeaths {
						t.Errorf("%d NDEATHs, want %d", len(p), tc.ndeaths)
					}
					if p := tr.Published(topicHas("/NBIRTH/")); len(p) != tc.births {
						t.Errorf("%d NBIRTHs, want %d", len(p), tc.births)
					}
					if c := tr.Conn(); c != 0 {
						t.Errorf("connection %d still up", c)
					}
				})
			})
		}
	}
}

// mustConnect connects n.
func mustConnect(t *testing.T, n *Node) {
	t.Helper()
	if err := n.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// topicHas is a filter for Published: the messages of every connection
// whose topic contains part.
func topicHas(part string) func(fake.Pub) bool {
	return func(p fake.Pub) bool { return strings.Contains(p.Topic, part) }
}
