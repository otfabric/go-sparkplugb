// SPDX-License-Identifier: MIT

package edge

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"testing"
	"testing/synctest"

	"github.com/otfabric/go-sparkplugb/internal/fake"
	pb "github.com/otfabric/go-sparkplugb/proto"
)

// Sparkplug B 3.0, 6.4.25 (tck-id-payloads-ndeath-will-message-publisher-
// disconnect-mqtt50): over MQTT 5.0, the DISCONNECT of an edge node carries
// the reason code "Disconnect with Will Message" (0x04). Over MQTT 3.1.1
// (-mqtt311) the node publishes its NDEATH before the DISCONNECT, which
// discards the will. The tests of this file check each way the node ends a
// connection, on a transport that can ask for the will and on one that
// cannot.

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
		{"Goexit", func(c *Config) {
			c.OnNodeCmd = func(string, []*pb.Payload_Metric) { runtime.Goexit() }
		}, func(t *testing.T, tr *fake.Transport, n *Node) {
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
