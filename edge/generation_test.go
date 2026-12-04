// SPDX-License-Identifier: MIT

package edge

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/internal/fake"
	"github.com/otfabric/go-sparkplugb/mqtt"
	pb "github.com/otfabric/go-sparkplugb/proto"
	"github.com/otfabric/go-sparkplugb/topic"
)

// The tests of this file put the end of one connection and the start of the
// next in a fixed order, in a testing/synctest bubble: the fake transport
// holds the NDEATH, the Disconnect or a publish of the first connection
// until the test has started the second. Before connection generations
// (v0.10.0), each of them failed: the late NDEATH went out on the new
// connection, and the late Disconnect ended it.

const (
	genNCMD    = "spBv1.0/testGroup/NCMD/testNode"
	stateTopic = "spBv1.0/STATE/host"
)

// genNode returns a node on a fake transport, connected and born on
// connection 1.
func genNode(t *testing.T, tr *fake.Transport, edit func(*Config)) *Node {
	t.Helper()
	cfg := testConfig()
	if edit != nil {
		edit(&cfg)
	}
	n, err := New(tr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	if cfg.PrimaryHostID != "" {
		tr.Deliver(1, topic.ForState(cfg.PrimaryHostID), hostState(true, 1))
	}
	if err := n.PublishBirth(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	return n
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

// checkSecondUp checks that connection 2 is up with the node online on it,
// and that nothing of connection 1 went out on it.
func checkSecondUp(t *testing.T, tr *fake.Transport, n *Node) {
	t.Helper()
	if c := tr.Conn(); c != 2 {
		t.Errorf("connection up = %d, want 2: the end of connection 1 ended it", c)
	}
	if s := n.State(); s != Online {
		t.Errorf("state %s, want online", s)
	}
	if p := tr.Published(fake.On(2, "/NDEATH/")); len(p) != 0 {
		t.Errorf("an NDEATH went out on connection 2: %d", len(p))
	}
}

// Disconnect and Connect on two goroutines: the Connect waits until the
// NDEATH of the first connection went out on it and its Disconnect returned.
func TestGenerationDisconnectThenConnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &fake.Transport{}
		n := genNode(t, tr, nil)
		defer n.Close(context.Background())
		ctx := context.Background()

		g := tr.HoldPublish(fake.Topic("/NDEATH/"))
		defer g.Open() // a failed test leaves no call held
		disconnected := async(func() error { return n.Disconnect(ctx) })
		synctest.Wait()
		if s := n.State(); s != Disconnected {
			t.Fatalf("state %s while the NDEATH is held, want disconnected", s)
		}
		connected := async(func() error { return n.Connect(ctx) })
		synctest.Wait()
		pending(t, "Connect", connected)
		if c := tr.Conns(); c != 1 {
			t.Fatalf("Connect reached the transport (%d connections) before the NDEATH", c)
		}

		g.Open()
		if err := <-disconnected; err != nil {
			t.Fatal(err)
		}
		if err := <-connected; err != nil {
			t.Fatal(err)
		}
		if p := tr.Published(fake.On(1, "/NDEATH/")); len(p) != 1 {
			t.Errorf("%d NDEATHs on connection 1, want 1", len(p))
		}
		if d := tr.Disconnects(); d != 1 {
			t.Errorf("%d Disconnects, want 1", d)
		}
		checkSecondUp(t, tr, n)
	})
}

// A transport slow to close its connection: Connect waits for its
// Disconnect, as long as its ctx allows, and leaves the node Disconnected
// when ctx ends first.
func TestGenerationSlowDisconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &fake.Transport{}
		n := genNode(t, tr, nil)
		defer n.Close(context.Background())

		g := tr.HoldDisconnect()
		defer g.Open() // a failed test leaves no call held
		disconnected := async(func() error { return n.Disconnect(context.Background()) })
		synctest.Wait()

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := n.Connect(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Connect while the transport disconnects: %v, want DeadlineExceeded", err)
		}
		if s := n.State(); s != Disconnected {
			t.Errorf("state %s after the Connect gave up, want disconnected", s)
		}
		if c := tr.Conns(); c != 1 {
			t.Errorf("%d connections, want 1", c)
		}
		wctx, wcancel := context.WithTimeout(context.Background(), time.Second)
		defer wcancel()
		if err := n.WaitDisconnected(wctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("WaitDisconnected while the transport disconnects: %v", err)
		}

		g.Open()
		if err := <-disconnected; err != nil {
			t.Fatal(err)
		}
		if err := n.WaitDisconnected(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := n.Connect(context.Background()); err != nil {
			t.Fatal(err)
		}
		// The bdSeq of the Connect that gave up was taken: the will of
		// connection 2 has the next one.
		if n.BdSeq() != 3 {
			t.Errorf("bdSeq %d, want 3", n.BdSeq())
		}
		if err := n.PublishBirth(context.Background(), nil); err != nil {
			t.Fatal(err)
		}
		checkSecondUp(t, tr, n)
	})
}

// recordPublish is Metrics that records OnPublish and can call a function
// from it.
type recordPublish struct {
	NopMetrics
	mu   sync.Mutex
	errs map[string][]error
	then func(messageType string)
}

func (r *recordPublish) OnPublish(mt string, _ time.Duration, err error) {
	r.mu.Lock()
	if r.errs == nil {
		r.errs = make(map[string][]error)
	}
	r.errs[mt] = append(r.errs[mt], err)
	then := r.then
	r.mu.Unlock()
	if then != nil {
		then(mt)
	}
}

func (r *recordPublish) get(mt string) []error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]error(nil), r.errs[mt]...)
}

// An NDEATH the transport fails to publish: the transport is disconnected
// all the same, OnPublish reports the error, and the next connection stays
// up.
func TestGenerationFailedNDEATH(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &fake.Transport{}
		met := &recordPublish{}
		n := genNode(t, tr, func(c *Config) { c.Metrics = met })
		defer n.Close(context.Background())
		ctx := context.Background()

		tr.FailPublish(fake.Topic("/NDEATH/"))
		g := tr.HoldPublish(fake.Topic("/NDEATH/"))
		defer g.Open() // a failed test leaves no call held
		disconnected := async(func() error { return n.Disconnect(ctx) })
		synctest.Wait()
		connected := async(func() error { return n.Connect(ctx) })
		synctest.Wait()
		pending(t, "Connect", connected)

		g.Open()
		if err := <-disconnected; err != nil {
			t.Fatal(err)
		}
		if err := <-connected; err != nil {
			t.Fatal(err)
		}
		if errs := met.get("NDEATH"); len(errs) != 1 || !errors.Is(errs[0], fake.ErrPublish) {
			t.Errorf("OnPublish of the NDEATH: %v", errs)
		}
		if d := tr.Disconnects(); d != 1 {
			t.Errorf("%d Disconnects, want 1", d)
		}
		tr.FailPublish(nil)
		if err := n.PublishBirth(ctx, nil); err != nil {
			t.Fatal(err)
		}
		checkSecondUp(t, tr, n)
	})
}

// Connect from the callbacks that report the end of a connection:
// Metrics.OnPublish of the NDEATH, and OnState with Disconnected after
// Disconnect, a lost connection and a callback that called runtime.Goexit.
// The connection they open stays up.
func TestGenerationReconnectFromCallbacks(t *testing.T) {
	for _, tc := range []struct {
		name string
		end  func(t *testing.T, tr *fake.Transport, n *Node)
	}{
		{"Disconnect", func(t *testing.T, _ *fake.Transport, n *Node) {
			if err := n.Disconnect(context.Background()); err != nil {
				t.Fatal(err)
			}
		}},
		{"lost connection", func(_ *testing.T, tr *fake.Transport, _ *Node) { tr.Lose(1) }},
		{"Goexit in the resolver", func(_ *testing.T, tr *fake.Transport, _ *Node) {
			// The transport's resolver runs on the transport's goroutine:
			// its Goexit ends the connection (the callbacks of the node no
			// longer run there since v0.11.0).
			tr.Resolve = func(string) sparkplugb.PublisherIdentity { runtime.Goexit(); return sparkplugb.PublisherIdentity{} }
			done := make(chan struct{})
			go func() {
				defer close(done)
				tr.Deliver(1, genNCMD, command(t, intMetric(t, "x", 1)))
			}()
			<-done
		}},
	} {
		for _, from := range []string{"OnState", "OnPublish"} {
			if from == "OnPublish" && tc.name == "lost connection" {
				continue // no NDEATH after a lost connection
			}
			t.Run(tc.name+"/"+from, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					tr := &fake.Transport{}
					var n *Node
					var once sync.Once
					again := make(chan error, 1)
					reconnect := func() { once.Do(func() { again <- n.Connect(context.Background()) }) }
					met := &recordPublish{}
					n = genNode(t, tr, func(c *Config) {
						c.Metrics = met
						if from == "OnState" {
							c.OnState = func(old, new State) {
								if old == Online && new == Disconnected {
									reconnect()
								}
							}
						}
					})
					defer n.Close(context.Background())
					if from == "OnPublish" {
						met.mu.Lock()
						met.then = func(mt string) {
							if mt == "NDEATH" {
								reconnect()
							}
						}
						met.mu.Unlock()
					}
					tc.end(t, tr, n)
					synctest.Wait()
					select {
					case err := <-again:
						if err != nil {
							t.Fatalf("Connect from %s: %v", from, err)
						}
					default:
						t.Fatalf("%s was not called", from)
					}
					if err := n.PublishBirth(context.Background(), nil); err != nil {
						t.Fatal(err)
					}
					checkSecondUp(t, tr, n)
				})
			})
		}
	}
}

// A lost connection while a publish waits for the transport: the next
// Connect waits for that publish, which does not go out on the new
// connection.
func TestGenerationLostWithPublishInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &fake.Transport{}
		n := genNode(t, tr, nil)
		defer n.Close(context.Background())
		ctx := context.Background()

		g := tr.HoldPublish(fake.Topic("/NDATA/"))
		defer g.Open() // a failed test leaves no call held
		published := async(func() error { return n.PublishNodeData(ctx, []*pb.Payload_Metric{intMetric(t, "x", 1)}) })
		synctest.Wait()
		tr.Lose(1)
		if s := n.State(); s != Disconnected {
			t.Fatalf("state %s after the lost connection", s)
		}
		connected := async(func() error { return n.Connect(ctx) })
		synctest.Wait()
		pending(t, "Connect", connected)

		g.Open()
		if err := <-published; !errors.Is(err, fake.ErrNotConnected) {
			t.Errorf("the publish of the lost connection: %v, want the transport's error", err)
		}
		if err := <-connected; err != nil {
			t.Fatal(err)
		}
		if p := tr.Published(fake.On(2, "/NDATA/")); len(p) != 0 {
			t.Errorf("the NDATA of connection 1 went out on connection 2")
		}
		if err := n.PublishBirth(ctx, nil); err != nil {
			t.Fatal(err)
		}
		checkSecondUp(t, tr, n)
	})
}

// The callbacks and workers of connection 1 that run after connection 2
// started change nothing of it: a lost connection, a command and a STATE
// delivered late, a rebirth and an abandoned Connect.
func TestGenerationStaleCallbacks(t *testing.T) {
	for _, tc := range []struct {
		name  string
		stale func(t *testing.T, tr *fake.Transport, n *Node)
	}{
		{"OnConnectionLost", func(_ *testing.T, tr *fake.Transport, _ *Node) { tr.Lose(1) }},
		{"NCMD with a rebirth", func(t *testing.T, tr *fake.Transport, _ *Node) {
			if !tr.Deliver(1, genNCMD, command(t, boolMetric("Node Control/Rebirth", true))) {
				t.Fatal("no handler")
			}
		}},
		{"offline STATE", func(t *testing.T, tr *fake.Transport, _ *Node) {
			if !tr.Deliver(1, stateTopic, hostState(false, 99)) {
				t.Fatal("no handler")
			}
		}},
		{"online STATE", func(t *testing.T, tr *fake.Transport, _ *Node) {
			if !tr.Deliver(1, stateTopic, hostState(true, 99)) {
				t.Fatal("no handler")
			}
		}},
		{"rebirth worker", func(_ *testing.T, _ *fake.Transport, n *Node) {
			n.startRebirth(1)
			synctest.Wait()
		}},
		{"rebirth", func(t *testing.T, _ *fake.Transport, n *Node) {
			if err := n.rebirth(context.Background(), 1); !errors.Is(err, errConnectionEnded) {
				t.Errorf("rebirth of connection 1: %v", err)
			}
		}},
		{"abandoned Connect", func(_ *testing.T, _ *fake.Transport, n *Node) { n.abandonConnect(context.Background(), 1) }},
		// The handling of a message that passed the handler's check of its
		// connection just before the next connection started.
		{"STATE handling", func(_ *testing.T, _ *fake.Transport, n *Node) { n.handleState(1, hostState(false, 99), nil) }},
		{"command handling", func(t *testing.T, _ *fake.Transport, n *Node) {
			tp, _ := topic.Parse(genNCMD)
			n.handleCommand(1, tp, command(t, boolMetric("Node Control/Rebirth", true)), nil)
		}},
		{"Goexit cleanup", func(_ *testing.T, _ *fake.Transport, n *Node) { n.callbackExited(1) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				tr := &fake.Transport{}
				var mu sync.Mutex
				var cmds []CommandReport
				var states []HostStateReport
				n := genNode(t, tr, func(c *Config) {
					c.PrimaryHostID = "host"
					c.OnCommand = func(r CommandReport) { mu.Lock(); cmds = append(cmds, r); mu.Unlock() }
					c.OnHostState = func(r HostStateReport) { mu.Lock(); states = append(states, r); mu.Unlock() }
				})
				defer n.Close(context.Background())
				ctx := context.Background()
				if err := n.Disconnect(ctx); err != nil {
					t.Fatal(err)
				}
				if err := n.Connect(ctx); err != nil {
					t.Fatal(err)
				}
				tr.Deliver(2, stateTopic, hostState(true, 50))
				if err := n.PublishBirth(ctx, nil); err != nil {
					t.Fatal(err)
				}
				births := len(tr.Published(fake.On(2, "/NBIRTH/")))

				tc.stale(t, tr, n)
				synctest.Wait()

				if b := len(tr.Published(fake.On(2, "/NBIRTH/"))); b != births {
					t.Errorf("%d NBIRTHs on connection 2, want %d", b, births)
				}
				if d := tr.Disconnects(); d != 1 {
					t.Errorf("%d Disconnects, want 1", d)
				}
				checkSecondUp(t, tr, n)
				mu.Lock()
				defer mu.Unlock()
				for _, r := range cmds {
					if r.Outcome != CommandIgnored || r.Connection != 1 || r.RebirthStarted {
						t.Errorf("command report %+v, want ignored on connection 1", r)
					}
				}
				for _, r := range states {
					if r.Connection == 1 && r.Timestamp == 99 && r.Outcome != HostStateIgnored {
						t.Errorf("STATE report %+v, want ignored", r)
					}
				}
			})
		})
	}
}

// Disconnect while a Connect waits for its Subscribe: the Connect returns an
// error that matches mqtt.ErrConnectionLost, and a Connect after the
// Disconnect waits for that Subscribe; the first Connect leaves the
// transport, and the second connection, alone.
func TestGenerationDisconnectDuringConnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &fake.Transport{}
		n, err := New(tr, testConfig())
		if err != nil {
			t.Fatal(err)
		}
		defer n.Close(context.Background())
		ctx := context.Background()

		g := tr.HoldSubscribe(genNCMD)
		defer g.Open() // a failed test leaves no call held
		first := async(func() error { return n.Connect(ctx) })
		synctest.Wait()
		if err := n.Disconnect(ctx); err != nil {
			t.Fatal(err)
		}
		second := async(func() error { return n.Connect(ctx) })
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
			t.Errorf("%d Disconnects, want 1: the first Connect ended the second connection", d)
		}
		if err := n.PublishBirth(ctx, nil); err != nil {
			t.Fatal(err)
		}
		checkSecondUp(t, tr, n)
	})
}

// A connection lost right after a Subscribe of Connect succeeded: before,
// the Connect went on and left the node online on a connection that had
// ended, for every subscription and with a primary host or without.
func TestGenerationLostAfterSubscribe(t *testing.T) {
	for _, tc := range []struct {
		name, topic string
		primary     bool
	}{
		{"NCMD", genNCMD, false},
		{"DCMD", "spBv1.0/testGroup/DCMD/testNode/+", false},
		{"STATE", stateTopic, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tr := &fake.Transport{}
			tr.AfterSubscribe = func(topic string) {
				if topic == tc.topic {
					tr.Lose(1)
				}
			}
			cfg := testConfig()
			if tc.primary {
				cfg.PrimaryHostID = "host"
			}
			n, err := New(tr, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer n.Close(context.Background())
			if err := n.Connect(context.Background()); !errors.Is(err, mqtt.ErrConnectionLost) {
				t.Errorf("Connect: %v, want ErrConnectionLost", err)
			}
			if s := n.State(); s != Disconnected {
				t.Errorf("state %s, want disconnected", s)
			}
		})
	}
}

// A lost connection while Connect subscribes: before, the Connect went on
// and left the node online on a connection that had ended.
func TestGenerationLostDuringConnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &fake.Transport{}
		n, err := New(tr, testConfig())
		if err != nil {
			t.Fatal(err)
		}
		defer n.Close(context.Background())

		g := tr.HoldSubscribe("spBv1.0/testGroup/DCMD/testNode/+")
		defer g.Open() // a failed test leaves no call held
		connected := async(func() error { return n.Connect(context.Background()) })
		synctest.Wait()
		tr.Lose(1)
		g.Open()
		if err := <-connected; !errors.Is(err, mqtt.ErrConnectionLost) {
			t.Errorf("Connect: %v, want ErrConnectionLost", err)
		}
		if s := n.State(); s != Disconnected {
			t.Errorf("state %s, want disconnected", s)
		}
	})
}

// The offline STATE of the primary host starts a walk; Disconnect while the
// walk publishes its NDEATH ends the walk, and a Connect after it waits for
// that NDEATH and stays up: the walk does not connect.
func TestGenerationDisconnectDuringWalk(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &fake.Transport{}
		connects := make(chan error, 8)
		n := genNode(t, tr, func(c *Config) {
			c.BrokerURL = ""
			c.ServerURLs = []string{"tcp://a:1883", "tcp://b:1883"}
			c.PrimaryHostID = "host"
			c.Metrics = connectMetrics(connects)
		})
		defer n.Close(context.Background())
		ctx := context.Background()

		g := tr.HoldPublish(fake.Topic("/NDEATH/"))
		defer g.Open() // a failed test leaves no call held
		tr.Deliver(1, stateTopic, hostState(false, 2))
		synctest.Wait()
		if s := n.State(); s != Disconnected {
			t.Fatalf("state %s while the walk's NDEATH is held", s)
		}
		if err := n.Disconnect(ctx); err != nil {
			t.Fatal(err)
		}
		connected := async(func() error { return n.Connect(ctx) })
		synctest.Wait()
		pending(t, "Connect", connected)

		g.Open()
		if err := <-connected; err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if n.ownWork() != 0 {
			t.Error("the walk still runs")
		}
		select {
		case err := <-connects:
			t.Errorf("the walk connected (%v) after Disconnect", err)
		default:
		}
		if c := tr.Conns(); c != 2 {
			t.Errorf("%d connections, want 2", c)
		}
		if url := tr.Opts(2).BrokerURL; url != "tcp://a:1883" {
			t.Errorf("connection 2 to %s, want the same server", url)
		}
		tr.Deliver(2, stateTopic, hostState(true, 3))
		if err := n.PublishBirth(ctx, nil); err != nil {
			t.Fatal(err)
		}
		checkSecondUp(t, tr, n)
	})
}

// The walk after an offline STATE: the next server's connection waits for
// the NDEATH of the one the node leaves, and is not ended by it.
func TestGenerationWalk(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &fake.Transport{}
		connects := make(chan error, 8)
		n := genNode(t, tr, func(c *Config) {
			c.BrokerURL = ""
			c.ServerURLs = []string{"tcp://a:1883", "tcp://b:1883"}
			c.PrimaryHostID = "host"
			c.Metrics = connectMetrics(connects)
		})
		defer n.Close(context.Background())

		tr.Deliver(1, stateTopic, hostState(false, 2))
		synctest.Wait()
		if err := <-connects; err != nil {
			t.Fatal(err)
		}
		if p := tr.Published(fake.On(1, "/NDEATH/")); len(p) != 1 {
			t.Errorf("%d NDEATHs on connection 1, want 1", len(p))
		}
		if url := tr.Opts(2).BrokerURL; url != "tcp://b:1883" {
			t.Errorf("walked to %s", url)
		}
		tr.Deliver(2, stateTopic, hostState(true, 3))
		if err := n.PublishBirth(context.Background(), nil); err != nil {
			t.Fatal(err)
		}
		checkSecondUp(t, tr, n)
	})
}

// WaitDisconnected waits while the node is connected and while it retires
// a connection, and returns once it is done or Closed.
func TestWaitDisconnected(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &fake.Transport{}
		n, err := New(tr, testConfig())
		if err != nil {
			t.Fatal(err)
		}
		if err := n.WaitDisconnected(context.Background()); err != nil {
			t.Errorf("WaitDisconnected before Connect: %v", err)
		}
		if err := n.Connect(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := n.PublishBirth(context.Background(), nil); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := n.WaitDisconnected(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("WaitDisconnected while online: %v", err)
		}

		g := tr.HoldPublish(fake.Topic("/NDEATH/"))
		defer g.Open() // a failed test leaves no call held
		closed := async(func() error { return n.Close(context.Background()) })
		synctest.Wait()
		waited := async(func() error { return n.WaitDisconnected(context.Background()) })
		synctest.Wait()
		pending(t, "WaitDisconnected", waited)
		g.Open()
		if err := <-waited; err != nil {
			t.Fatal(err)
		}
		if len(tr.Published(fake.On(1, "/NDEATH/"))) != 1 || tr.Disconnects() != 1 {
			t.Error("WaitDisconnected returned before the NDEATH and the Disconnect")
		}
		if err := <-closed; err != nil {
			t.Fatal(err)
		}
		if err := n.WaitDisconnected(context.Background()); err != nil {
			t.Errorf("WaitDisconnected after Close: %v", err)
		}
	})
}

// Close while the transport's Connect is under way, which then fails: the
// Connect returns ErrClosed.
func TestGenerationCloseWhileConnectFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &fake.Transport{}
		n, err := New(tr, testConfig())
		if err != nil {
			t.Fatal(err)
		}
		g := tr.HoldConnect()
		defer g.Open()
		ctx, cancel := context.WithCancel(context.Background())
		connected := async(func() error { return n.Connect(ctx) })
		synctest.Wait()
		if err := n.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
		cancel() // the transport's Connect fails
		if err := <-connected; !errors.Is(err, ErrClosed) {
			t.Errorf("Connect: %v, want ErrClosed", err)
		}
		if s := n.State(); s != Closed {
			t.Errorf("state %s, want closed", s)
		}
	})
}
