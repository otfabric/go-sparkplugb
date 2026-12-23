// SPDX-License-Identifier: MIT

package edge

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/internal/fake"
	pb "github.com/otfabric/go-sparkplugb/proto"
	"github.com/otfabric/go-sparkplugb/topic"
)

// The tests of OBS-R03 (policy 1.11): the security-relevant facts have a
// worker, a queue and a count of losses of their own.

// valve blocks the calls made while it is shut, until it is opened for good.
type valve struct {
	shut atomic.Bool
	open chan struct{}
	once sync.Once
}

func newValve() *valve { return &valve{open: make(chan struct{})} }

func (g *valve) wait() {
	if g.shut.Load() {
		<-g.open
	}
}

func (g *valve) release() { g.once.Do(func() { close(g.open) }) }

// callLogger is a Logger that calls f for each entry.
type callLogger struct{ f func() }

func (l callLogger) Debugf(string, ...any) { l.f() }
func (l callLogger) Infof(string, ...any)  { l.f() }
func (l callLogger) Warnf(string, ...any)  { l.f() }
func (l callLogger) Errorf(string, ...any) { l.f() }

type messageMetrics struct {
	NopMetrics
	f func()
}

func (m messageMetrics) OnMessage(string) { m.f() }

// refuseBad is a CommandAuthorizer that refuses the commands of device bad.
func refuseBad(_ context.Context, c Command) error {
	if c.DeviceID == "bad" {
		return errors.New("refused")
	}
	return nil
}

func outcomes(r *cmdRig, o CommandOutcome) int {
	_, reports, _ := r.snapshot()
	n := 0
	for _, rep := range reports {
		if rep.Outcome == o {
			n++
		}
	}
	return n
}

// Admission: while a consumer of ordinary traffic blocks for good and the
// ordinary queue is full, every report is admitted and delivered, and only
// the ordinary losses are counted. Shutdown: Close delivers the reports all
// the same.
func TestOBSR03_BlockedOrdinaryConsumer(t *testing.T) {
	for name, block := range map[string]func(*Config, *valve){
		"OnNodeCmd": func(c *Config, g *valve) { c.OnNodeCmd = func(string, []*pb.Payload_Metric) { g.wait() } },
		"Metrics":   func(c *Config, g *valve) { c.Metrics = messageMetrics{f: g.wait} },
		"Logger":    func(c *Config, g *valve) { c.Logger = callLogger{g.wait} },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := newValve()
				defer g.release()
				r := newCmdRig(t, refuseBad, func(c *Config) { block(c, g) })
				synctest.Wait()
				r.tr.unsettle()
				g.shut.Store(true)
				const n = 2*sparkplugb.MaxQueuedNotifications + 100
				for range n {
					r.send("", command(t, boolMetric("x", true)))
					r.send("bad", command(t, boolMetric("x", true)))
					synctest.Wait()
				}
				if got := outcomes(r, CommandRefused); got != n {
					t.Errorf("%d refusals reported while %s blocks, want %d", got, name, n)
				}
				s := r.n.DeliveryStats()
				if s.SecurityEventsDropped != 0 {
					t.Errorf("reports counted as dropped: %+v", s)
				}
				if s.NotificationsDropped == 0 && s.LogEntriesDropped == 0 {
					t.Errorf("no ordinary loss counted: %+v", s)
				}
				r.send("", []byte{0xff})
				start := time.Now()
				if err := r.n.Close(context.Background()); err != nil {
					t.Error(err)
				}
				if d := time.Since(start); d > sparkplugb.MaxCloseDrain {
					t.Errorf("Close took %v", d)
				}
				if outcomes(r, CommandMalformed) != 1 {
					t.Error("the last report not delivered by Close")
				}
			})
		})
	}
}

// Saturation: a flood of reports whose consumer blocks for good is bounded,
// starts no goroutine, never holds the transport's goroutine and takes no
// handler's place. A report lost is counted once, as a fact.
func TestOBSR03_ReportFlood(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newValve()
		defer g.release()
		g.shut.Store(true)
		var calls atomic.Int32
		r := newCmdRig(t, nil, func(c *Config) {
			c.OnCommand = func(CommandReport) { g.wait() }
			c.OnNodeCmd = func(string, []*pb.Payload_Metric) { calls.Add(1) }
		})
		r.tr.unsettle()
		r.send("", []byte{0xff})
		synctest.Wait() // OnCommand blocks
		start := time.Now()
		const extra = 500
		for range sparkplugb.MaxQueuedNotifications + extra {
			r.send("", []byte{0xff})
		}
		if d := time.Since(start); d != 0 {
			t.Errorf("the transport's goroutine waited %v", d)
		}
		if s := r.n.DeliveryStats(); s.SecurityEventsDropped != extra || s.NotificationsDropped != 0 {
			t.Errorf("stats %+v, want %d facts and nothing else", s, extra)
		}
		r.send("", command(t, boolMetric("x", true)))
		synctest.Wait()
		if calls.Load() != 1 {
			t.Error("the handler of a valid command not called during the flood")
		}
		if got := r.n.owned.Len(); got > 2 {
			t.Errorf("%d goroutines during the flood, want the two workers", got)
		}
	})
}

// The reports that wait are bounded in bytes too: a publisher chooses the
// device ID of its topic.
func TestOBSR03_ReportBytes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newValve()
		defer g.release()
		g.shut.Store(true)
		r := newCmdRig(t, nil, func(c *Config) { c.OnCommand = func(CommandReport) { g.wait() } })
		r.tr.unsettle()
		r.send("", []byte{0xff})
		synctest.Wait()
		const size = 60 << 10
		device := strings.Repeat("d", size)
		for range 200 {
			r.send(device, []byte{0xff})
		}
		waiting := 200 - r.n.DeliveryStats().SecurityEventsDropped
		if waiting*size > sparkplugb.MaxQueuedFactBytes || waiting < 60 {
			t.Errorf("%d reports of %d bytes wait, bound %d", waiting, size, sparkplugb.MaxQueuedFactBytes)
		}
	})
}

// Shutdown: the commands allowed whose handlers Close drops are counted as
// notifications, and their reports, lost with them, as facts. With a
// consumer of each worker blocked, Close returns within one MaxCloseDrain.
func TestOBSR03_CloseCountsLostReports(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newValve()
		defer g.release()
		g.shut.Store(true)
		r := newCmdRig(t, refuseBad, func(c *Config) {
			c.OnNodeCmd = func(string, []*pb.Payload_Metric) { g.wait() }
			c.OnCommand = func(CommandReport) { g.wait() }
		})
		r.tr.unsettle()
		for range 10 {
			r.send("", command(t, boolMetric("x", true)))
		}
		for range 3 {
			r.send("bad", command(t, boolMetric("x", true)))
		}
		synctest.Wait()
		start := time.Now()
		if err := r.n.Close(context.Background()); err != nil {
			t.Error(err)
		}
		if d := time.Since(start); d != sparkplugb.MaxCloseDrain {
			t.Errorf("Close took %v, want %v", d, sparkplugb.MaxCloseDrain)
		}
		s := r.n.DeliveryStats()
		if s.CallbacksLeftRunning != 2 || s.NotificationsDropped != 9 || s.SecurityEventsDropped != 9+2 {
			t.Errorf("stats %+v; want 2 callbacks left, 9 handlers and 11 reports dropped", s)
		}
	})
}

// Close called by a callback of either worker does not wait for that one,
// and lets the other deliver what it has queued.
func TestOBSR03_CloseFromEitherWorker(t *testing.T) {
	for _, from := range []string{"OnCommand", "OnNodeCmd"} {
		t.Run(from, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var r *cmdRig
				var once sync.Once
				var reports, handled atomic.Int32
				var took time.Duration
				closing := func() {
					once.Do(func() {
						time.Sleep(time.Millisecond) // the messages after it are queued
						start := time.Now()
						_ = r.n.Close(context.Background())
						took = time.Since(start)
					})
				}
				slow := func(n *atomic.Int32) { time.Sleep(50 * time.Millisecond); n.Add(1) }
				r = newCmdRig(t, refuseBad, func(c *Config) {
					c.OnCommand = func(rep CommandReport) {
						if from == "OnCommand" {
							closing()
						} else if rep.Outcome == CommandRefused {
							slow(&reports)
						}
					}
					c.OnNodeCmd = func(string, []*pb.Payload_Metric) {
						if from == "OnNodeCmd" {
							closing()
						} else {
							slow(&handled)
						}
					}
				})
				r.tr.unsettle()
				for range 3 {
					r.send("bad", command(t, boolMetric("x", true)))
					r.send("", command(t, boolMetric("x", true)))
				}
				time.Sleep(time.Minute)
				synctest.Wait()
				if took >= sparkplugb.MaxCloseDrain {
					t.Errorf("Close took %v", took)
				}
				if from == "OnCommand" && handled.Load() != 3 {
					t.Errorf("%d handlers called, want 3", handled.Load())
				}
				if from == "OnNodeCmd" && reports.Load() != 3 {
					t.Errorf("%d refusals reported, want 3", reports.Load())
				}
			})
		})
	}
}

// The reports of the primary host's STATE and the connects of a walk do not
// wait for a blocked OnState, and the transitions that wait for it are
// bounded, the oldest dropped and counted: the newest state is always
// delivered.
func TestTransitionsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newValve()
		defer g.release()
		var last, states, connects atomic.Int32
		tr := &fake.Transport{NoSettle: true}
		cfg := testConfig()
		cfg.BrokerURL, cfg.ServerURLs = "", []string{"tcp://a:1883"}
		cfg.PrimaryHostID = "h"
		cfg.OnState = func(_, s State) { g.wait(); last.Store(int32(s)) }
		cfg.OnHostState = func(HostStateReport) { states.Add(1) }
		cfg.Metrics = connectCounter{n: &connects}
		n, err := New(tr, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = n.Close(context.Background()) })
		if err := n.Connect(context.Background()); err != nil {
			t.Fatal(err)
		}
		state := topic.ForState("h")
		tr.Deliver(tr.Conn(), state, hostState(true, 1))
		synctest.Wait()
		g.shut.Store(true)
		const cycles = 500 // of five transitions each
		for i := range cycles {
			tr.Deliver(tr.Conn(), state, hostState(false, int64(2*i+2)))
			time.Sleep(time.Minute) // the walk
			tr.Deliver(tr.Conn(), state, hostState(true, int64(2*i+3)))
			synctest.Wait()
		}
		if n.State() != Online {
			t.Fatalf("state %s", n.State())
		}
		want := uint64(5*cycles - 1 - sparkplugb.MaxQueuedTransitions) // one is in OnState
		if got := n.DeliveryStats().StateTransitionsDropped; got != want {
			t.Errorf("StateTransitionsDropped %d, want %d", got, want)
		}
		if states.Load() != 1+2*cycles || connects.Load() != cycles {
			t.Errorf("%d STATE reports, %d walk connects; want %d, %d", states.Load(), connects.Load(), 1+2*cycles, cycles)
		}
		g.release()
		synctest.Wait()
		if State(last.Load()) != Online {
			t.Errorf("last state delivered %s, want %s", State(last.Load()), Online)
		}
	})
}

type connectCounter struct {
	NopMetrics
	n *atomic.Int32
}

func (c connectCounter) OnConnect(string, time.Duration, error) { c.n.Add(1) }

// A report whose publisher is resolved when it is delivered keeps the
// message until then, with a transport whose resolver reads it: the payload
// counts in the bounds, and what does not fit is counted.
func TestOBSR03_ResolverBytes(t *testing.T) {
	const size = 100 << 10
	resolved := func() sparkplugb.PublisherIdentity {
		return sparkplugb.PublisherIdentity{Result: sparkplugb.IdentityResolved}
	}
	nodeCommand := topic.Topic{GroupID: "testGroup", Type: topic.NCMD, EdgeNodeID: "testNode"}
	pad := func(b []byte) []byte { return append(b, bytes.Repeat([]byte(" "), size)...) }
	t.Run("OnHostState", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			g := newValve()
			defer g.release()
			r := newCmdRig(t, nil, func(c *Config) {
				c.OnHostState = func(HostStateReport) { g.wait() }
			})
			r.tr.unsettle()
			g.shut.Store(true)
			before := r.n.DeliveryStats().SecurityEventsDropped
			for range 200 {
				r.n.handleState(1, pad([]byte(`{"online":true,"timestamp":1}`)), resolved)
			}
			synctest.Wait()
			checkHeld(t, 199-(r.n.DeliveryStats().SecurityEventsDropped-before), size, sparkplugb.MaxQueuedFactBytes)
		})
	})
	t.Run("OnCommand", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			g := newValve()
			defer g.release()
			r := newCmdRig(t, nil, func(c *Config) {
				c.OnNodeCmd = nil
				c.OnCommand = func(CommandReport) { g.wait() }
			})
			r.tr.unsettle()
			g.shut.Store(true)
			cmd := command(t, stringMetric("x", strings.Repeat("v", size)))
			for range 200 {
				r.n.handleCommand(1, nodeCommand, cmd, resolved)
			}
			synctest.Wait()
			checkHeld(t, 199-r.n.DeliveryStats().SecurityEventsDropped, size, sparkplugb.MaxQueuedFactBytes)
		})
	})
	t.Run("handler", func(t *testing.T) { // the decoded metrics and the message
		synctest.Test(t, func(t *testing.T) {
			g := newValve()
			defer g.release()
			r := newCmdRig(t, nil, func(c *Config) {
				c.OnNodeCmd = func(string, []*pb.Payload_Metric) { g.wait() }
				c.OnCommand = func(CommandReport) {}
			})
			r.tr.unsettle()
			g.shut.Store(true)
			cmd := command(t, stringMetric("x", strings.Repeat("v", size)))
			for range 200 {
				r.n.handleCommand(1, nodeCommand, cmd, resolved)
			}
			synctest.Wait()
			checkHeld(t, 199-r.n.DeliveryStats().NotificationsDropped, 2*size, sparkplugb.MaxQueuedNotificationBytes)
		})
	})
}

// stringMetric returns a String metric.
func stringMetric(name, v string) *pb.Payload_Metric {
	return &pb.Payload_Metric{
		Name: proto.String(name), Datatype: proto.Uint32(uint32(pb.DataType_String)),
		Value: &pb.Payload_Metric_StringValue{StringValue: v},
	}
}

// checkHeld checks that the waiting notifications, of size bytes each, fill
// the bound and do not pass it.
func checkHeld(t *testing.T, waiting uint64, size, bound int) {
	t.Helper()
	if n := int(waiting); n*size > bound || n < bound/size-2 {
		t.Errorf("%d wait that hold %d bytes each, bound %d", n, size, bound)
	}
}
