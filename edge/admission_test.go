// SPDX-License-Identifier: MIT

package edge

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/internal/fake"
	"github.com/otfabric/go-sparkplugb/payload"
	pb "github.com/otfabric/go-sparkplugb/proto"
)

// laneRig is a node on the fake transport, whose deliveries return once the
// handler returned (the transport's goroutine), with the reports of its
// commands and host STATEs.
type laneRig struct {
	n  *Node
	tr *fake.Transport

	mu      sync.Mutex
	reports []CommandReport
	states  []HostStateReport
}

func newLaneRig(t *testing.T, edit func(*Config)) *laneRig {
	t.Helper()
	r := &laneRig{tr: &fake.Transport{NoSettle: true}}
	cfg := testConfig()
	cfg.Logger = sparkplugb.NopLogger()
	cfg.OnCommand = func(rep CommandReport) { r.mu.Lock(); r.reports = append(r.reports, rep); r.mu.Unlock() }
	cfg.OnHostState = func(rep HostStateReport) { r.mu.Lock(); r.states = append(r.states, rep); r.mu.Unlock() }
	edit(&cfg)
	n, err := New(r.tr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	r.n = n
	if err := n.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	if cfg.PrimaryHostID == "" {
		if err := n.PublishBirth(context.Background(), nil); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { _ = n.Close(context.Background()) })
	return r
}

// deliver delivers a message on the current connection and returns how
// long the transport's goroutine was held.
func (r *laneRig) deliver(topic string, data []byte) time.Duration {
	start := time.Now()
	r.tr.Deliver(r.tr.Conn(), topic, data)
	return time.Since(start)
}

func (r *laneRig) snapshot() ([]CommandReport, []HostStateReport) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]CommandReport(nil), r.reports...), append([]HostStateReport(nil), r.states...)
}

// TestCommandDecisionOffTheTransport (C1, C3): while AuthorizeCommand is
// slow (within DecisionTimeout), the transport's goroutine is not held: it
// hands the commands over and goes on; they are decided in order, and their
// rebirth is started, once the decision returns. Before v0.13.0 the
// transport's goroutine waited for every decision.
func TestCommandDecisionOffTheTransport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var asked []uint64
		r := newLaneRig(t, func(c *Config) {
			c.DecisionTimeout = 10 * time.Second
			c.AuthorizeCommand = func(_ context.Context, cmd Command) error {
				asked = append(asked, cmd.ID)
				if cmd.ID == 1 {
					<-release
				}
				return nil
			}
		})
		births := len(r.tr.Published(fake.On(1, "/NBIRTH/")))
		for i := range 3 {
			if d := r.deliver(genNCMD, command(t, boolMetric("Node Control/Rebirth", true))); d != 0 {
				t.Errorf("command %d: the transport's goroutine was held %v", i+1, d)
			}
		}
		synctest.Wait()
		if reports, _ := r.snapshot(); len(reports) != 0 || len(asked) != 1 {
			t.Fatalf("reports %+v, %d decisions asked while the first decides", reports, len(asked))
		}
		close(release)
		synctest.Wait()
		reports, _ := r.snapshot()
		if len(reports) != 3 || len(asked) != 3 || asked[0] != 1 || asked[1] != 2 || asked[2] != 3 {
			t.Fatalf("reports %+v, decisions %v: want three, in order", reports, asked)
		}
		for i, rep := range reports {
			if rep.ID != uint64(i+1) || !rep.RebirthStarted {
				t.Errorf("report %+v, want command %d with its rebirth", rep, i+1)
			}
		}
		time.Sleep(time.Millisecond) // a rebirth stamps its NBIRTH after the last message
		synctest.Wait()
		if len(r.tr.Published(fake.On(1, "/NBIRTH/"))) == births {
			t.Error("no rebirth once the decision returned")
		}
	})
}

// TestCommandResolverWithinTheDecision: the publisher's resolver runs within
// the decision: one that blocks past the DecisionTimeout holds no goroutine
// of the transport, and refuses the command (CommandDecisionEnded) without
// asking AuthorizeCommand. Before v0.13.0 the transport's goroutine ran the
// resolver, without a deadline.
func TestCommandResolverWithinTheDecision(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		defer close(release)
		r := newLaneRig(t, func(c *Config) {
			c.AuthorizeCommand = func(context.Context, Command) error {
				t.Error("AuthorizeCommand asked once the resolver took the decision's time")
				return nil
			}
		})
		r.tr.Resolve = func(string) sparkplugb.PublisherIdentity { <-release; return sparkplugb.PublisherIdentity{} }
		if d := r.deliver(genNCMD, command(t, boolMetric("valve", true))); d != 0 {
			t.Errorf("the transport's goroutine was held %v by the resolver", d)
		}
		time.Sleep(sparkplugb.DefaultDecisionTimeout)
		synctest.Wait()
		reports, _ := r.snapshot()
		if len(reports) != 1 || reports[0].Outcome != CommandDecisionEnded || !errors.Is(reports[0].Err, sparkplugb.ErrDecisionEnded) {
			t.Fatalf("reports %+v, want the decision ended", reports)
		}
		if s := r.n.DeliveryStats(); s.DecisionsAbandoned != 1 || s.DecisionsRunning != 1 {
			t.Errorf("stats %+v, want the resolver abandoned and running", s)
		}
	})
}

// TestCommandLaneBound (C2): the commands that wait for a decision are
// bounded: beyond sparkplugb.MaxQueuedForDecision, a command is refused
// unasked (sparkplugb.ErrDecisionBusy) and counted.
func TestCommandLaneBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		r := newLaneRig(t, func(c *Config) {
			c.DecisionTimeout = sparkplugb.MaxDecisionTimeout
			c.AuthorizeCommand = func(_ context.Context, cmd Command) error {
				if cmd.ID == 1 {
					<-release
				}
				return nil
			}
		})
		r.deliver(genNCMD, command(t, boolMetric("valve", true)))
		synctest.Wait() // the first is being decided: the lane is empty
		for range sparkplugb.MaxQueuedForDecision + 2 {
			r.deliver(genNCMD, command(t, boolMetric("valve", true)))
		}
		synctest.Wait()
		reports, _ := r.snapshot()
		if len(reports) != 2 {
			t.Fatalf("%d reports while the first decides, want the two refused", len(reports))
		}
		for _, rep := range reports {
			if rep.Outcome != CommandDecisionFailed || !errors.Is(rep.Err, sparkplugb.ErrDecisionBusy) {
				t.Errorf("report %+v, want refused busy", rep)
			}
		}
		if s := r.n.DeliveryStats(); s.DecisionsNotAsked != 2 {
			t.Errorf("DecisionsNotAsked %d, want 2", s.DecisionsNotAsked)
		}
		close(release)
		synctest.Wait()
		if reports, _ := r.snapshot(); len(reports) != 3+sparkplugb.MaxQueuedForDecision {
			t.Errorf("%d reports, want every command", len(reports))
		}
	})
}

// TestCommandLaneBytesBound (C2): the commands that wait for a decision are
// bounded by the size of their payloads too.
func TestCommandLaneBytesBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		r := newLaneRig(t, func(c *Config) {
			c.DecisionTimeout = sparkplugb.MaxDecisionTimeout
			c.AuthorizeCommand = func(_ context.Context, cmd Command) error {
				if cmd.ID == 1 {
					<-release
				}
				return nil
			}
		})
		r.deliver(genNCMD, command(t, boolMetric("valve", true)))
		synctest.Wait()
		pad, err := payload.NewMetric("pad", pb.DataType_String, strings.Repeat("x", 1<<20))
		if err != nil {
			t.Fatal(err)
		}
		big := command(t, pad)
		fit := sparkplugb.MaxQueuedForDecisionBytes / len(big)
		for range fit + 1 {
			r.deliver(genNCMD, big)
		}
		synctest.Wait()
		reports, _ := r.snapshot()
		if len(reports) != 1 || !errors.Is(reports[0].Err, sparkplugb.ErrDecisionBusy) {
			t.Fatalf("reports %+v, want the one beyond the bytes refused", reports)
		}
		close(release)
	})
}

// TestHostStateOffTheTransport: the publisher of a STATE is resolved for its
// report on the delivery worker, within the decision's deadline: the
// transport's goroutine acts on the STATE at once. Before v0.13.0 it ran the
// resolver first.
func TestHostStateOffTheTransport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		r := newLaneRig(t, func(c *Config) { c.PrimaryHostID = "host" })
		// The node waits for the primary host's online STATE.
		r.tr.Resolve = func(string) sparkplugb.PublisherIdentity {
			<-release
			return sparkplugb.PublisherIdentity{Result: sparkplugb.IdentityResolved}
		}
		if d := r.deliver(stateTopic, hostState(true, 5)); d != 0 {
			t.Errorf("the transport's goroutine was held %v by the resolver", d)
		}
		if s := r.n.State(); s != Online {
			t.Errorf("state %s, want online at once", s)
		}
		close(release)
		synctest.Wait()
		_, states := r.snapshot()
		if len(states) != 1 || states[0].Outcome != HostOnline || states[0].Publisher.Result != sparkplugb.IdentityResolved {
			t.Errorf("STATE reports %+v, want online with the publisher", states)
		}
	})
}
