// SPDX-License-Identifier: MIT

package edge

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"sync"
	"testing"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/internal/fake"
	"github.com/otfabric/go-sparkplugb/mqtt"
	pb "github.com/otfabric/go-sparkplugb/proto"
)

const genDCMD = "spBv1.0/testGroup/DCMD/testNode/dev1"

var operator = sparkplugb.PublisherIdentity{
	Result:   sparkplugb.IdentityResolved,
	Identity: sparkplugb.Identity{Name: "operator", Trust: sparkplugb.TrustBrokerAttested},
	Source:   sparkplugb.SourceUserProperty,
}

// steps records what happens to a message, in order.
type steps struct {
	mu  sync.Mutex
	got []string
}

func (s *steps) add(step string) {
	s.mu.Lock()
	s.got = append(s.got, step)
	s.mu.Unlock()
}

func (s *steps) list() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.got)
}

// identityNode returns a node on a fake transport that resolves every
// publisher to id, recording each resolution, the decision and the handler
// in steps, and the reports it gives.
func identityNode(t *testing.T, id sparkplugb.PublisherIdentity, decide CommandAuthorizer) (*fake.Transport, *Node, *steps, func() []CommandReport) {
	t.Helper()
	tr := &fake.Transport{}
	s := &steps{}
	tr.Resolve = func(string) sparkplugb.PublisherIdentity {
		s.add("resolve")
		return id
	}
	var mu sync.Mutex
	var reports []CommandReport
	n := genNode(t, tr, func(c *Config) {
		if decide != nil {
			c.AuthorizeCommand = func(ctx context.Context, cmd Command) error {
				s.add("authorize")
				return decide(ctx, cmd)
			}
		}
		c.OnNodeCmd = func(string, []*pb.Payload_Metric) { s.add("handle") }
		c.OnCommand = func(r CommandReport) {
			mu.Lock()
			reports = append(reports, r)
			mu.Unlock()
		}
	})
	t.Cleanup(func() { _ = n.Close(context.Background()) })
	return tr, n, s, func() []CommandReport {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(reports)
	}
}

// The publisher is resolved after the payload decoded and before the
// decision, which sees it next to the claimed IDs; the report carries it.
func TestCommandPublisherResolved(t *testing.T) {
	var seen Command
	tr, _, s, reports := identityNode(t, operator, func(_ context.Context, cmd Command) error {
		seen = cmd
		return cmd.Publisher.Require(sparkplugb.TrustBrokerAttested)
	})
	tr.Deliver(1, genNCMD, command(t, boolMetric("valve", true)))

	if got, want := s.list(), []string{"resolve", "authorize", "handle"}; !slices.Equal(got, want) {
		t.Errorf("steps %v, want %v", got, want)
	}
	if seen.Publisher != operator {
		t.Errorf("Command.Publisher = %+v, want %+v", seen.Publisher, operator)
	}
	r := reports()
	if len(r) != 1 || r[0].Outcome != CommandHandled || r[0].Publisher != operator {
		t.Fatalf("reports %+v, want one handled with the publisher", r)
	}
}

// Without a decision, the report still carries the resolved publisher.
func TestCommandPublisherWithoutDecision(t *testing.T) {
	tr, _, s, reports := identityNode(t, operator, nil)
	tr.Deliver(1, genDCMD, command(t, boolMetric("valve", true)))
	if got, want := s.list(), []string{"resolve"}; !slices.Equal(got, want) {
		t.Errorf("steps %v, want %v", got, want)
	}
	if r := reports(); len(r) != 1 || r[0].Publisher != operator {
		t.Fatalf("reports %+v, want one with the publisher", r)
	}
}

// A policy that requires a trust level refuses a publisher whose trust is
// another, and one whose resolution failed.
func TestCommandPublisherRequireRefuses(t *testing.T) {
	failed := sparkplugb.PublisherIdentity{Result: sparkplugb.IdentityFailed, Err: errors.New("no such user")}
	claimed := sparkplugb.PublisherIdentity{
		Result:   sparkplugb.IdentityResolved,
		Identity: sparkplugb.Identity{Name: "node", Trust: sparkplugb.TrustClaimed},
		Source:   sparkplugb.SourceTopic,
	}
	for _, id := range []sparkplugb.PublisherIdentity{failed, claimed} {
		t.Run(id.Result.String(), func(t *testing.T) {
			tr, _, s, reports := identityNode(t, id, func(_ context.Context, cmd Command) error {
				return cmd.Publisher.Require(sparkplugb.TrustBrokerAttested)
			})
			tr.Deliver(1, genNCMD, command(t, boolMetric("valve", true)))
			if got, want := s.list(), []string{"resolve", "authorize"}; !slices.Equal(got, want) {
				t.Errorf("steps %v, want %v: the handler ran", got, want)
			}
			r := reports()
			if len(r) != 1 || r[0].Outcome != CommandRefused || !errors.Is(r[0].Err, sparkplugb.ErrIdentityRequired) || r[0].Publisher != id {
				t.Fatalf("reports %+v, want one refused for the identity", r)
			}
		})
	}
}

// A transport that cannot tell leaves the publisher unresolved: a policy
// that requires an identity refuses, and unresolved never passes for
// authenticated.
func TestCommandPublisherUnresolved(t *testing.T) {
	tr := &fake.Transport{} // Resolve unset: a nil ResolveFunc
	var reports []CommandReport
	n := genNode(t, tr, func(c *Config) {
		c.AuthorizeCommand = func(_ context.Context, cmd Command) error {
			return cmd.Publisher.Require(sparkplugb.TrustClaimed, sparkplugb.TrustUnverifiedClaim,
				sparkplugb.TrustBrokerAttested, sparkplugb.TrustVerified)
		}
		c.OnCommand = func(r CommandReport) { reports = append(reports, r) }
	})
	defer n.Close(context.Background())
	tr.Deliver(1, genNCMD, command(t, boolMetric("valve", true)))
	if len(reports) != 1 || reports[0].Outcome != CommandRefused || reports[0].Publisher != (sparkplugb.PublisherIdentity{}) {
		t.Fatalf("reports %+v, want one refused, unresolved", reports)
	}
}

// plainTransport hides the IdentitySubscriber of the transport it wraps:
// an MQTT 3.1.1 transport.
type plainTransport struct{ mqtt.Transport }

// AddSettle forwards to the transport it wraps (settle_test.go).
func (p plainTransport) AddSettle(f func()) {
	if s, ok := p.Transport.(interface{ AddSettle(func()) }); ok {
		s.AddSettle(f)
	}
}

// Over a transport without the capability, the node subscribes with
// Subscribe and every publisher is unresolved.
func TestCommandPublisherPlainTransport(t *testing.T) {
	tr := &fake.Transport{}
	tr.Resolve = func(string) sparkplugb.PublisherIdentity {
		t.Error("resolved through a transport without the capability")
		return operator
	}
	var seen []sparkplugb.PublisherIdentity
	cfg := testConfig()
	cfg.PrimaryHostID = "host"
	cfg.AuthorizeCommand = func(_ context.Context, cmd Command) error {
		seen = append(seen, cmd.Publisher)
		return nil
	}
	cfg.OnHostState = func(r HostStateReport) { seen = append(seen, r.Publisher) }
	n, err := New(plainTransport{tr}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close(context.Background())
	if err := n.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	tr.Deliver(1, stateTopic, hostState(true, 1))
	tr.Deliver(1, genNCMD, command(t, boolMetric("valve", true)))
	if len(seen) != 2 || seen[0] != (sparkplugb.PublisherIdentity{}) || seen[1] != (sparkplugb.PublisherIdentity{}) {
		t.Fatalf("publishers %+v, want two unresolved", seen)
	}
}

// A command that does not validate, or that has no session to act on, is
// not resolved: resolution comes after validation, and only for a command
// the node acts on.
func TestCommandPublisherNotResolved(t *testing.T) {
	tr, n, s, reports := identityNode(t, operator, func(context.Context, Command) error { return nil })
	tr.Deliver(1, genNCMD, []byte{0xff, 0xff})
	if err := n.Disconnect(context.Background()); err != nil {
		t.Fatal(err)
	}
	tr.Deliver(1, genNCMD, command(t, boolMetric("valve", true)))
	if got := s.list(); len(got) != 0 {
		t.Errorf("steps %v, want none", got)
	}
	r := reports()
	if len(r) != 2 || r[0].Outcome != CommandMalformed || r[1].Outcome != CommandIgnored {
		t.Fatalf("reports %+v, want malformed, ignored", r)
	}
	for _, rep := range r {
		if rep.Publisher != (sparkplugb.PublisherIdentity{}) {
			t.Errorf("%s: publisher %+v, want unresolved", rep.Outcome, rep.Publisher)
		}
	}
}

// A resolver that panics gives a failed identity, which a policy that
// requires one refuses; the node goes on.
func TestCommandPublisherResolverPanics(t *testing.T) {
	tr := &fake.Transport{}
	tr.Resolve = func(string) sparkplugb.PublisherIdentity { panic("resolver") }
	var reports []CommandReport
	n := genNode(t, tr, func(c *Config) {
		c.Logger = sparkplugb.NopLogger()
		c.AuthorizeCommand = func(_ context.Context, cmd Command) error {
			return cmd.Publisher.Require(sparkplugb.TrustBrokerAttested)
		}
		c.OnCommand = func(r CommandReport) { reports = append(reports, r) }
	})
	defer n.Close(context.Background())
	tr.Deliver(1, genNCMD, command(t, boolMetric("valve", true)))
	if len(reports) != 1 || reports[0].Outcome != CommandRefused || reports[0].Publisher.Result != sparkplugb.IdentityFailed {
		t.Fatalf("reports %+v, want one refused with a failed identity", reports)
	}
	if n.State() != Online {
		t.Errorf("state %s, want online", n.State())
	}
}

// A resolver that calls runtime.Goexit fails the decision, named after the
// resolver, and ends the connection, as a decision that exits does.
func TestCommandPublisherResolverExits(t *testing.T) {
	tr := &fake.Transport{}
	tr.Resolve = func(string) sparkplugb.PublisherIdentity { runtime.Goexit(); return operator }
	reports := make(chan CommandReport, 1)
	n := genNode(t, tr, func(c *Config) {
		c.Logger = sparkplugb.NopLogger()
		c.AuthorizeCommand = func(context.Context, Command) error {
			t.Error("decision asked after the resolver exited")
			return nil
		}
		c.OnCommand = func(r CommandReport) { reports <- r }
	})
	defer n.Close(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		tr.Deliver(1, genNCMD, command(t, boolMetric("valve", true)))
	}()
	<-done
	r := <-reports
	if r.Outcome != CommandDecisionFailed || !errors.Is(r.Err, sparkplugb.ErrCallbackExited) || r.Err.Error() != "sparkplugb: mqtt.ResolveFunc: "+sparkplugb.ErrCallbackExited.Error() {
		t.Fatalf("report %+v, want a decision failed by the resolver", r)
	}
	ctx := context.Background()
	if err := n.WaitDisconnected(ctx); err != nil {
		t.Fatal(err)
	}
}

// The STATE of the primary host carries the resolved publisher once its
// payload decoded; a malformed one is not resolved.
func TestHostStatePublisher(t *testing.T) {
	tr := &fake.Transport{}
	s := &steps{}
	tr.Resolve = func(string) sparkplugb.PublisherIdentity {
		s.add("resolve")
		return operator
	}
	var reports []HostStateReport
	n := genNode(t, tr, func(c *Config) {
		c.PrimaryHostID = "host"
		c.OnHostState = func(r HostStateReport) { reports = append(reports, r) }
	})
	defer n.Close(context.Background())
	tr.Deliver(1, stateTopic, []byte("{"))
	if len(reports) != 2 || reports[0].Outcome != HostOnline || reports[0].Publisher != operator ||
		reports[1].Outcome != HostStateMalformed || reports[1].Publisher != (sparkplugb.PublisherIdentity{}) {
		t.Fatalf("reports %+v, want online with the publisher, then malformed unresolved", reports)
	}
	if got := s.list(); len(got) != 1 {
		t.Errorf("steps %v, want one resolution", got)
	}
}
