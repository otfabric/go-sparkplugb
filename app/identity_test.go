// SPDX-License-Identifier: MIT

package app

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/internal/fake"
	"github.com/otfabric/go-sparkplugb/mqtt"
	"github.com/otfabric/go-sparkplugb/payload"
	"github.com/otfabric/go-sparkplugb/topic"
)

var operator = sparkplugb.PublisherIdentity{
	Result:   sparkplugb.IdentityResolved,
	Identity: sparkplugb.Identity{Name: "node-1", Trust: sparkplugb.TrustBrokerAttested},
	Source:   sparkplugb.SourceUserProperty,
}

// identityRig is a runtime on a fake transport that records, in order, each
// resolution of a publisher and each decision, and the events it reports.
type identityRig struct {
	tr     *fake.Transport
	a      *Application
	mu     sync.Mutex
	steps  []string
	seen   []sparkplugb.PublisherIdentity
	events []sparkplugb.NodeEvent
}

func (r *identityRig) add(step string) {
	r.mu.Lock()
	r.steps = append(r.steps, step)
	r.mu.Unlock()
}

func (r *identityRig) snapshot() ([]string, []sparkplugb.PublisherIdentity, []sparkplugb.NodeEvent) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.steps), slices.Clone(r.seen), slices.Clone(r.events)
}

// newIdentityRig connects a runtime whose AuthorizeNode records the
// publisher it is told and returns what decide returns. resolve, if not
// nil, is the fake transport's resolver.
func newIdentityRig(t *testing.T, transport func(*fake.Transport) mqtt.Transport, resolve func() sparkplugb.PublisherIdentity, decide func(sparkplugb.NodeRequest) error) *identityRig {
	t.Helper()
	r := &identityRig{tr: &fake.Transport{}}
	if resolve != nil {
		r.tr.Resolve = func(string) sparkplugb.PublisherIdentity {
			r.add("resolve")
			return resolve()
		}
	}
	cfg := testConfig()
	cfg.Logger = sparkplugb.NopLogger()
	cfg.AuthorizeNode = func(_ context.Context, req sparkplugb.NodeRequest) error {
		r.mu.Lock()
		r.steps = append(r.steps, "authorize "+req.Type.String())
		r.seen = append(r.seen, req.Publisher)
		r.mu.Unlock()
		return decide(req)
	}
	cfg.OnNodeEvent = func(e sparkplugb.NodeEvent) {
		r.mu.Lock()
		r.events = append(r.events, e)
		r.mu.Unlock()
	}
	var tr mqtt.Transport = r.tr
	if transport != nil {
		tr = transport(r.tr)
	}
	a, err := New(tr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close(context.Background()) })
	r.a = a
	return r
}

func (r *identityRig) birth(t *testing.T) bool {
	return r.tr.Deliver(1, nodeMsgTopic(topic.NBIRTH, "n1", ""), sessMsg(0, 100, payload.BdSeqMetric(3), sessInt(t, "x", 1)))
}

// The publisher is resolved after the payload decoded and before the
// decision, which sees it next to the claimed IDs; the event of the
// decision carries it, and the messages of the admitted session are not
// resolved.
func TestNodePublisherResolved(t *testing.T) {
	r := newIdentityRig(t, nil, func() sparkplugb.PublisherIdentity { return operator }, func(req sparkplugb.NodeRequest) error {
		return req.Publisher.Require(sparkplugb.TrustBrokerAttested)
	})
	r.birth(t)
	r.tr.Deliver(1, nodeMsgTopic(topic.NDATA, "n1", ""), sessMsg(1, 101, sessInt(t, "x", 2)))

	steps, seen, events := r.snapshot()
	if want := []string{"resolve", "authorize NBIRTH"}; !slices.Equal(steps, want) {
		t.Errorf("steps %v, want %v", steps, want)
	}
	if len(seen) != 1 || seen[0] != operator {
		t.Errorf("NodeRequest.Publisher %+v, want %+v", seen, operator)
	}
	if len(events) != 1 || events[0].Kind != sparkplugb.EventNodeAllowed || events[0].Publisher != operator {
		t.Fatalf("events %+v, want one allowed with the publisher", events)
	}
}

// A policy that requires a trust level refuses an unresolved publisher and a
// failed resolution; the event of the refusal carries the identity.
func TestNodePublisherRequireRefuses(t *testing.T) {
	failed := sparkplugb.PublisherIdentity{Result: sparkplugb.IdentityFailed, Err: errors.New("unknown")}
	for name, resolve := range map[string]func() sparkplugb.PublisherIdentity{
		"unresolved": nil,
		"failed":     func() sparkplugb.PublisherIdentity { return failed },
	} {
		t.Run(name, func(t *testing.T) {
			r := newIdentityRig(t, nil, resolve, func(req sparkplugb.NodeRequest) error {
				return req.Publisher.Require(sparkplugb.TrustBrokerAttested, sparkplugb.TrustVerified)
			})
			r.birth(t)
			_, _, events := r.snapshot()
			want := sparkplugb.PublisherIdentity{}
			if resolve != nil {
				want = failed
			}
			if len(events) != 1 || events[0].Kind != sparkplugb.EventNodeRefused ||
				!errors.Is(events[0].Err, sparkplugb.ErrIdentityRequired) || events[0].Publisher != want {
				t.Fatalf("events %+v, want one refused for the identity", events)
			}
		})
	}
}

// A message whose payload does not decode is not resolved: resolution comes
// after validation.
func TestNodePublisherMalformed(t *testing.T) {
	r := newIdentityRig(t, nil, func() sparkplugb.PublisherIdentity { return operator }, func(sparkplugb.NodeRequest) error { return nil })
	r.tr.Deliver(1, nodeMsgTopic(topic.NBIRTH, "n1", ""), []byte{0xff, 0xff})
	steps, _, events := r.snapshot()
	if len(steps) != 0 {
		t.Errorf("steps %v, want none", steps)
	}
	for _, e := range events {
		if e.Publisher != (sparkplugb.PublisherIdentity{}) {
			t.Errorf("event %s with publisher %+v, want unresolved", e.Kind, e.Publisher)
		}
	}
}

type plainTransport struct{ mqtt.Transport }

// Over a transport without the capability, the runtime subscribes with
// Subscribe and every publisher is unresolved.
func TestNodePublisherPlainTransport(t *testing.T) {
	r := newIdentityRig(t, func(tr *fake.Transport) mqtt.Transport { return plainTransport{tr} },
		func() sparkplugb.PublisherIdentity { return operator },
		func(sparkplugb.NodeRequest) error { return nil })
	r.birth(t)
	r.a.settle() // the transport has no settle hook of its own
	steps, seen, _ := r.snapshot()
	if want := []string{"authorize NBIRTH"}; !slices.Equal(steps, want) {
		t.Errorf("steps %v, want %v", steps, want)
	}
	if len(seen) != 1 || seen[0] != (sparkplugb.PublisherIdentity{}) {
		t.Errorf("NodeRequest.Publisher %+v, want unresolved", seen)
	}
}

// A resolver that panics gives a failed identity; one that calls
// runtime.Goexit fails the decision, named after the resolver. It runs in
// the decision, on a goroutine of its own: the connection goes on (since
// v0.13.0; before, it ran on the transport's goroutine and ended it).
func TestNodePublisherResolverFails(t *testing.T) {
	t.Run("panic", func(t *testing.T) {
		r := newIdentityRig(t, nil, func() sparkplugb.PublisherIdentity { panic("resolver") }, func(sparkplugb.NodeRequest) error { return nil })
		r.birth(t)
		_, seen, _ := r.snapshot()
		if len(seen) != 1 || seen[0].Result != sparkplugb.IdentityFailed || seen[0].Err == nil {
			t.Fatalf("NodeRequest.Publisher %+v, want failed", seen)
		}
	})
	t.Run("Goexit", func(t *testing.T) {
		r := newIdentityRig(t, nil, func() sparkplugb.PublisherIdentity { runtime.Goexit(); return operator }, func(sparkplugb.NodeRequest) error {
			t.Error("decision asked after the resolver exited")
			return nil
		})
		done := make(chan struct{})
		go func() {
			defer close(done)
			r.birth(t)
		}()
		<-done
		// The event is delivered once the runtime ended the connection, on
		// the goroutine that ends it.
		var events []sparkplugb.NodeEvent
		for deadline := time.Now().Add(5 * time.Second); len(events) == 0 && time.Now().Before(deadline); time.Sleep(time.Millisecond) {
			_, _, events = r.snapshot()
		}
		if len(events) != 1 || events[0].Kind != sparkplugb.EventNodeDecisionFailed ||
			events[0].Err.Error() != "sparkplugb: mqtt.ResolveFunc: "+sparkplugb.ErrCallbackExited.Error() {
			t.Fatalf("events %+v, want a decision failed by the resolver", events)
		}
	})
}
