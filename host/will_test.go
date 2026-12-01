// SPDX-License-Identifier: MIT

package host

import (
	"context"
	"slices"
	"testing"

	"github.com/otfabric/go-sparkplugb/internal/fake"
	"github.com/otfabric/go-sparkplugb/payload"
	"github.com/otfabric/go-sparkplugb/topic"
)

// Sparkplug B 3.0 requires the reason code "Disconnect with Will Message"
// of an edge node only (6.4.25); a host application or an application may
// send a DISCONNECT (5.14) and its will is not asked for: on a transport
// that can ask (mqtt.WillDisconnecter), Disconnect, a Connect that fails
// after the transport connected, and Close still send reason code 0x00.
func TestWillNotRequested(t *testing.T) {
	tr := &fake.Transport{}
	a := genRuntime(t, tr, nil)
	ctx := context.Background()
	if err := a.Disconnect(ctx); err != nil {
		t.Fatal(err)
	}
	tr.AfterSubscribe = func(string) { tr.Lose(tr.Conn()) }
	if err := a.Connect(ctx); err == nil {
		t.Fatal("Connect succeeded on a lost connection")
	}
	tr.AfterSubscribe = nil
	if err := a.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if got, want := tr.Reasons(), []byte{fake.ReasonNormal, fake.ReasonNormal, fake.ReasonNormal}; !slices.Equal(got, want) {
		t.Errorf("DISCONNECT reason codes %#v, want %#v", got, want)
	}
}

// An edge node that disconnects with reason code 0x04 publishes its NDEATH,
// and the broker then publishes its will, the same NDEATH: the edge node
// died once. A second NDEATH of the session is not reported again; the next
// session's NBIRTH and NDEATH are.
func TestWillNDEATHAfterNDEATH(t *testing.T) {
	tr := &fake.Transport{}
	deaths := 0
	a := genRuntime(t, tr, func(c *Config) { c.OnNodeDeath = func(string, string) { deaths++ } })
	defer a.Close(context.Background())
	birth := func(bd uint64) {
		tr.Deliver(1, nodeMsgTopic(topic.NBIRTH, "n1", ""), sessMsg(0, 100+bd, payload.BdSeqMetric(bd), sessInt(t, "x", 1)))
	}
	ndeath := func(bd uint64) { tr.Deliver(1, nodeMsgTopic(topic.NDEATH, "n1", ""), sessDeath(bd)) }

	birth(3)
	ndeath(3)
	ndeath(3) // the will
	if deaths != 1 {
		t.Fatalf("%d deaths reported, want 1", deaths)
	}
	if ns := a.GetNode("g1", "n1"); ns == nil || ns.Online {
		t.Fatalf("node %+v, want offline", ns)
	}
	birth(4)
	ndeath(4)
	if deaths != 2 {
		t.Errorf("%d deaths reported, want 2", deaths)
	}
}
