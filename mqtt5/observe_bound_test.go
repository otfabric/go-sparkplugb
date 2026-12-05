// SPDX-License-Identifier: MIT

package mqtt5

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/edge"
)

// gate is an OnMessage that blocks on the messages whose topic it holds
// until released, and counts the calls inside it.
type gate struct {
	inside  atomic.Int32
	release chan struct{}
	once    sync.Once
	obs     observed
}

func newGate() *gate { return &gate{release: make(chan struct{})} }

func (g *gate) open() { g.once.Do(func() { close(g.release) }) }

func (g *gate) block(m Message) {
	g.inside.Add(1)
	defer g.inside.Add(-1)
	<-g.release
	g.obs.add(m)
}

// waitBounded waits until MaxAbandonedObservations calls are in g, and
// counted as running.
func waitBounded(t *testing.T, g *gate, tr *Transport) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		st, n := tr.Stats(), int(g.inside.Load())
		if n == MaxAbandonedObservations && st.ObservationsRunning == n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d calls in OnMessage, Stats %+v: want %d (MaxAbandonedObservations), counted as running", n, st, MaxAbandonedObservations)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// The calls of OnMessage that do not return stay bounded across the
// connections of a transport, and are counted: each connection that ends
// leaves at most its call in progress, which the next messages do not
// wait for beyond ObservationTimeout, and once MaxAbandonedObservations of
// them run, the messages are dropped and counted. The messages that waited
// behind a call are dropped when their connection ends.
func TestObservationsBoundedAcrossConnections(t *testing.T) {
	const conns, perConn = 3 * MaxAbandonedObservations, 4
	b := startFakeBroker(t)
	g := newGate()
	defer g.open()
	tr := &Transport{OnMessage: g.block, ObservationTimeout: 20 * time.Millisecond}
	for i := range conns {
		connect(t, tr, opts(b, "sub", nil))
		c := b.waitClient(t)
		var got received
		subscribe(t, tr, "t/#", got.handler)
		before := tr.Stats().ObservationsDropped
		for j := range perConn {
			b.inject(fmt.Sprintf("t/%d/%d", i, j), make([]byte, 1<<10))
		}
		waitUntil(t, "the messages at the handler", func() bool { return got.count() == perConn })
		waitUntil(t, "a call entered, or the messages dropped", func() bool {
			return int(g.inside.Load()) == min(i+1, MaxAbandonedObservations) && tr.Stats().ObservationsDropped > before ||
				int(g.inside.Load()) == i+1
		})
		c.kick(0x8E)
		waitUntil(t, "the end of the connection", func() bool { _, cl := tr.current(); return cl == nil })
		waitUntil(t, "the messages of the connection dropped", func() bool { return tr.observing() == 0 })
	}
	waitBounded(t, g, tr)
	st := tr.Stats()
	if st.ObservationsAbandoned != MaxAbandonedObservations {
		t.Errorf("Stats %+v: want %d abandoned", st, MaxAbandonedObservations)
	}
	if want := uint64(conns*perConn - MaxAbandonedObservations); st.ObservationsDropped != want {
		t.Errorf("dropped %d, want %d", st.ObservationsDropped, want)
	}

	// Once they return, the gauge is back to zero, the total stays, and
	// the next messages are observed.
	g.open()
	waitUntil(t, "the calls returned", func() bool { return tr.Stats().ObservationsRunning == 0 })
	connect(t, tr, opts(b, "sub", nil))
	var got received
	subscribe(t, tr, "t/#", got.handler)
	b.inject("t/after", nil)
	if msgs := g.obs.wait(t, MaxAbandonedObservations+1); msgs[len(msgs)-1].Topic != "t/after" {
		t.Errorf("last observed %q, want t/after", msgs[len(msgs)-1].Topic)
	}
	if st := tr.Stats(); st.ObservationsAbandoned != MaxAbandonedObservations {
		t.Errorf("abandoned %d, want %d", st.ObservationsAbandoned, MaxAbandonedObservations)
	}
}

// The messages that wait for OnMessage behind a call in progress are
// dropped, and counted, when their connection ends, not when the call
// returns.
func TestObservationsDroppedWhenTheConnectionEnds(t *testing.T) {
	b := startFakeBroker(t)
	g := newGate()
	defer g.open()
	tr := &Transport{OnMessage: g.block, ObservationTimeout: MaxObservationTimeout}
	connect(t, tr, opts(b, "sub", nil))
	var got received
	subscribe(t, tr, "t/+", got.handler)
	const n = 5
	for range n {
		b.inject("t/x", make([]byte, 1<<10))
	}
	waitUntil(t, "the messages at the handler", func() bool { return got.count() == n })
	waitUntil(t, "the first call", func() bool { return g.inside.Load() == 1 })
	if err := tr.Disconnect(context.Background()); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the waiting messages dropped", func() bool { return tr.Stats().ObservationsDropped == n-1 })
	if q := tr.observing(); q != 0 {
		t.Errorf("%d messages wait", q)
	}
	if g.inside.Load() != 1 {
		t.Error("the call in progress returned")
	}
}

// A call that overruns ObservationTimeout is abandoned and counted: the
// next message is observed beside it; when it returns, the gauge goes back
// and the total stays.
func TestObservationTimeout(t *testing.T) {
	b := startFakeBroker(t)
	release := make(chan struct{})
	var obs observed
	tr := &Transport{ObservationTimeout: 20 * time.Millisecond, OnMessage: func(m Message) {
		if m.Topic == "t/slow" {
			<-release
		}
		obs.add(m)
	}}
	connect(t, tr, opts(b, "sub", nil))
	var got received
	subscribe(t, tr, "t/+", got.handler)
	b.inject("t/slow", nil)
	b.inject("t/next", nil)
	if msgs := obs.wait(t, 1); msgs[0].Topic != "t/next" {
		t.Errorf("observed %q, want t/next", msgs[0].Topic)
	}
	if st := tr.Stats(); st.ObservationsAbandoned != 1 || st.ObservationsRunning != 1 {
		t.Errorf("Stats %+v: want 1 abandoned, 1 running", st)
	}
	close(release)
	obs.wait(t, 2)
	waitUntil(t, "the gauge back to 0", func() bool { return tr.Stats().ObservationsRunning == 0 })
	if st := tr.Stats(); st.ObservationsAbandoned != 1 || st.ObservationsDropped != 0 {
		t.Errorf("Stats %+v: want 1 abandoned, none dropped", st)
	}
}

// ObservationTimeout is bounded: zero is the default, a negative value or
// one above MaxObservationTimeout makes Connect fail with
// sparkplugb.ErrInvalidConfig, before it dials; a value changed after
// Connect is held within the bound.
func TestObservationTimeoutBounds(t *testing.T) {
	b := startFakeBroker(t)
	for _, d := range []time.Duration{-time.Nanosecond, MaxObservationTimeout + time.Nanosecond, time.Hour} {
		tr := &Transport{ObservationTimeout: d}
		err := tr.Connect(context.Background(), opts(b, "sub", nil))
		if !errors.Is(err, sparkplugb.ErrInvalidConfig) {
			t.Errorf("ObservationTimeout %v: Connect returned %v, want ErrInvalidConfig", d, err)
			_ = tr.Disconnect(context.Background())
		}
	}
	for _, d := range []time.Duration{0, time.Millisecond, MaxObservationTimeout} {
		tr := &Transport{ObservationTimeout: d}
		connect(t, tr, opts(b, "sub", nil))
	}
	for d, want := range map[time.Duration]time.Duration{
		0:                         defaultObservationTimeout,
		-time.Second:              defaultObservationTimeout,
		time.Second:               time.Second,
		MaxObservationTimeout:     MaxObservationTimeout,
		2 * MaxObservationTimeout: MaxObservationTimeout,
	} {
		if got := (&Transport{ObservationTimeout: d}).observationTimeout(); got != want {
			t.Errorf("observationTimeout for %v: %v, want %v", d, got, want)
		}
	}
}

// A call that was abandoned and then ends its goroutine (runtime.Goexit)
// leaves the count, and starts no second lane; one that ends it within
// ObservationTimeout lets the lane go on.
func TestObservationGoexitAfterTimeout(t *testing.T) {
	b := startFakeBroker(t)
	release := make(chan struct{})
	var obs observed
	var calls atomic.Int32
	tr := &Transport{Logger: sparkplugb.NopLogger(), ObservationTimeout: 20 * time.Millisecond, OnMessage: func(m Message) {
		calls.Add(1)
		obs.add(m)
		switch m.Topic {
		case "t/slow":
			<-release
			runtime.Goexit()
		case "t/exit":
			runtime.Goexit()
		}
	}}
	connect(t, tr, opts(b, "sub", nil))
	var got received
	subscribe(t, tr, "t/+", got.handler)
	b.inject("t/slow", nil)
	b.inject("t/exit", nil)
	b.inject("t/last", nil)
	obs.wait(t, 3)
	close(release)
	waitUntil(t, "the gauge back to 0", func() bool { return tr.Stats().ObservationsRunning == 0 })
	b.inject("t/after", nil)
	obs.wait(t, 4)
	time.Sleep(50 * time.Millisecond)
	if n := calls.Load(); n != 4 {
		t.Errorf("%d calls, want 4", n)
	}
	if st := tr.Stats(); st.ObservationsAbandoned != 1 || st.ObservationsDropped != 0 {
		t.Errorf("Stats %+v: want 1 abandoned, none dropped", st)
	}
}

// While MaxAbandonedObservations calls run, the messages are not observed,
// and counted; those that waited are dropped when the last one is
// abandoned.
func TestObservationsWhileTheBudgetIsSpent(t *testing.T) {
	b := startFakeBroker(t)
	g := newGate()
	defer g.open()
	tr := &Transport{OnMessage: g.block, ObservationTimeout: 20 * time.Millisecond}
	connect(t, tr, opts(b, "sub", nil))
	var got received
	subscribe(t, tr, "t/+", got.handler)
	for i := range MaxAbandonedObservations {
		b.inject("t/x", nil)
		waitUntil(t, "the call", func() bool { return int(g.inside.Load()) == i+1 })
	}
	// The last call is in progress: these wait behind it, and are dropped
	// when it is abandoned.
	b.inject("t/x", nil)
	b.inject("t/x", nil)
	waitUntil(t, "the budget spent", func() bool { return tr.Stats().ObservationsRunning == MaxAbandonedObservations })
	waitUntil(t, "the waiting messages dropped", func() bool { return tr.Stats().ObservationsDropped == 2 })
	b.inject("t/x", nil)
	waitUntil(t, "the next one dropped", func() bool { return tr.Stats().ObservationsDropped == 3 })
	if q := tr.observing(); q != 0 {
		t.Errorf("%d messages wait", q)
	}
	if n := int(g.inside.Load()); n != MaxAbandonedObservations {
		t.Errorf("%d calls in OnMessage", n)
	}
}

// dropEnded drops the messages of the connection that ended only.
func TestDropEndedKeepsTheOthers(t *testing.T) {
	tr := &Transport{}
	ended, other := newConn(), newConn()
	defer ended.cancel()
	defer other.cancel()
	in := func(n int) *inbound { return &inbound{size: n} }
	tr.obs.queue = []observation{{ended, in(1)}, {other, in(2)}, {ended, in(4)}, {other, in(8)}}
	tr.obs.bytes = 15
	tr.dropEnded(ended)
	if len(tr.obs.queue) != 2 || tr.obs.queue[0].c != other || tr.obs.queue[1].in.size != 8 || tr.obs.bytes != 10 {
		t.Errorf("queue %+v, %d bytes", tr.obs.queue, tr.obs.bytes)
	}
	if d := tr.Stats().ObservationsDropped; d != 2 {
		t.Errorf("dropped %d, want 2", d)
	}
}

// A message queued for a connection that has already ended is dropped by
// the lane, not observed.
func TestObservationOfAnEndedConnection(t *testing.T) {
	called := make(chan struct{}, 1)
	tr := &Transport{OnMessage: func(Message) { called <- struct{}{} }}
	c := newConn()
	c.cancel()
	tr.enqueue(c, &inbound{t: tr})
	waitUntil(t, "the drop", func() bool { return tr.Stats().ObservationsDropped == 1 })
	waitUntil(t, "the lane stopped", func() bool {
		tr.obs.mu.Lock()
		defer tr.obs.mu.Unlock()
		return !tr.obs.lane
	})
	if len(called) != 0 {
		t.Error("observed")
	}
}

// An edge node that walks from server to server, over one transport whose
// OnMessage does not return, holds at most MaxAbandonedObservations calls
// in it, all counted.
func TestWalksDoNotAccumulateObservations(t *testing.T) {
	const walks = 2 * MaxAbandonedObservations
	b := startFakeBroker(t)
	g := newGate()
	defer g.open()
	tr := &Transport{OnMessage: g.block, ObservationTimeout: 20 * time.Millisecond}
	n, err := edge.New(tr, edge.Config{
		GroupID: "g", EdgeNodeID: "e", ClientID: "e", PrimaryHostID: "h",
		ServerURLs:  []string{b.url(), b.url()},
		Logger:      sparkplugb.NopLogger(),
		RetryPolicy: sparkplugb.NoRetry(),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	go func() { _ = n.Connect(ctx) }()
	defer func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer ccancel()
		_ = n.Close(cctx)
	}()
	ts := 1
	for i := range walks {
		waitUntil(t, "waiting for the primary host", func() bool { return n.State() == edge.WaitingForPrimaryHost })
		waitUntil(t, "the STATE subscription", func() bool { return b.subscribed("spBv1.0/STATE/h") })
		waitUntil(t, "no message waiting", func() bool { return tr.observing() == 0 })
		before := tr.Stats().ObservationsDropped
		b.inject("spBv1.0/STATE/h", fmt.Appendf(nil, `{"online":true,"timestamp":%d}`, ts))
		ts++
		waitUntil(t, "online", func() bool { return n.State() == edge.Online })
		waitUntil(t, "a call entered, or the message dropped", func() bool {
			return int(g.inside.Load()) == i+1 || tr.Stats().ObservationsDropped > before
		})
		b.inject("spBv1.0/STATE/h", fmt.Appendf(nil, `{"online":false,"timestamp":%d}`, ts))
		ts++
	}
	waitUntil(t, "waiting for the primary host", func() bool { return n.State() == edge.WaitingForPrimaryHost })
	waitBounded(t, g, tr)
	if st := tr.Stats(); st.ObservationsDropped == 0 {
		t.Errorf("Stats %+v: nothing dropped", st)
	}
}

// abandon does nothing for a call that has returned; with no message
// waiting, it stops the lane, and the next message starts one.
func TestAbandonStates(t *testing.T) {
	tr := &Transport{}
	tr.obs.lane = true
	tr.abandon(&call{done: true})
	if st := tr.Stats(); st.ObservationsAbandoned != 0 || st.ObservationsRunning != 0 || !tr.obs.lane {
		t.Errorf("a call that returned: Stats %+v, lane %v", st, tr.obs.lane)
	}
	cl := &call{}
	tr.abandon(cl)
	if st := tr.Stats(); st.ObservationsAbandoned != 1 || st.ObservationsRunning != 1 || tr.obs.lane || !cl.abandoned {
		t.Errorf("an empty queue: Stats %+v, lane %v", st, tr.obs.lane)
	}
	if !tr.obs.finish(cl) {
		t.Error("finish: not abandoned")
	}
	if st := tr.Stats(); st.ObservationsRunning != 0 || st.ObservationsAbandoned != 1 {
		t.Errorf("returned: Stats %+v", st)
	}
}
