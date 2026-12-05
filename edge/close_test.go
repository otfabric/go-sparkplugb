// SPDX-License-Identifier: MIT

package edge

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/otfabric/go-sparkplugb/mqtt"
	"github.com/otfabric/go-sparkplugb/payload"
	pb "github.com/otfabric/go-sparkplugb/proto"
	"github.com/otfabric/go-sparkplugb/topic"
)

// operations calls every operation of the node that needs it open, and
// says which error each returns while the node is open and cannot do it.
func operations(t *testing.T) []struct {
	name string
	call func(*Node) error
	open error
} {
	ctx := context.Background()
	ms := func() []*pb.Payload_Metric { return []*pb.Payload_Metric{intMetric(t, "x", 1)} }
	return []struct {
		name string
		call func(*Node) error
		open error
	}{
		{"PublishBirth", func(n *Node) error { return n.PublishBirth(ctx, ms()) }, ErrNotConnected},
		{"PublishDeviceBirth", func(n *Node) error { return n.PublishDeviceBirth(ctx, "d1", ms()) }, ErrNoBirth},
		{"PublishNodeData", func(n *Node) error { return n.PublishNodeData(ctx, ms()) }, ErrNoBirth},
		{"PublishDeviceData", func(n *Node) error { return n.PublishDeviceData(ctx, "d1", ms()) }, ErrNoBirth},
		{"PublishDeviceDeath", func(n *Node) error { return n.PublishDeviceDeath(ctx, "d1") }, ErrNoBirth},
		{"Rebirth", func(n *Node) error { return n.Rebirth(ctx) }, ErrNotConnected},
	}
}

// Close contract 3: an operation called once Close was called, while Close
// is still disconnecting or after it returned, returns an error that matches
// ErrClosed, and the error it returns while the node is open. Connect
// returns ErrClosed, Disconnect nil.
func TestOperationsAfterClose(t *testing.T) {
	for _, when := range []string{"during Close", "after Close"} {
		t.Run(when, func(t *testing.T) {
			tr := newEventTransport()
			if when == "during Close" {
				tr.disconnect = newGate()
			}
			n, err := New(tr, testConfig())
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			if err := n.Connect(ctx); err != nil {
				t.Fatal(err)
			}
			if err := n.PublishBirth(ctx, []*pb.Payload_Metric{intMetric(t, "x", 1)}); err != nil {
				t.Fatal(err)
			}
			if err := n.PublishDeviceBirth(ctx, "d1", []*pb.Payload_Metric{intMetric(t, "y", 1)}); err != nil {
				t.Fatal(err)
			}
			closed := make(chan error, 1)
			if when == "during Close" {
				go func() { closed <- n.Close(ctx) }()
				wait(t, "Close reaching the transport", tr.disconnect.arrived)
			} else if err := n.Close(ctx); err != nil {
				t.Fatal(err)
			}

			published := len(tr.getPublished())
			for _, op := range operations(t) {
				err := op.call(n)
				if !errors.Is(err, ErrClosed) || !errors.Is(err, op.open) {
					t.Errorf("%s %s: %v, want ErrClosed and %v", op.name, when, err, op.open)
				}
			}
			if err := n.Connect(ctx); !errors.Is(err, ErrClosed) {
				t.Errorf("Connect %s: %v, want ErrClosed", when, err)
			}
			if when == "during Close" {
				close(tr.disconnect.open)
				if err := wait(t, "Close", closed); err != nil {
					t.Errorf("Close: %v", err)
				}
			}
			if err := n.Disconnect(ctx); err != nil {
				t.Errorf("Disconnect after Close: %v, want nil", err)
			}
			if p := tr.getPublished()[published:]; len(p) != 0 {
				t.Errorf("published %d messages after Close was called", len(p))
			}
		})
	}
}

// An operation that fails on one goroutine and Close on another are ordered
// by the node's lock only: the operation builds its error, which reads
// whether the node is closed, before it releases the lock. Before, it read
// that after releasing the lock, and the race detector reported the read
// against the write of Close (FuzzEdgeMessages, seed 7: the rebirth of an
// NCMD while the node waited for the primary host, and the Close of the
// test). The test runs the operation to its end on a goroutine and then
// Close, with nothing between them that orders them but the lock:
// runtime.NumGoroutine orders nothing for the race detector, which is what
// checks this test.
func TestOperationErrorBeforeClose(t *testing.T) {
	for _, op := range operations(t) {
		t.Run(op.name, func(t *testing.T) {
			n, err := New(newMockTransport(), testConfig())
			if err != nil {
				t.Fatal(err)
			}
			base := runtime.NumGoroutine()
			var wg sync.WaitGroup
			wg.Go(func() {
				if err := op.call(n); !errors.Is(err, op.open) || errors.Is(err, ErrClosed) {
					t.Errorf("%s: %v, want %v", op.name, err, op.open)
				}
			})
			for runtime.NumGoroutine() > base {
				runtime.Gosched()
			}
			if err := n.Close(context.Background()); err != nil {
				t.Error(err)
			}
			wg.Wait()
		})
	}
}

// errHeldPublish is what heldPublish returns for a publish it held, once
// the publish's context has ended.
var errHeldPublish = errors.New("held publish ended")

// heldPublish is the mock transport with its NDATA publish held until its
// context ends: a publish that waits for the broker.
type heldPublish struct {
	*mockTransport
	arrived chan struct{}
}

func (h *heldPublish) Publish(ctx context.Context, t string, qos byte, retained bool, p []byte) error {
	if strings.Contains(t, "/NDATA/") {
		close(h.arrived)
		<-ctx.Done()
		return fmt.Errorf("%w: %w", errHeldPublish, ctx.Err())
	}
	return h.mockTransport.Publish(ctx, t, qos, retained, p)
}

// Close contract 2: a publish on its way to the transport when Close is
// called ends with Close, with an error that matches ErrClosed as well as
// the transport's; Close then publishes the NDEATH and returns. Before,
// Close waited for the publish, which waited for the broker.
func TestCloseEndsAPublishInFlight(t *testing.T) {
	tr := &heldPublish{mockTransport: newMockTransport(), arrived: make(chan struct{})}
	n, err := New(tr, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if err := n.PublishBirth(ctx, []*pb.Payload_Metric{intMetric(t, "x", 1)}); err != nil {
		t.Fatal(err)
	}
	published := make(chan error, 1)
	go func() { published <- n.PublishNodeData(ctx, []*pb.Payload_Metric{intMetric(t, "x", 2)}) }()
	wait(t, "the publish reaching the transport", tr.arrived)

	closed := make(chan error, 1)
	go func() { closed <- n.Close(ctx) }()
	err = wait(t, "the publish in flight at Close", published)
	if !errors.Is(err, ErrClosed) || !errors.Is(err, errHeldPublish) || !errors.Is(err, context.Canceled) {
		t.Errorf("publish in flight at Close: %v, want ErrClosed and the transport's error", err)
	}
	if err := wait(t, "Close", closed); err != nil {
		t.Errorf("Close: %v", err)
	}
	ndeath := topic.Topic{GroupID: "testGroup", Type: topic.NDEATH, EdgeNodeID: "testNode"}.String()
	if !publishedTo(tr.mockTransport, ndeath) {
		t.Error("Close published no NDEATH")
	}
}

// rebirthHeld is the mock transport with every NBIRTH after the first held
// until its context ends: a rebirth that waits for the broker.
type rebirthHeld struct {
	*mockTransport
	mu     sync.Mutex
	births int
}

func (r *rebirthHeld) Publish(ctx context.Context, t string, qos byte, retained bool, p []byte) error {
	if strings.Contains(t, "/NBIRTH/") {
		r.mu.Lock()
		r.births++
		first := r.births == 1
		r.mu.Unlock()
		if !first {
			<-ctx.Done()
			return ctx.Err()
		}
	}
	return r.mockTransport.Publish(ctx, t, qos, retained, p)
}

// Close contract 4: Close ends the rebirth an NCMD asked for, which waits
// for the broker, and returns once its goroutine has ended. Before, Close
// waited for the rebirth's own deadline of 10 s, and returned before the
// goroutine ended.
func TestCloseEndsTheRebirth(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &rebirthHeld{mockTransport: newMockTransport()}
		log := &errorLog{}
		cfg := testConfig()
		cfg.Logger = log
		n, err := New(tr, cfg)
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		if err := n.Connect(ctx); err != nil {
			t.Fatal(err)
		}
		if err := n.PublishBirth(ctx, []*pb.Payload_Metric{intMetric(t, "x", 1)}); err != nil {
			t.Fatal(err)
		}
		b, err := payload.Encode(&pb.Payload{Metrics: []*pb.Payload_Metric{payload.RebirthMetric(true)}})
		if err != nil {
			t.Fatal(err)
		}
		tr.deliver(topic.ForNCMD("testGroup", "testNode"), b)
		// The NBIRTH of the rebirth is stamped a millisecond after the
		// first one: let the clock of the bubble pass it.
		time.Sleep(time.Millisecond)
		synctest.Wait() // the rebirth waits for the broker
		tr.mu.Lock()
		births := tr.births
		tr.mu.Unlock()
		if rebirthDone(n) || births != 2 {
			t.Fatalf("rebirth done %v, %d NBIRTHs published, want the second one waiting", rebirthDone(n), births)
		}

		start := time.Now()
		if err := n.Close(ctx); err != nil {
			t.Errorf("Close: %v", err)
		}
		if d := time.Since(start); d != 0 {
			t.Errorf("Close took %v on the clock of the bubble, want it to end the rebirth at once", d)
		}
		// The rebirth's own work has ended; it may still be in application
		// code (Metrics.OnPublish of the NBIRTH, the Logger), which Close
		// does not wait for (C11), and ends with it.
		if running, _ := n.owned.Abandoned(); n.owned.Len() > running {
			t.Error("the rebirth's own work still runs after Close returned")
		}
		synctest.Wait()
		if !rebirthDone(n) {
			t.Error("the rebirth still runs once its callbacks returned")
		}
		if c := log.count("rebirth"); c != 0 {
			t.Errorf("%d errors logged for the rebirth that Close ended, want none", c)
		}
	})
}

// L10 on a goroutine of the node: Close called from the application's code
// that the walk to another server runs returns, without waiting for the
// walk, which ends after that code returns.
func TestCloseFromTheWalk(t *testing.T) {
	for _, from := range []string{"OnState", "Metrics.OnConnect", "RetryPolicy"} {
		t.Run(from, func(t *testing.T) {
			e := newEventTransport()
			var n *Node
			closed := make(chan error, 1)
			closeOnce := sync.OnceFunc(func() { closed <- n.Close(context.Background()) })
			walking := make(chan struct{})
			cfg := testConfig()
			cfg.PrimaryHostID = "host"
			cfg.OnState = func(old, new State) {
				select {
				case <-walking:
				default:
					return
				}
				if from == "OnState" && old == Online && new == Disconnected {
					closeOnce()
				}
			}
			cfg.Metrics = closingMetrics{close: func() {
				if from == "Metrics.OnConnect" {
					closeOnce()
				}
			}}
			cfg.RetryPolicy = closingRetry{close: closeOnce}
			n, err := New(e, cfg)
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			if err := n.Connect(ctx); err != nil {
				t.Fatal(err)
			}
			subscribedTo(t, e, topic.ForState("host"))
			e.deliver(topic.ForState("host"), hostState(true, 1))
			if s := n.State(); s != Online {
				t.Fatalf("state %s, want online", s)
			}
			if from == "RetryPolicy" {
				e.mu.Lock()
				e.connectErr = errors.New("refused")
				e.mu.Unlock()
			}
			close(walking)
			e.deliver(topic.ForState("host"), hostState(false, 2))
			if err := wait(t, "Close called from "+from+" during the walk", closed); err != nil {
				t.Errorf("Close: %v", err)
			}
			eventually(t, "the end of the walk", func() bool { return n.ownWork() == 0 })
			if s := n.State(); s != Closed {
				t.Errorf("state %s, want closed", s)
			}
		})
	}
}

// TestCloseFromTheTransportOnTheWalk: the application's transport, called
// by the walk on a goroutine of the node, calls Close with the context it
// was given (made from it, without its cancellation): Close recognises the
// walk by that context, does not wait for it, and accounts for it until it
// returns. Nothing identifies the goroutine.
func TestCloseFromTheTransportOnTheWalk(t *testing.T) {
	e := newEventTransport()
	tr := &closingTransport{eventTransport: e}
	var n *Node
	closed := make(chan error, 1)
	cfg := testConfig()
	cfg.PrimaryHostID = "host"
	n, err := New(tr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	subscribedTo(t, e, topic.ForState("host"))
	e.deliver(topic.ForState("host"), hostState(true, 1))
	if s := n.State(); s != Online {
		t.Fatalf("state %s, want online", s)
	}
	var abandoned uint64
	tr.close.Store(func(ctx context.Context) {
		err := n.Close(context.WithoutCancel(ctx))
		abandoned = n.DeliveryStats().CallbacksAbandoned
		closed <- err
	})
	e.deliver(topic.ForState("host"), hostState(false, 2))
	if err := wait(t, "Close called from the transport during the walk", closed); err != nil {
		t.Errorf("Close: %v", err)
	}
	eventually(t, "the end of the walk", func() bool { return n.ownWork() == 0 })
	if s := n.State(); s != Closed || abandoned < 1 {
		t.Errorf("state %s, CallbacksAbandoned %d after Close; want closed, the walk counted", s, abandoned)
	}
}

// closingTransport calls close, once it is set, from its Connect, with the
// context of the Connect.
type closingTransport struct {
	*eventTransport
	close atomic.Value // func(context.Context)
	once  sync.Once
}

func (c *closingTransport) Connect(ctx context.Context, opts mqtt.ConnectOpts) error {
	if f, ok := c.close.Load().(func(context.Context)); ok {
		c.once.Do(func() { f(ctx) })
	}
	return c.eventTransport.Connect(ctx, opts)
}

// closingMetrics calls close from OnConnect.
type closingMetrics struct {
	NopMetrics
	close func()
}

func (c closingMetrics) OnConnect(string, time.Duration, error) { c.close() }

// closingRetry calls close from ShouldRetry and retries at once.
type closingRetry struct{ close func() }

func (c closingRetry) ShouldRetry(int, error) (bool, time.Duration) {
	c.close()
	return true, 0
}

// L3: a command callback that runs when Close is called. Close does not
// wait for it, and what it calls on the node afterwards returns ErrClosed.
func TestCommandHandlerRunningAtClose(t *testing.T) {
	tr := newMockTransport()
	entered, release := make(chan struct{}), make(chan struct{})
	after := make(chan error, 1)
	var n *Node
	cfg := testConfig()
	cfg.OnNodeCmd = func(string, []*pb.Payload_Metric) {
		close(entered)
		<-release
		after <- n.PublishNodeData(context.Background(), []*pb.Payload_Metric{intMetric(t, "x", 2)})
	}
	n, err := New(tr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if err := n.PublishBirth(ctx, []*pb.Payload_Metric{intMetric(t, "x", 1)}); err != nil {
		t.Fatal(err)
	}
	b, err := payload.Encode(&pb.Payload{Metrics: []*pb.Payload_Metric{intMetric(t, "cmd", 1)}})
	if err != nil {
		t.Fatal(err)
	}
	delivered := make(chan struct{})
	go func() { tr.deliver(topic.ForNCMD("testGroup", "testNode"), b); close(delivered) }()
	wait(t, "the command callback", entered)

	within(t, "Close while a command callback runs", func() {
		if err := n.Close(ctx); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	close(release)
	if err := wait(t, "the publish of the command callback", after); !errors.Is(err, ErrClosed) {
		t.Errorf("PublishNodeData from the callback after Close: %v, want ErrClosed", err)
	}
	wait(t, "the end of the delivery", delivered)
}

// L11: while a command callback is slow, the node is not held: its state,
// data and rebirth go on from other goroutines, and the transport's
// goroutine delivers the next message (SPB-2, since v0.11.0), whose
// callback waits for the slow one on the delivery worker.
func TestSlowCommandHandler(t *testing.T) {
	tr := newMockTransport()
	tr.unsettle()
	entered, release := make(chan struct{}), make(chan struct{})
	var mu sync.Mutex
	var handled []string
	cfg := testConfig()
	cfg.OnNodeCmd = func(_ string, ms []*pb.Payload_Metric) {
		if ms[0].GetName() == "slow" {
			close(entered)
			<-release
		}
		mu.Lock()
		handled = append(handled, ms[0].GetName())
		mu.Unlock()
	}
	n, err := New(tr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	defer n.Close(ctx)
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if err := n.PublishBirth(ctx, []*pb.Payload_Metric{intMetric(t, "x", 1)}); err != nil {
		t.Fatal(err)
	}
	cmd := func(name string) []byte {
		b, err := payload.Encode(&pb.Payload{Metrics: []*pb.Payload_Metric{intMetric(t, name, 1)}})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	ncmd := topic.ForNCMD("testGroup", "testNode")
	slow, next := cmd("slow"), cmd("next")
	delivered := make(chan struct{})
	go func() {
		tr.deliver(ncmd, slow)
		tr.deliver(ncmd, next)
		close(delivered)
	}()
	wait(t, "the slow command callback", entered)

	within(t, "the node while a command callback is slow", func() {
		if s := n.State(); s != Online {
			t.Errorf("state %s, want online", s)
		}
		if err := n.PublishNodeData(ctx, []*pb.Payload_Metric{intMetric(t, "x", 2)}); err != nil {
			t.Errorf("PublishNodeData: %v", err)
		}
		if err := n.Rebirth(ctx); err != nil {
			t.Errorf("Rebirth: %v", err)
		}
	})
	mu.Lock()
	if len(handled) != 0 {
		t.Errorf("handled %v while the slow callback runs, want nothing", handled)
	}
	mu.Unlock()
	wait(t, "the message after the slow one, delivered while it runs", delivered)
	close(release)
	n.settle()
	mu.Lock()
	defer mu.Unlock()
	if strings.Join(handled, " ") != "slow next" {
		t.Errorf("handled %v, want [slow next]", handled)
	}
}
