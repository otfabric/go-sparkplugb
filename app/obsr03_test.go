// SPDX-License-Identifier: MIT

package app

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/internal/fake"
	"github.com/otfabric/go-sparkplugb/mqtt"
	"github.com/otfabric/go-sparkplugb/payload"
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

// obsMetrics calls message for OnMessage, and counts what it is told of
// connects and dropped messages.
type obsMetrics struct {
	NopMetrics
	message func()
	drops   atomic.Int32
	mu      sync.Mutex
	conns   []error
	urls    []string
}

func (m *obsMetrics) OnMessage(string) {
	if m.message != nil {
		m.message()
	}
}
func (m *obsMetrics) OnSessionDrop(string, string, string) { m.drops.Add(1) }
func (m *obsMetrics) OnConnect(url string, _ time.Duration, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.urls, m.conns = append(m.urls, url), append(m.conns, err)
}

const badTopic = "spBv1.0/x" // EventMalformed

// Admission: while a consumer of ordinary traffic blocks for good and the
// ordinary queue is full, every fact is admitted and delivered, and only the
// ordinary losses are counted. Shutdown: Close delivers the facts all the
// same.
func TestOBSR03_BlockedOrdinaryConsumer(t *testing.T) {
	for name, block := range map[string]func(*Config, *valve){
		"OnNodeData": func(c *Config, g *valve) {
			c.OnNodeData = func(string, string, []*pb.Payload_Metric) { g.wait() }
		},
		"Metrics": func(c *Config, g *valve) { c.Metrics = &obsMetrics{message: g.wait} },
		"Logger":  func(c *Config, g *valve) { c.Logger = callLogger{g.wait} },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := newValve()
				defer g.release()
				var refused atomic.Int32
				a, tr := admissionRig(t, func(c *Config) {
					c.AuthorizeNode = func(_ context.Context, r sparkplugb.NodeRequest) error {
						if r.EdgeNodeID == "bad" {
							return errors.New("refused")
						}
						return nil
					}
					c.OnNodeEvent = func(e sparkplugb.NodeEvent) {
						if e.Kind == sparkplugb.EventNodeRefused || e.Kind == sparkplugb.EventMalformed {
							refused.Add(1)
						}
					}
					block(c, g)
				})
				deliverTimed(tr, topic.NBIRTH, "n1", sessMsg(0, 100, payload.BdSeqMetric(1)))
				synctest.Wait()
				g.shut.Store(true)
				const n = sparkplugb.MaxQueuedNotifications + 100
				for i := range n {
					deliverTimed(tr, topic.NDATA, "n1", sessMsg(uint64((i+1)%256), uint64(101+i)))
					deliverTimed(tr, topic.NBIRTH, "bad", sessMsg(0, 100, payload.BdSeqMetric(1)))
					synctest.Wait()
				}
				if got := refused.Load(); got != n {
					t.Errorf("%d refusals delivered while %s blocks, want %d", got, name, n)
				}
				s := a.DeliveryStats()
				if s.SecurityEventsDropped != 0 || a.NodeEventsDropped() != 0 {
					t.Errorf("facts counted as dropped: %+v", s)
				}
				if s.NotificationsDropped == 0 && s.LogEntriesDropped == 0 {
					t.Errorf("no ordinary loss counted: %+v", s)
				}
				tr.Deliver(tr.Conn(), badTopic, nil)
				start := time.Now()
				if err := a.Close(context.Background()); err != nil {
					t.Error(err)
				}
				if d := time.Since(start); d > sparkplugb.MaxCloseDrain {
					t.Errorf("Close took %v", d)
				}
				if got := refused.Load(); got != n+1 {
					t.Errorf("%d facts delivered after Close, want %d", got, n+1)
				}
			})
		})
	}
}

// Delivery: a Logger that returns, but slower than its entries come, does
// not hold the facts, nor the callbacks of the messages.
func TestOBSR03_SlowLogger(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var facts, births atomic.Int32
		a, tr := admissionRig(t, func(c *Config) {
			c.Logger = callLogger{func() { time.Sleep(10 * time.Millisecond) }}
			c.OnNodeEvent = func(sparkplugb.NodeEvent) { facts.Add(1) }
			c.OnNodeBirth = func(string, string, []*pb.Payload_Metric) { births.Add(1) }
		})
		const n = 2000
		for i := range n {
			deliverTimed(tr, topic.NDATA, "n1", []byte{0xff}) // malformed: a fact and an entry
			if i == n/2 {
				deliverTimed(tr, topic.NBIRTH, "n2", sessMsg(0, 100, payload.BdSeqMetric(1)))
			}
			time.Sleep(5 * time.Millisecond)
		}
		if got := facts.Load(); got != n {
			t.Errorf("%d facts delivered, want %d", got, n)
		}
		if births.Load() != 1 {
			t.Error("OnNodeBirth held by the Logger")
		}
		_ = a.Close(context.Background())
		time.Sleep(time.Second) // the entry Close left running
	})
}

// Saturation: a flood of facts whose consumer blocks for good is bounded,
// starts no goroutine, never holds the transport's goroutine and takes no
// message callback's place. Its losses move the security counters only.
func TestOBSR03_FactFlood(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newValve()
		defer g.release()
		g.shut.Store(true)
		var data atomic.Int32
		a, tr := admissionRig(t, func(c *Config) {
			c.OnNodeEvent = func(sparkplugb.NodeEvent) { g.wait() }
			c.OnNodeData = func(string, string, []*pb.Payload_Metric) { data.Add(1) }
		})
		deliverTimed(tr, topic.NBIRTH, "n1", sessMsg(0, 100, payload.BdSeqMetric(1)))
		tr.Deliver(tr.Conn(), badTopic, nil)
		synctest.Wait() // OnNodeEvent blocks
		start := time.Now()
		const extra = 500
		for range MaxQueuedNodeEvents + extra {
			tr.Deliver(tr.Conn(), badTopic, nil)
		}
		if d := time.Since(start); d != 0 {
			t.Errorf("the transport's goroutine waited %v", d)
		}
		const n = 100
		for i := range n {
			deliverTimed(tr, topic.NDATA, "n1", sessMsg(uint64(i+1), uint64(101+i)))
			synctest.Wait()
		}
		if got := data.Load(); got != n {
			t.Errorf("%d OnNodeData calls during the flood, want %d", got, n)
		}
		if got := a.owned.Len(); got > 2 {
			t.Errorf("%d goroutines during the flood, want the two workers", got)
		}
		s := a.DeliveryStats()
		if s.SecurityEventsDropped != extra || a.NodeEventsDropped() != extra || s.NotificationsDropped != 0 {
			t.Errorf("NodeEventsDropped %d, stats %+v; want %d facts and nothing else", a.NodeEventsDropped(), s, extra)
		}
	})
}

// The facts that wait are bounded in bytes too: a publisher chooses the IDs
// of its topics.
func TestOBSR03_FactBytes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newValve()
		defer g.release()
		g.shut.Store(true)
		a, tr := admissionRig(t, func(c *Config) { c.OnNodeEvent = func(sparkplugb.NodeEvent) { g.wait() } })
		tr.Deliver(tr.Conn(), badTopic, nil)
		synctest.Wait()
		const size = 60 << 10
		node := strings.Repeat("n", size)
		for range 200 {
			deliverTimed(tr, topic.NDATA, node, []byte{0xff})
		}
		waiting := 200 - a.NodeEventsDropped()
		if waiting*size > sparkplugb.MaxQueuedFactBytes || waiting < 60 {
			t.Errorf("%d facts of %d bytes wait, bound %d", waiting, size, sparkplugb.MaxQueuedFactBytes)
		}
	})
}

// A drop reported to the Metrics (OnSessionDrop) is a fact: admitted while
// ordinary traffic fills its queue.
func TestOBSR03_DropMetrics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newValve()
		defer g.release()
		m := &obsMetrics{message: g.wait}
		a, tr := admissionRig(t, func(c *Config) { c.Metrics = m })
		deliverTimed(tr, topic.NBIRTH, "n1", sessMsg(0, 100000, payload.BdSeqMetric(1)))
		synctest.Wait()
		g.shut.Store(true)
		for i := range sparkplugb.MaxQueuedNotifications + 50 {
			deliverTimed(tr, topic.NDATA, "n1", sessMsg(uint64((i+1)%256), uint64(100001+i)))
		}
		before := a.DeliveryStats()
		if before.NotificationsDropped == 0 || before.SecurityEventsDropped != 0 {
			t.Fatalf("the ordinary queue is not full: %+v", before)
		}
		deliverTimed(tr, topic.NDATA, "n1", sessMsg(200, 500)) // of a session that ended
		synctest.Wait()
		if m.drops.Load() != 1 {
			t.Errorf("%d OnSessionDrop calls, want 1; %+v", m.drops.Load(), a.DeliveryStats())
		}
	})
}

// Shutdown with a consumer of each worker blocked: Close returns within one
// MaxCloseDrain, both calls left running counted, and what waited counted
// each with its own.
func TestOBSR03_CloseBothBlocked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newValve()
		defer g.release()
		g.shut.Store(true)
		a, tr := admissionRig(t, func(c *Config) {
			c.OnNodeEvent = func(sparkplugb.NodeEvent) { g.wait() }
			c.OnNodeBirth = func(string, string, []*pb.Payload_Metric) { g.wait() }
		})
		for i := range 3 {
			deliverTimed(tr, topic.NBIRTH, "n1", sessMsg(0, uint64(100+i), payload.BdSeqMetric(uint64(i))))
			tr.Deliver(tr.Conn(), badTopic, nil)
		}
		synctest.Wait()
		start := time.Now()
		if err := a.Close(context.Background()); err != nil {
			t.Error(err)
		}
		if d := time.Since(start); d != sparkplugb.MaxCloseDrain {
			t.Errorf("Close took %v, want %v", d, sparkplugb.MaxCloseDrain)
		}
		s := a.DeliveryStats()
		if s.CallbacksLeftRunning != 2 || s.NotificationsDropped != 2 || s.SecurityEventsDropped != 2 || s.StateTransitionsDropped != 2 {
			t.Errorf("stats %+v; want 2 callbacks left, 2 births, 2 facts, 2 transitions", s)
		}
	})
}

// Close called by a callback of either worker does not wait for that one,
// and lets the other deliver what it has queued.
func TestOBSR03_CloseFromEitherWorker(t *testing.T) {
	for _, from := range []string{"OnNodeEvent", "OnNodeBirth"} {
		t.Run(from, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var a *Application
				var once sync.Once
				var facts, births, closed atomic.Int32
				var took time.Duration
				closing := func() {
					once.Do(func() {
						time.Sleep(time.Millisecond) // the messages after it are queued
						start := time.Now()
						_ = a.Close(context.Background())
						took = time.Since(start)
					})
				}
				slow := func(n *atomic.Int32) { time.Sleep(50 * time.Millisecond); n.Add(1) }
				var tr *fake.Transport
				a, tr = admissionRig(t, func(c *Config) {
					c.OnNodeEvent = func(sparkplugb.NodeEvent) {
						if from == "OnNodeEvent" {
							closing()
							return
						}
						slow(&facts)
					}
					c.OnNodeBirth = func(string, string, []*pb.Payload_Metric) {
						if from == "OnNodeBirth" {
							closing()
							return
						}
						slow(&births)
					}
					c.OnState = func(_, s State) {
						if s == Closed {
							closed.Add(1)
						}
					}
				})
				for i := range 3 {
					tr.Deliver(tr.Conn(), badTopic, nil)
					deliverTimed(tr, topic.NBIRTH, "n1", sessMsg(0, uint64(100+i), payload.BdSeqMetric(uint64(i))))
				}
				time.Sleep(time.Minute)
				synctest.Wait()
				if took >= sparkplugb.MaxCloseDrain {
					t.Errorf("Close took %v", took)
				}
				if from == "OnNodeEvent" && (births.Load() != 3 || closed.Load() != 1) {
					t.Errorf("%d births, %d Closed delivered, want 3, 1", births.Load(), closed.Load())
				}
				if from == "OnNodeBirth" && facts.Load() != 3 {
					t.Errorf("%d facts delivered, want 3", facts.Load())
				}
			})
		})
	}
}

// The transitions that wait are bounded, the oldest dropped and counted: the
// newest state is always delivered.
func TestTransitionsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newValve()
		defer g.release()
		var last atomic.Int32
		a, tr := admissionRig(t, func(c *Config) {
			c.OnState = func(_, s State) { g.wait(); last.Store(int32(s)) }
		})
		synctest.Wait()
		g.shut.Store(true)
		tr.Lose(tr.Conn()) // Disconnected: OnState blocks on the worker
		synctest.Wait()
		const cycles = sparkplugb.MaxQueuedTransitions
		for range cycles {
			if err := a.Connect(context.Background()); err != nil {
				t.Fatal(err)
			}
			if err := a.Disconnect(context.Background()); err != nil {
				t.Fatal(err)
			}
		}
		if err := a.Connect(context.Background()); err != nil {
			t.Fatal(err)
		}
		want := uint64(3*cycles + 2 - sparkplugb.MaxQueuedTransitions)
		if got := a.DeliveryStats().StateTransitionsDropped; got != want {
			t.Errorf("StateTransitionsDropped %d, want %d", got, want)
		}
		g.release()
		synctest.Wait()
		if State(last.Load()) != Connected {
			t.Errorf("last state delivered %s, want %s", State(last.Load()), Connected)
		}
	})
}

// failConnect is a transport whose Connect fails while err is set.
type failConnect struct {
	*fake.Transport
	err error
}

func (f *failConnect) Connect(ctx context.Context, o mqtt.ConnectOpts) error {
	if f.err != nil {
		return f.err
	}
	return f.Transport.Connect(ctx, o)
}

// Metrics.OnConnect is called once for each Connect, with its error, but for
// one that finds the runtime closed.
func TestMetricsOnConnect(t *testing.T) {
	refused := errors.New("not authorized")
	tr := &failConnect{Transport: &fake.Transport{}, err: refused}
	m := &obsMetrics{}
	cfg := testConfig()
	cfg.BrokerURL, cfg.ServerURLs = "", []string{"tcp://first:1883", "tcp://second:1883"}
	cfg.Metrics = m
	a, err := New(tr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, a)
	_ = a.Connect(context.Background())
	tr.err = nil
	if err := a.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := a.Connect(context.Background()); !errors.Is(err, ErrClosed) {
		t.Errorf("Connect after Close: %v", err)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.conns) != 2 || !errors.Is(m.conns[0], refused) || m.conns[1] != nil || m.urls[0] != "tcp://first:1883" {
		t.Errorf("OnConnect %v %v, want the refusal, then nil", m.urls, m.conns)
	}
}
