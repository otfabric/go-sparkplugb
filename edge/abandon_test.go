// SPDX-License-Identifier: MIT

package edge

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/otfabric/go-sparkplugb/internal/fake"
	"github.com/otfabric/go-sparkplugb/internal/routine"
)

// gateMetrics blocks Metrics.OnPublish of an NBIRTH while armed.
type gateMetrics struct {
	NopMetrics
	mu      sync.Mutex
	armed   bool
	entered chan struct{}
	gate    chan struct{}
}

func (m *gateMetrics) OnPublish(mt string, _ time.Duration, _ error) {
	m.mu.Lock()
	hold := m.armed && mt == "NBIRTH"
	if hold {
		m.armed = false
	}
	m.mu.Unlock()
	if hold {
		close(m.entered)
		<-m.gate
	}
}

// TestCloseWithBlockedOnPublish (C11): Close returns while Metrics.OnPublish
// of the rebirth an NCMD asked for blocks, with that goroutine left and
// counted; once it returns, nothing more is published and no goroutine
// remains.
func TestCloseWithBlockedOnPublish(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &gateMetrics{entered: make(chan struct{}), gate: make(chan struct{})}
		tr := &fake.Transport{}
		n := genNode(t, tr, func(c *Config) { c.Metrics = m })
		m.mu.Lock()
		m.armed = true
		m.mu.Unlock()
		tr.Deliver(1, ncmdTopic, command(t, boolMetric("Node Control/Rebirth", true)))
		<-m.entered

		if err := n.Close(context.Background()); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if running, _ := n.owned.Abandoned(); running != 1 {
			t.Fatalf("%d goroutines abandoned, want the rebirth's", running)
		}
		if !inStack("(*gateMetrics).OnPublish") {
			t.Error("the goroutine left is not in OnPublish")
		}
		published := len(tr.Published(nil))
		close(m.gate)
		synctest.Wait()
		if got := len(tr.Published(nil)); got != published {
			t.Errorf("%d messages published after Close", got-published)
		}
		if n.owned.Len() != 0 {
			t.Errorf("%d goroutines left", n.owned.Len())
		}
	})
}

// TestCloseWithBlockedWalkCallbacks (C11): Close returns while a callback of
// the walk to another server blocks (OnState, Metrics.OnConnect, the
// RetryPolicy); once it returns, the walk connects nothing and ends.
func TestCloseWithBlockedWalkCallbacks(t *testing.T) {
	for _, hook := range []string{"OnState", "OnConnect", "RetryPolicy"} {
		t.Run(hook, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				entered, gate := make(chan struct{}), make(chan struct{})
				var once sync.Once
				var armed sync.Mutex
				on := false
				block := func() {
					armed.Lock()
					b := on
					on = false
					armed.Unlock()
					if b {
						once.Do(func() { close(entered) })
						<-gate
					}
				}
				tr := &fake.Transport{NoSettle: true} // OnState and OnConnect block the delivery worker
				n := genNode(t, tr, func(c *Config) {
					c.BrokerURL = ""
					c.ServerURLs = []string{"tcp://a:1883", "tcp://b:1883"}
					c.PrimaryHostID = "h"
					switch hook {
					case "OnState":
						c.OnState = func(_, s State) {
							if s == Connecting {
								block()
							}
						}
					case "OnConnect":
						c.Metrics = onConnectMetrics{block}
					case "RetryPolicy":
						c.RetryPolicy = retryFunc(func(int, error) (bool, time.Duration) { block(); return true, time.Second })
					}
				})
				if hook != "OnState" {
					tr.HoldConnect() // the walk's Connect fails at its deadline
				}
				armed.Lock()
				on = true
				armed.Unlock()
				tr.Deliver(1, "spBv1.0/STATE/h", hostState(false, 2))
				<-entered
				// OnState and Metrics.OnConnect block the delivery worker,
				// not the walk (since v0.11.0), which goes on as far as it
				// can.
				synctest.Wait()

				conns := tr.Conns()
				if err := n.Close(context.Background()); err != nil {
					t.Fatalf("Close: %v", err)
				}
				if running, _ := n.owned.Abandoned(); running != 1 {
					t.Fatalf("%d goroutines abandoned, want the callback's", running)
				}
				close(gate)
				synctest.Wait()
				if tr.Conns() != conns || n.State() != Closed {
					t.Errorf("after the callback returned: %d connections (were %d), state %s", tr.Conns(), conns, n.State())
				}
				if n.owned.Len() != 0 {
					t.Errorf("%d goroutines left", n.owned.Len())
				}
			})
		})
	}
}

type onConnectMetrics struct{ block func() }

func (onConnectMetrics) OnStateChange(State, State)               {}
func (onConnectMetrics) OnPublish(string, time.Duration, error)   {}
func (onConnectMetrics) OnMessage(string)                         {}
func (m onConnectMetrics) OnConnect(string, time.Duration, error) { m.block() }

type retryFunc func(int, error) (bool, time.Duration)

func (f retryFunc) ShouldRetry(attempt int, err error) (bool, time.Duration) { return f(attempt, err) }

// TestCloseContext: Close returns at the end of its context while a
// goroutine of the node is in its own work, and says so.
func TestCloseContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, err := New(&fake.Transport{}, testConfig())
		if err != nil {
			t.Fatal(err)
		}
		release := make(chan struct{})
		n.owned.Go(func(*routine.Run) { <-release }) // the library's work, held
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := n.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Close: %v, want the deadline", err)
		}
		close(release)
		synctest.Wait()
	})
}

// logRecorder is a Logger that keeps every entry.
type logRecorder struct {
	mu      sync.Mutex
	entries []string
}

func (l *logRecorder) add(format string, args ...any) {
	l.mu.Lock()
	l.entries = append(l.entries, fmt.Sprintf(format, args...))
	l.mu.Unlock()
}

func (l *logRecorder) Debugf(format string, args ...any) { l.add(format, args...) }
func (l *logRecorder) Infof(format string, args ...any)  { l.add(format, args...) }
func (l *logRecorder) Warnf(format string, args ...any)  { l.add(format, args...) }
func (l *logRecorder) Errorf(format string, args ...any) { l.add(format, args...) }

func (l *logRecorder) has(prefix string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, e := range l.entries {
		if strings.HasPrefix(e, prefix) {
			return true
		}
	}
	return false
}

// TestOwnedGoroutinesLogAsApplicationCode: the entries the rebirth and the
// walk make on the node's goroutines are written as application code, one
// of each outcome: a rebirth whose NBIRTH fails, and a walk its RetryPolicy
// ends.
func TestOwnedGoroutinesLogAsApplicationCode(t *testing.T) {
	t.Run("rebirth failed", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			l := &logRecorder{}
			tr := &fake.Transport{}
			n := genNode(t, tr, func(c *Config) { c.Logger = l })
			defer n.Close(context.Background())
			tr.FailPublish(fake.Topic("/NBIRTH/"))
			tr.Deliver(1, ncmdTopic, command(t, boolMetric("Node Control/Rebirth", true)))
			time.Sleep(time.Second) // the bubble's clock: the NBIRTH waits for the next millisecond
			synctest.Wait()
			if !l.has("auto-rebirth failed") {
				t.Error("no entry for the failed rebirth")
			}
		})
	})
	t.Run("walk giving up", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			l := &logRecorder{}
			tr := &fake.Transport{}
			n := genNode(t, tr, func(c *Config) {
				c.Logger = l
				c.BrokerURL = ""
				c.ServerURLs = []string{"tcp://a:1883", "tcp://b:1883"}
				c.PrimaryHostID = "h"
				c.RetryPolicy = retryFunc(func(int, error) (bool, time.Duration) { return false, 0 })
			})
			defer n.Close(context.Background())
			g := tr.HoldConnect()
			defer g.Open()
			tr.Deliver(1, "spBv1.0/STATE/h", hostState(false, 2))
			time.Sleep(time.Hour) // the bubble's clock: the walk's Connect times out
			synctest.Wait()
			if !l.has("walk giving up") {
				t.Error("no entry for the walk that gave up")
			}
		})
	})
}
