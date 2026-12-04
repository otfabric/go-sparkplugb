// SPDX-License-Identifier: MIT

package host

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/internal/routine"
	"github.com/otfabric/go-sparkplugb/mqtt"
	"github.com/otfabric/go-sparkplugb/payload"
	"github.com/otfabric/go-sparkplugb/topic"
)

// deliverHeld delivers a message with the transport's lock held until the
// handler has returned: a rebirth request it starts publishes only then, so
// the events of the request are delivered on the request's goroutine.
func (m *mockTransport) deliverHeld(topicStr string, data []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var handler mqtt.MessageHandler
	for sub, h := range m.handlers {
		if mqttTopicMatch(sub, topicStr) {
			handler = h
			break
		}
	}
	handler(topicStr, data)
}

// closeSite is a callback the host calls on a goroutine or timer of its own.
type closeSite struct {
	name string
	cfg  func(c *Config, block func())
	step func(t *testing.T, a *App, tr *mockTransport)
}

func closeSites() []closeSite {
	nbirth := func(tr *mockTransport) {
		tr.deliverToAll(sessTopic(topic.NBIRTH, ""), sessMsg(0, 1000, payload.BdSeqMetric(0)))
	}
	logOn := func(prefix string) func(*Config, func()) {
		return func(c *Config, block func()) {
			c.Logger = funcLogger{func(msg string) {
				if strings.Contains(msg, prefix) {
					block()
				}
			}}
		}
	}
	return []closeSite{
		{name: "OnNodeEvent in a rebirth request",
			cfg: func(c *Config, block func()) {
				c.OnNodeEvent = func(e sparkplugb.NodeEvent) {
					if e.Kind == sparkplugb.EventRebirthRequested {
						block()
					}
				}
			},
			step: func(t *testing.T, _ *App, tr *mockTransport) {
				tr.deliverHeld(ndataOf("n2"), sessMsg(5, 2000))
			}},
		{name: "Logger in the wait for a session",
			cfg: logOn("no NBIRTH followed"),
			step: func(t *testing.T, _ *App, tr *mockTransport) {
				nbirth(tr)
				tr.deliverToAll(sessTopic(topic.NDATA, ""), sessMsg(200, 2000)) // behind: another session
			}},
		{name: "Logger in the wait for a reorder",
			cfg: func(c *Config, block func()) {
				c.ReorderTimeout = time.Second
				logOn("reorder timeout")(c, block)
			},
			step: func(t *testing.T, _ *App, tr *mockTransport) {
				nbirth(tr)
				tr.deliverToAll(sessTopic(topic.NDATA, ""), sessMsg(5, 2000))
			}},
	}
}

// TestCloseWithBlockedCallback (C11): Close returns while a callback the
// host calls on a goroutine or timer of its own blocks, with that goroutine
// left, counted as abandoned. Once the callback returns, the goroutine ends,
// nothing more is published, and no goroutine of the host remains.
func TestCloseWithBlockedCallback(t *testing.T) {
	for _, site := range closeSites() {
		t.Run(site.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				entered, release := make(chan struct{}), make(chan struct{})
				var once sync.Once
				block := func() {
					first := false
					once.Do(func() { first = true; close(entered) })
					if first {
						<-release
					}
				}
				tr := newMockTransport()
				cfg := testConfig()
				site.cfg(&cfg, block)
				a, err := New(tr, cfg)
				if err != nil {
					t.Fatal(err)
				}
				if err := a.Connect(context.Background()); err != nil {
					t.Fatal(err)
				}
				site.step(t, a, tr)
				<-entered
				synctest.Wait() // the rest of the work, a rebirth request the timer started included, is done

				if err := a.Close(context.Background()); err != nil {
					t.Fatalf("Close: %v", err)
				}
				synctest.Wait()
				if running, _ := a.owned.Abandoned(); running != 1 || a.owned.Len() != 1 {
					t.Fatalf("%d abandoned, %d goroutines left; want the callback's", running, a.owned.Len())
				}
				published := len(tr.getPublished())
				close(release)
				synctest.Wait()
				if running, returned := a.owned.Abandoned(); running != 0 || returned != 1 || a.owned.Len() != 0 {
					t.Errorf("after the callback returned: %d running, %d returned, %d goroutines", running, returned, a.owned.Len())
				}
				if got := len(tr.getPublished()); got != published {
					t.Errorf("%d messages published after Close", got-published)
				}
				if s := a.State(); s != Closed {
					t.Errorf("state %s, want closed", s)
				}
			})
		})
	}
}

// TestCloseContext: Close returns at the end of its context while a
// goroutine of the host is in its own work, and says so.
func TestCloseContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, err := New(newMockTransport(), testConfig())
		if err != nil {
			t.Fatal(err)
		}
		release := make(chan struct{})
		a.owned.Go(func(*routine.Run) { <-release }) // the library's work, held
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := a.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Close: %v, want the deadline", err)
		}
		close(release)
		synctest.Wait()
	})
}
