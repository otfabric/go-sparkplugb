// SPDX-License-Identifier: MIT

package app

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/mqtt"
	"github.com/otfabric/go-sparkplugb/payload"
	"github.com/otfabric/go-sparkplugb/topic"
)

// funcLogger calls f with the text of every entry.
type funcLogger struct{ f func(msg string) }

func (l funcLogger) Debugf(format string, args ...any) { l.f(fmt.Sprintf(format, args...)) }
func (l funcLogger) Infof(format string, args ...any)  { l.f(fmt.Sprintf(format, args...)) }
func (l funcLogger) Warnf(format string, args ...any)  { l.f(fmt.Sprintf(format, args...)) }
func (l funcLogger) Errorf(format string, args ...any) { l.f(fmt.Sprintf(format, args...)) }

// unheld reports whether no goroutine holds mu. Called once the goroutines
// of a synctest bubble are idle (synctest.Wait), false means a lock is held
// by a goroutine that waits in the Logger, or by one that ended.
func unheld(mu interface {
	TryLock() bool
	Unlock()
}) bool {
	if !mu.TryLock() {
		return false
	}
	mu.Unlock()
	return true
}

// loggerSite is an entry the application made with a.mu held before
// policy 1.8: prefix starts it, step makes it.
type loggerSite struct {
	prefix string
	cfg    func(*Config)
	setup  func(t *testing.T, a *Application, tr *mockTransport)
	step   func(t *testing.T, a *Application, tr *mockTransport)
}

func loggerSites() []loggerSite {
	nbirth := func(t *testing.T, a *Application, tr *mockTransport) {
		tr.deliver(sessTopic(topic.NBIRTH, ""), sessMsg(0, 1000, payload.BdSeqMetric(0)))
	}
	return []loggerSite{
		{prefix: "application state: connected -> disconnected", step: func(t *testing.T, a *Application, _ *mockTransport) {
			_ = a.Disconnect(context.Background())
		}},
		{prefix: "transport lost", step: func(t *testing.T, _ *Application, tr *mockTransport) {
			tr.mu.Lock()
			lost := tr.opts.OnConnectionLost
			tr.mu.Unlock()
			lost(mqtt.ErrConnectionLost)
		}},
		{prefix: `"g1/n2": NDATA before its NBIRTH — requesting rebirth`, step: func(t *testing.T, _ *Application, tr *mockTransport) {
			tr.deliver(ndataOf("n2"), sessMsg(5, 2000))
		}},
		{prefix: `"g1/n2": NDATA before its NBIRTH — rebirth not requested`,
			setup: func(t *testing.T, a *Application, _ *mockTransport) {
				a.mu.Lock()
				a.rebirthsInFlight = maxRebirthRequests
				a.mu.Unlock()
			},
			step: func(t *testing.T, a *Application, tr *mockTransport) {
				tr.deliver(ndataOf("n2"), sessMsg(5, 2000))
				a.mu.Lock()
				a.rebirthsInFlight = 0
				a.mu.Unlock()
			}},
		{prefix: `"g1/n1": dropped NDATA, seq 5: published before the NBIRTH`, setup: nbirth,
			step: func(t *testing.T, _ *Application, tr *mockTransport) {
				tr.deliver(sessTopic(topic.NDATA, ""), sessMsg(5, 500))
			}},
		{prefix: `"g1/n1": dropped NDATA, seq 1: in sequence`, cfg: func(c *Config) { c.SessionChecks = sparkplugb.CheckOlderInSequence },
			setup: nbirth,
			step: func(t *testing.T, _ *Application, tr *mockTransport) {
				tr.deliver(sessTopic(topic.NDATA, ""), sessMsg(1, 500))
			}},
		{prefix: `"g1/n2": dropped a held NDATA`,
			setup: func(t *testing.T, _ *Application, tr *mockTransport) {
				tr.deliver(ndataOf("n2"), sizedData(t, maxHeldBytes))
			},
			step: func(t *testing.T, _ *Application, tr *mockTransport) {
				tr.deliver(ndataOf("n3"), sizedData(t, maxHeldBytes))
			}},
		{prefix: `"g1/n1": dropped DDATA, seq 49: in the NBIRTH's millisecond`, cfg: func(c *Config) { c.SessionChecks = sparkplugb.CheckBirthMillisecond },
			setup: func(t *testing.T, _ *Application, tr *mockTransport) {
				tr.deliver(sessTopic(topic.DDATA, "d1"), sessMsg(49, 500, sessInt(t, "v", 1)))
			},
			step: func(t *testing.T, _ *Application, tr *mockTransport) {
				tr.deliver(sessTopic(topic.NBIRTH, ""), sessMsg(0, 500, payload.BdSeqMetric(0)))
			}},
	}
}

// TestLoggerOutsideLocks runs each entry the application made under a.mu
// before policy 1.8 with a Logger that blocks in it (C1), calls the
// application (C2), and ends its goroutine with runtime.Goexit (C10). In
// each case the entry is made, and the application holds none of its locks
// meanwhile or afterwards: its state is read, and Close completes.
func TestLoggerOutsideLocks(t *testing.T) {
	for _, site := range loggerSites() {
		for _, mode := range []string{"block", "reenter", "goexit"} {
			t.Run(mode+"/"+site.prefix, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) { loggerSiteTest(t, site, mode) })
			})
		}
	}
}

func loggerSiteTest(t *testing.T, site loggerSite, mode string) {
	tr := newMockTransport()
	cfg := testConfig()
	if site.cfg != nil {
		site.cfg(&cfg)
	}
	var a *Application
	var mu sync.Mutex
	armed, seen := false, false
	entered, release := make(chan struct{}), make(chan struct{})
	cfg.Logger = funcLogger{func(msg string) {
		mu.Lock()
		hit := armed && strings.HasPrefix(msg, site.prefix)
		if hit {
			armed, seen = false, true
		}
		mu.Unlock()
		if !hit {
			return
		}
		switch mode {
		case "block":
			close(entered)
			<-release
		case "reenter":
			_ = a.State()
			_ = a.Nodes()
		case "goexit":
			runtime.Goexit()
		}
	}}
	var err error
	a, err = New(tr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := a.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if site.setup != nil {
		site.setup(t, a, tr)
	}
	synctest.Wait()
	mu.Lock()
	armed = true
	mu.Unlock()

	done := make(chan struct{})
	go func() {
		defer close(done)
		site.step(t, a, tr)
	}()
	if mode == "block" {
		<-entered
		synctest.Wait()
		if unheld(&a.mu) {
			_ = a.State()
		} else {
			t.Error("the lock of the application is held while the Logger blocks")
		}
		close(release)
	}
	<-done
	synctest.Wait()
	mu.Lock()
	if !seen {
		t.Errorf("no entry %q", site.prefix)
	}
	mu.Unlock()
	if !unheld(&a.mu) {
		t.Fatal("the lock of the application is left held")
	}
	if err := a.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if s := a.State(); s != Closed {
		t.Errorf("state %s, want closed", s)
	}
}
