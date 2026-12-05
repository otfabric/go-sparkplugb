// SPDX-License-Identifier: MIT

package mqtt5

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/app"
	"github.com/otfabric/go-sparkplugb/edge"
	"github.com/otfabric/go-sparkplugb/host"
	"github.com/otfabric/go-sparkplugb/mqtt"
)

// heldLogger is a Logger whose Infof waits until release is closed, and
// records what it wrote.
type heldLogger struct {
	sparkplugb.Logger
	entered chan string // receives each line as Infof starts, when there is room
	release chan struct{}

	mu      sync.Mutex
	written []string
}

func newHeldLogger() *heldLogger {
	return &heldLogger{Logger: sparkplugb.NopLogger(), entered: make(chan string, 1), release: make(chan struct{})}
}

func (l *heldLogger) Infof(format string, args ...any) {
	line := fmt.Sprintf(format, args...)
	select {
	case l.entered <- line:
	default:
	}
	<-l.release
	l.mu.Lock()
	l.written = append(l.written, line)
	l.mu.Unlock()
}

func (l *heldLogger) lines() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.written)
}

// TestConnectionLostDoesNotWaitForTheLogger (C1, C8): a Logger that blocks
// holds no report of the end of a connection: OnConnectionLost is called,
// and the entry is written once the Logger returns. Before mqtt5/v0.4.0 the
// entry was written first, on the goroutine that reports the end, which
// waited for it.
func TestConnectionLostDoesNotWaitForTheLogger(t *testing.T) {
	b := startFakeBroker(t)
	l := newHeldLogger()
	var once sync.Once
	unblock := func() { once.Do(func() { close(l.release) }) }
	defer unblock()
	var lost lostLog
	tr := &Transport{Logger: l}
	connect(t, tr, opts(b, "c", &lost))
	_ = b.waitClient(t).c.Close()
	waitUntil(t, "OnConnectionLost while the Logger blocks", func() bool { return len(lost.get()) == 1 })
	if err := lost.get()[0]; !errors.Is(err, mqtt.ErrConnectionLost) {
		t.Errorf("lost: %v", err)
	}
	unblock()
	waitUntil(t, "the entry", func() bool { return len(l.lines()) == 1 })
	if line := l.lines()[0]; line != "mqtt5: connection lost: "+lost.get()[0].Error() {
		t.Errorf("logged %q", line)
	}
}

// TestRuntimesLearnOfTheEndWhileTheLoggerBlocks (C1, C8): an edge node, a
// host application and an application over the transport learn that their
// connection ended while the transport's Logger blocks: each goes through
// Disconnected. Before mqtt5/v0.4.0 none did until the Logger returned.
func TestRuntimesLearnOfTheEndWhileTheLoggerBlocks(t *testing.T) {
	type runtimeUnderTest struct {
		connect func(context.Context) error
		close   func(context.Context) error
	}
	cases := []struct {
		name string
		make func(tr *Transport, url string, disconnected func()) (runtimeUnderTest, error)
	}{
		{"edge", func(tr *Transport, url string, disconnected func()) (runtimeUnderTest, error) {
			n, err := edge.New(tr, edge.Config{
				GroupID: "g", EdgeNodeID: "e", BrokerURL: url, ClientID: "e",
				Logger:      sparkplugb.NopLogger(),
				RetryPolicy: sparkplugb.NoRetry(),
				OnState: func(_, s edge.State) {
					if s == edge.Disconnected {
						disconnected()
					}
				},
			})
			if err != nil {
				return runtimeUnderTest{}, err
			}
			return runtimeUnderTest{n.Connect, n.Close}, nil
		}},
		{"host", func(tr *Transport, url string, disconnected func()) (runtimeUnderTest, error) {
			h, err := host.New(tr, host.Config{
				HostID: "h", BrokerURL: url, ClientID: "h",
				Logger: sparkplugb.NopLogger(),
				OnState: func(_, s host.State) {
					if s == host.Disconnected {
						disconnected()
					}
				},
			})
			if err != nil {
				return runtimeUnderTest{}, err
			}
			return runtimeUnderTest{h.Connect, h.Close}, nil
		}},
		{"app", func(tr *Transport, url string, disconnected func()) (runtimeUnderTest, error) {
			a, err := app.New(tr, app.Config{
				BrokerURL: url, ClientID: "a",
				Logger: sparkplugb.NopLogger(),
				OnState: func(_, s app.State) {
					if s == app.Disconnected {
						disconnected()
					}
				},
			})
			if err != nil {
				return runtimeUnderTest{}, err
			}
			return runtimeUnderTest{a.Connect, a.Close}, nil
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := startFakeBroker(t)
			l := newHeldLogger()
			var once sync.Once
			unblock := func() { once.Do(func() { close(l.release) }) }
			defer unblock()
			ended := make(chan struct{})
			var endOnce sync.Once
			rt, err := tc.make(&Transport{Logger: l}, b.url(), func() { endOnce.Do(func() { close(ended) }) })
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if err := rt.connect(ctx); err != nil {
				t.Fatal(err)
			}
			_ = b.waitClient(t).c.Close()
			select {
			case <-ended:
			case <-time.After(10 * time.Second):
				t.Fatal("the runtime did not learn that its connection ended while the transport's Logger blocks")
			}
			if line := <-l.entered; line == "" {
				t.Error("no entry for the Logger")
			}
			unblock()
			if err := rt.close(ctx); err != nil {
				t.Errorf("Close: %v", err)
			}
		})
	}
}
