// SPDX-License-Identifier: MIT

package edge

import (
	"context"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/otfabric/go-sparkplugb/mqtt"
)

// funcLogger calls f with the level and the text of every entry.
type funcLogger struct{ f func(level, msg string) }

func (l funcLogger) Debugf(format string, args ...any) { l.f("debug", fmt.Sprintf(format, args...)) }
func (l funcLogger) Infof(format string, args ...any)  { l.f("info", fmt.Sprintf(format, args...)) }
func (l funcLogger) Warnf(format string, args ...any)  { l.f("warn", fmt.Sprintf(format, args...)) }
func (l funcLogger) Errorf(format string, args ...any) { l.f("error", fmt.Sprintf(format, args...)) }

// unheld reports whether no goroutine holds mu. The tests that use it run
// one goroutine at a time, so false means the caller's goroutine holds it,
// or one that ended without releasing it.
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

// TestLoggerCallsNode (C2): a Logger that calls the node, as one that adds
// the node's state to each entry does, deadlocks nothing: the node logs with
// none of its locks held. An entry written under n.mu blocks in State for
// good, which the bubble reports as a deadlock. (The entries are written by
// the delivery worker since v0.11.0, beside the test's goroutine, which can
// hold n.mu meanwhile: a TryLock here would not tell whose it is.)
func TestLoggerCallsNode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := newMockTransport()
		cfg := testConfig()
		var n *Node
		var mu sync.Mutex
		var seen []string
		cfg.Logger = funcLogger{func(_, msg string) {
			s := n.State() // takes n.mu
			mu.Lock()
			seen = append(seen, msg+" @"+s.String())
			mu.Unlock()
		}}
		var err error
		n, err = New(tr, cfg)
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		if err := n.Connect(ctx); err != nil {
			t.Fatal(err)
		}
		tr.connectOpts.OnConnectionLost(mqtt.ErrConnectionLost) // "transport lost", a transition
		if err := n.Connect(ctx); err != nil {
			t.Fatal(err)
		}
		if err := n.Disconnect(ctx); err != nil {
			t.Fatal(err)
		}
		if err := n.Close(ctx); err != nil {
			t.Fatal(err)
		}
		synctest.Wait() // the worker writes what it has
		mu.Lock()
		defer mu.Unlock()
		joined := strings.Join(seen, "\n")
		for _, want := range []string{"transport lost", "state: online -> disconnected", "state: disconnected -> closed"} {
			if !strings.Contains(joined, want) {
				t.Errorf("no entry %q in\n%s", want, joined)
			}
		}
	})
}

// TestLoggerGoexitLeavesNoLockHeld (C10): a Logger that ends its goroutine
// with runtime.Goexit, as a test logger calling t.FailNow does, leaves no
// lock of the node held: the node answers, its state is the one the
// transition made, and Close completes.
func TestLoggerGoexitLeavesNoLockHeld(t *testing.T) {
	for _, at := range []string{"transport lost", "state: online -> disconnected"} {
		t.Run(at, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				tr := newMockTransport()
				cfg := testConfig()
				var armed sync.Mutex // guards exit and got
				exit := false
				var got []State
				cfg.OnState = func(_, s State) { armed.Lock(); got = append(got, s); armed.Unlock() }
				cfg.Logger = funcLogger{func(_, msg string) {
					armed.Lock()
					fire := exit && strings.HasPrefix(msg, at)
					if fire {
						exit = false
					}
					armed.Unlock()
					if fire {
						runtime.Goexit()
					}
				}}
				n, err := New(tr, cfg)
				if err != nil {
					t.Fatal(err)
				}
				ctx := context.Background()
				if err := n.Connect(ctx); err != nil {
					t.Fatal(err)
				}
				armed.Lock()
				exit = true
				armed.Unlock()
				lost := tr.connectOpts.OnConnectionLost
				done := make(chan struct{})
				go func() { // the transport's goroutine
					defer close(done)
					lost(mqtt.ErrConnectionLost)
				}()
				<-done
				n.settle() // the Logger's entries are the delivery worker's
				if !unheld(&n.mu) {
					t.Fatal("n.mu left held by the goroutine the Logger ended")
				}
				if s := n.State(); s != Disconnected {
					t.Fatalf("state %s, want disconnected", s)
				}
				if err := n.Connect(ctx); err != nil {
					t.Fatalf("Connect after the Logger ended its goroutine: %v", err)
				}
				if err := n.Close(ctx); err != nil {
					t.Fatal(err)
				}
				armed.Lock()
				defer armed.Unlock()
				want := []State{Connecting, Subscribing, Online, Disconnected, Connecting, Subscribing, Online, Disconnected, Closed}
				if !slices.Equal(got, want) {
					t.Errorf("transitions %v, want %v: none lost to the Logger", got, want)
				}
			})
		})
	}
}

// TestBlockedLoggerHoldsNoLock (C1): while the Logger blocks in an entry of
// the connection's loss, the node is not held: its state is read and Close
// completes from other goroutines. The blocked entry's goroutine is the
// delivery worker's (since v0.11.0); it ends once the Logger returns.
func TestBlockedLoggerHoldsNoLock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := newMockTransport()
		cfg := testConfig()
		entered, release := make(chan struct{}), make(chan struct{})
		var once sync.Once
		cfg.Logger = funcLogger{func(_, msg string) {
			if strings.HasPrefix(msg, "transport lost") {
				once.Do(func() { close(entered) })
				<-release
			}
		}}
		n, err := New(tr, cfg)
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		if err := n.Connect(ctx); err != nil {
			t.Fatal(err)
		}
		lost := tr.connectOpts.OnConnectionLost
		done := make(chan struct{})
		go func() {
			defer close(done)
			lost(mqtt.ErrConnectionLost)
		}()
		<-entered
		if !unheld(&n.mu) {
			t.Fatal("n.mu held while the Logger blocks")
		}
		if s := n.State(); s != Disconnected {
			t.Errorf("state %s, want disconnected", s)
		}
		if err := n.Close(ctx); err != nil {
			t.Fatal(err)
		}
		close(release)
		<-done
	})
}
