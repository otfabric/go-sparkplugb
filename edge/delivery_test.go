// SPDX-License-Identifier: MIT

package edge

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	pb "github.com/otfabric/go-sparkplugb/proto"
)

// blockFirst returns a command handler that blocks its first call until
// release is closed, closing entered as it does, and counts its calls.
func blockFirst(entered, release chan struct{}, calls *atomic.Int32) CommandHandler {
	var once sync.Once
	return func(string, []*pb.Payload_Metric) {
		calls.Add(1)
		once.Do(func() { close(entered); <-release })
	}
}

// TestBlockedHandlerHoldsNoCommand (C1): while OnNodeCmd blocks, the
// transport's goroutine goes on: the next command is decided and its rebirth
// made, and its handler waits for the worker.
func TestBlockedHandlerHoldsNoCommand(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered, release := make(chan struct{}), make(chan struct{})
		var calls atomic.Int32
		r := newCmdRig(t, func(context.Context, Command) error { return nil }, func(c *Config) {
			c.OnNodeCmd = blockFirst(entered, release, &calls)
		})
		r.tr.unsettle()
		births := r.births()
		r.send("", command(t, boolMetric("x", true)))
		<-entered
		r.send("", command(t, boolMetric("Node Control/Rebirth", true), boolMetric("y", true)))
		time.Sleep(10 * time.Millisecond) // the rebirth stamps its NBIRTH after the last message
		synctest.Wait()
		if _, _, decisions := r.snapshot(); len(decisions) != 2 || r.births() == births {
			t.Errorf("%d decisions, %d births (were %d): the second command waited for the handler", len(decisions), r.births(), births)
		}
		if r.n.State() != Online || calls.Load() != 1 {
			t.Errorf("state %s, %d calls", r.n.State(), calls.Load())
		}
		close(release)
		synctest.Wait()
		if _, reports, _ := r.snapshot(); calls.Load() != 2 || len(reports) != 2 || reports[0].ID != 1 {
			t.Errorf("%d calls, reports %+v", calls.Load(), reports)
		}
	})
}

// TestCommandDropped (C5): once MaxQueuedNotifications handlers wait, the
// next command is not handed to its handler: it is reported CommandDropped,
// in order, and counted.
func TestCommandDropped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered, release := make(chan struct{}), make(chan struct{})
		var calls atomic.Int32
		first := blockFirst(entered, release, &calls)
		r := newCmdRig(t, nil, func(c *Config) {
			c.OnNodeCmd = func(device string, ms []*pb.Payload_Metric) {
				first(device, ms)
				// The fake clock moves once every goroutine waits: each report is
				// delivered before the next handler returns. The burst is
				// TestCommandReportBurst.
				time.Sleep(time.Nanosecond)
			}
		})
		r.tr.unsettle()
		r.send("", command(t, boolMetric("x", true)))
		<-entered
		const extra = 3
		for range sparkplugb.MaxQueuedNotifications + extra {
			r.send("", command(t, boolMetric("x", true)))
		}
		if got := r.n.DeliveryStats().NotificationsDropped; got != extra {
			t.Errorf("NotificationsDropped %d, want %d", got, extra)
		}
		close(release)
		time.Sleep(time.Second) // the handlers' sleeps, on the fake clock
		synctest.Wait()
		_, reports, _ := r.snapshot()
		var handled, dropped int
		for _, rep := range reports {
			switch rep.Outcome {
			case CommandHandled:
				handled++
			case CommandDropped:
				dropped++
				if rep.Err != nil || rep.Outcome.String() != "dropped" {
					t.Errorf("report %+v", rep)
				}
			}
		}
		if handled != 1+sparkplugb.MaxQueuedNotifications || dropped != extra || int(calls.Load()) != handled {
			t.Errorf("%d handled, %d dropped, %d calls", handled, dropped, calls.Load())
		}
		if got := r.n.DeliveryStats().SecurityEventsDropped; got != 0 {
			t.Errorf("SecurityEventsDropped %d, want 0", got)
		}
	})
}

// TestCommandReportBurst: handlers that return faster than their reports are
// delivered can fill the queue of the facts. Every command is then either
// reported or counted in SecurityEventsDropped, and none is handled twice.
func TestCommandReportBurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered, release := make(chan struct{}), make(chan struct{})
		var calls atomic.Int32
		r := newCmdRig(t, nil, func(c *Config) { c.OnNodeCmd = blockFirst(entered, release, &calls) })
		r.tr.unsettle()
		r.send("", command(t, boolMetric("x", true)))
		<-entered
		const extra = 3
		for range sparkplugb.MaxQueuedNotifications + extra {
			r.send("", command(t, boolMetric("x", true)))
		}
		close(release)
		synctest.Wait()
		_, reports, _ := r.snapshot()
		st := r.n.DeliveryStats()
		const sent = 1 + sparkplugb.MaxQueuedNotifications + extra
		if got := uint64(len(reports)) + st.SecurityEventsDropped; got != sent {
			t.Errorf("%d reports, %d counted, want %d together", len(reports), st.SecurityEventsDropped, sent)
		}
		if calls.Load() != 1+sparkplugb.MaxQueuedNotifications || st.NotificationsDropped != extra {
			t.Errorf("%d calls, NotificationsDropped %d", calls.Load(), st.NotificationsDropped)
		}
	})
}

// TestCommandDecisionDeadline (C6, C8, SPB-7): an AuthorizeCommand that does
// not return within DecisionTimeout has refused (CommandDecisionEnded), and
// the transport's goroutine waited that long only; while
// MaxAbandonedDecisions of them run, over the connections, the next command
// is refused unasked at once (CommandDecisionFailed, ErrDecisionBusy).
func TestCommandDecisionDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var asked atomic.Int32
		r := newCmdRig(t, func(context.Context, Command) error {
			asked.Add(1)
			<-release
			return nil
		}, func(c *Config) { c.DecisionTimeout = time.Second })
		for i := range sparkplugb.MaxAbandonedDecisions {
			if i == 2 { // the budget holds across connections
				_ = r.n.Disconnect(context.Background())
				if err := r.n.Connect(context.Background()); err != nil {
					t.Fatal(err)
				}
			}
			start := time.Now()
			r.send("", command(t, boolMetric("x", true)))
			if d := time.Since(start); d != time.Second {
				t.Errorf("decision %d: the transport's goroutine waited %v", i, d)
			}
		}
		start := time.Now()
		r.send("", command(t, boolMetric("x", true)))
		if d := time.Since(start); d != 0 || asked.Load() != sparkplugb.MaxAbandonedDecisions {
			t.Errorf("over the budget: waited %v, %d asked", d, asked.Load())
		}
		handled, reports, _ := r.snapshot()
		if len(handled) != 0 || len(reports) != sparkplugb.MaxAbandonedDecisions+1 {
			t.Fatalf("handled %q, reports %+v", handled, reports)
		}
		for _, rep := range reports[:sparkplugb.MaxAbandonedDecisions] {
			if rep.Outcome != CommandDecisionEnded || !errors.Is(rep.Err, sparkplugb.ErrDecisionEnded) || !errors.Is(rep.Err, context.DeadlineExceeded) {
				t.Errorf("report %+v", rep)
			}
		}
		if rep := reports[sparkplugb.MaxAbandonedDecisions]; rep.Outcome != CommandDecisionFailed || !errors.Is(rep.Err, sparkplugb.ErrDecisionBusy) {
			t.Errorf("report over the budget %+v", rep)
		}
		s := r.n.DeliveryStats()
		if s.DecisionsAbandoned != sparkplugb.MaxAbandonedDecisions || s.DecisionsRunning != sparkplugb.MaxAbandonedDecisions || s.DecisionsNotAsked != 1 {
			t.Errorf("DeliveryStats %+v", s)
		}
		close(release)
		synctest.Wait()
		if s := r.n.DeliveryStats(); s.DecisionsRunning != 0 {
			t.Errorf("once they returned: %+v", s)
		}
	})
}

// TestCloseWithBlockedHandler (C11): Close returns while a command handler
// blocks the delivery worker; the handlers queued behind it are dropped and
// counted, the blocked one counted as abandoned until it returns, and its
// report is still delivered once it does.
func TestCloseWithBlockedHandler(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered, release := make(chan struct{}), make(chan struct{})
		var calls atomic.Int32
		r := newCmdRig(t, nil, func(c *Config) { c.OnNodeCmd = blockFirst(entered, release, &calls) })
		r.tr.unsettle()
		r.send("", command(t, boolMetric("x", true)))
		<-entered
		r.send("", command(t, boolMetric("x", true)))
		if err := r.n.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
		if running, _ := r.n.owned.Abandoned(); running != 1 || r.n.DeliveryStats().NotificationsDropped != 1 {
			t.Errorf("%d abandoned, stats %+v", running, r.n.DeliveryStats())
		}
		close(release)
		synctest.Wait()
		if _, reports, _ := r.snapshot(); calls.Load() != 1 || len(reports) != 1 || reports[0].Outcome != CommandHandled {
			t.Errorf("%d calls, reports %+v", calls.Load(), reports)
		}
		if r.n.owned.Len() != 0 {
			t.Errorf("%d goroutines left", r.n.owned.Len())
		}
	})
}

// blockingLogger is a sparkplugb.Logger whose first entry blocks until
// release is closed, closing entered as it does.
type blockingLogger struct {
	once             *sync.Once
	entered, release chan struct{}
}

func (l blockingLogger) entry() { l.once.Do(func() { close(l.entered); <-l.release }) }

func (l blockingLogger) Debugf(string, ...any) { l.entry() }
func (l blockingLogger) Infof(string, ...any)  { l.entry() }
func (l blockingLogger) Warnf(string, ...any)  { l.entry() }
func (l blockingLogger) Errorf(string, ...any) { l.entry() }

// TestLogEntriesDropped (C5): while the Logger blocks, its entries wait up
// to MaxQueuedLogEntries; those beyond are dropped and counted.
func TestLogEntriesDropped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := blockingLogger{&sync.Once{}, make(chan struct{}), make(chan struct{})}
		r := newCmdRig(t, func(context.Context, Command) error { return errors.New("no") }, func(c *Config) { c.Logger = l })
		r.tr.unsettle()
		r.send("", command(t, boolMetric("x", true))) // each refusal logs an entry
		<-l.entered
		if got := r.n.DeliveryStats().LogEntriesDropped; got != 0 {
			t.Errorf("LogEntriesDropped %d before the queue was full", got)
		}
		for range sparkplugb.MaxQueuedLogEntries + 1 {
			r.send("", command(t, boolMetric("x", true)))
		}
		synctest.Wait() // the command lane refused them
		if got := r.n.DeliveryStats().LogEntriesDropped; got == 0 {
			t.Error("LogEntriesDropped 0 once more entries were made than the queue holds")
		}
		close(l.release)
		synctest.Wait()
	})
}
