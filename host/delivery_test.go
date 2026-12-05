// SPDX-License-Identifier: MIT

package host

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/payload"
	pb "github.com/otfabric/go-sparkplugb/proto"
	"github.com/otfabric/go-sparkplugb/topic"
)

// TestBlockedCallbackHoldsNoMessage (C1): while OnNodeData blocks, the
// transport's goroutine goes on: the next messages are applied, and their
// callbacks wait for the worker.
func TestBlockedCallbackHoldsNoMessage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered, release := make(chan struct{}), make(chan struct{})
		var once sync.Once
		var calls atomic.Int32
		tr := newMockTransport()
		tr.unsettle() // OnNodeData blocks the delivery worker
		cfg := testConfig()
		cfg.OnNodeData = func(string, string, []*pb.Payload_Metric) {
			calls.Add(1)
			once.Do(func() { close(entered); <-release })
		}
		a, err := New(tr, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer a.Close(context.Background())
		if err := a.Connect(context.Background()); err != nil {
			t.Fatal(err)
		}
		tr.deliverToAll(nodeMsgTopic(topic.NBIRTH, "n1", ""), sessMsg(0, 100, payload.BdSeqMetric(1), sessInt(t, "x", 0)))
		tr.deliverToAll(nodeMsgTopic(topic.NDATA, "n1", ""), sessMsg(1, 101, sessInt(t, "x", 1)))
		<-entered
		for seq := uint64(2); seq < 10; seq++ {
			tr.deliverToAll(nodeMsgTopic(topic.NDATA, "n1", ""), sessMsg(seq, 100+seq, sessInt(t, "x", int32(seq))))
		}
		if ns := a.GetNode("g1", "n1"); ns == nil || ns.LastSeq != 9 {
			t.Errorf("node %+v, want the messages applied while the callback blocks", ns)
		}
		if a.State() != Connected || calls.Load() != 1 {
			t.Errorf("state %s, %d calls", a.State(), calls.Load())
		}
		close(release)
		synctest.Wait()
		if calls.Load() != 9 {
			t.Errorf("%d calls once it returned, want 9", calls.Load())
		}
	})
}

// TestDeliveryOverflowAsksRebirth (C5): once MaxQueuedNotifications
// callbacks wait, the next is not called, counted, and the edge node is
// asked for a rebirth (RebirthDeliveryOverflow), whose NBIRTH gives the
// application its state again.
func TestDeliveryOverflowAsksRebirth(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered, release := make(chan struct{}), make(chan struct{})
		var once sync.Once
		var calls atomic.Int32
		var mu sync.Mutex
		var reasons []sparkplugb.RebirthReason
		tr := newMockTransport()
		tr.unsettle()
		cfg := testConfig()
		cfg.OnNodeData = func(string, string, []*pb.Payload_Metric) {
			calls.Add(1)
			once.Do(func() { close(entered); <-release })
		}
		cfg.OnNodeEvent = func(e sparkplugb.NodeEvent) {
			if e.Kind == sparkplugb.EventRebirthRequested {
				mu.Lock()
				reasons = append(reasons, e.Reason)
				mu.Unlock()
			}
		}
		a, err := New(tr, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer a.Close(context.Background())
		if err := a.Connect(context.Background()); err != nil {
			t.Fatal(err)
		}
		tr.deliverToAll(nodeMsgTopic(topic.NBIRTH, "n1", ""), sessMsg(0, 100, payload.BdSeqMetric(1)))
		tr.deliverToAll(nodeMsgTopic(topic.NDATA, "n1", ""), sessMsg(1, 101))
		<-entered
		const extra = 3
		for i := range sparkplugb.MaxQueuedNotifications + extra {
			seq := uint64(2+i) % 256
			tr.deliverToAll(nodeMsgTopic(topic.NDATA, "n1", ""), sessMsg(seq, 102))
		}
		synctest.Wait()
		if got := a.DeliveryStats().NotificationsDropped; got != extra {
			t.Errorf("NotificationsDropped %d, want %d", got, extra)
		}
		if ncmds(tr) != 1 {
			t.Errorf("%d rebirth requests, want 1", ncmds(tr))
		}
		close(release)
		synctest.Wait()
		if got := calls.Load(); got != 1+sparkplugb.MaxQueuedNotifications {
			t.Errorf("%d calls, want %d", got, 1+sparkplugb.MaxQueuedNotifications)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(reasons) != 1 || reasons[0] != sparkplugb.RebirthDeliveryOverflow {
			t.Errorf("rebirth requests %v, want one for the overflow", reasons)
		}
	})
}

// TestDecisionDeadline (C6, C8, SPB-7): a decision that does not return
// within DecisionTimeout has refused, and the transport's goroutine waited
// that long only; while MaxAbandonedDecisions of them run, over the
// connections, the next is refused unasked at once (ErrDecisionBusy); once
// they return, decisions are asked again.
func TestDecisionDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var asked atomic.Int32
		var block atomic.Bool
		block.Store(true)
		r := newNodeRig(t, func(ctx context.Context, _ sparkplugb.NodeRequest) error {
			asked.Add(1)
			if block.Load() {
				<-release
			}
			return nil
		}, func(c *Config) { c.DecisionTimeout = time.Second })
		for i := range sparkplugb.MaxAbandonedDecisions {
			if i == 2 { // the budget holds across connections
				_ = r.a.Disconnect(context.Background())
				if err := r.a.Connect(context.Background()); err != nil {
					t.Fatal(err)
				}
			}
			start := time.Now()
			r.tr.deliverToAll(nodeMsgTopic(topic.NBIRTH, "n1", ""), sessMsg(0, 100, payload.BdSeqMetric(1)))
			if d := time.Since(start); d != time.Second {
				t.Errorf("decision %d: the transport's goroutine waited %v, want the DecisionTimeout", i, d)
			}
		}
		start := time.Now()
		r.tr.deliverToAll(nodeMsgTopic(topic.NBIRTH, "n1", ""), sessMsg(0, 100, payload.BdSeqMetric(1)))
		if d := time.Since(start); d != 0 || asked.Load() != sparkplugb.MaxAbandonedDecisions {
			t.Errorf("over the budget: waited %v, %d asked", d, asked.Load())
		}
		var ended, busy int
		_, _, events := r.snapshot()
		for _, e := range events {
			switch {
			case e.Kind == sparkplugb.EventNodeDecisionEnded && errors.Is(e.Err, sparkplugb.ErrDecisionEnded) && errors.Is(e.Err, context.DeadlineExceeded):
				ended++
			case e.Kind == sparkplugb.EventNodeDecisionFailed && errors.Is(e.Err, sparkplugb.ErrDecisionBusy):
				busy++
			}
		}
		if ended != sparkplugb.MaxAbandonedDecisions || busy != 1 {
			t.Errorf("%d ended at the deadline, %d not asked; events %v", ended, busy, r.kinds())
		}
		s := r.a.DeliveryStats()
		if s.DecisionsAbandoned != sparkplugb.MaxAbandonedDecisions || s.DecisionsRunning != sparkplugb.MaxAbandonedDecisions || s.DecisionsNotAsked != 1 {
			t.Errorf("DeliveryStats %+v", s)
		}
		block.Store(false)
		close(release)
		synctest.Wait()
		r.tr.deliverToAll(nodeMsgTopic(topic.NBIRTH, "n1", ""), sessMsg(0, 100, payload.BdSeqMetric(1)))
		if r.a.GetNode("g1", "n1") == nil || r.a.DeliveryStats().DecisionsRunning != 0 {
			t.Errorf("once the abandoned returned: node %v, stats %+v", r.a.GetNode("g1", "n1"), r.a.DeliveryStats())
		}
	})
}

// TestSessionChecksForDeadline: SessionChecksFor that does not return
// within DecisionTimeout gives the default checks; the message is applied.
func TestSessionChecksForDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		tr := newMockTransport()
		cfg := testConfig()
		cfg.DecisionTimeout = time.Second
		cfg.SessionChecksFor = func(string, string) sparkplugb.SessionChecks {
			<-release
			return 0
		}
		a, err := New(tr, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer a.Close(context.Background())
		if err := a.Connect(context.Background()); err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		tr.deliverToAll(nodeMsgTopic(topic.NBIRTH, "n1", ""), sessMsg(0, 100, payload.BdSeqMetric(1)))
		if d := time.Since(start); d != time.Second || a.GetNode("g1", "n1") == nil {
			t.Errorf("waited %v, node %v", d, a.GetNode("g1", "n1"))
		}
		close(release)
		synctest.Wait()
	})
}

// TestCloseWithBlockedDelivery (C11): Close returns while a callback blocks
// the delivery worker; the callbacks queued behind it are dropped and
// counted, and the blocked one is counted as abandoned until it returns.
func TestCloseWithBlockedDelivery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered, release := make(chan struct{}), make(chan struct{})
		var once sync.Once
		tr := newMockTransport()
		tr.unsettle()
		cfg := testConfig()
		cfg.OnNodeData = func(string, string, []*pb.Payload_Metric) { once.Do(func() { close(entered); <-release }) }
		a, err := New(tr, cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := a.Connect(context.Background()); err != nil {
			t.Fatal(err)
		}
		tr.deliverToAll(nodeMsgTopic(topic.NBIRTH, "n1", ""), sessMsg(0, 100, payload.BdSeqMetric(1)))
		tr.deliverToAll(nodeMsgTopic(topic.NDATA, "n1", ""), sessMsg(1, 101))
		<-entered
		tr.deliverToAll(nodeMsgTopic(topic.NDATA, "n1", ""), sessMsg(2, 102))
		if err := a.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
		if running, _ := a.owned.Abandoned(); running != 1 || a.DeliveryStats().NotificationsDropped != 1 {
			t.Errorf("%d abandoned, stats %+v; want the blocked callback, and the one behind it dropped", running, a.DeliveryStats())
		}
		close(release)
		synctest.Wait()
		if a.owned.Len() != 0 {
			t.Errorf("%d goroutines left", a.owned.Len())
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
		r := newNodeRig(t, func(context.Context, sparkplugb.NodeRequest) error { return errors.New("no") }, func(c *Config) { c.Logger = l })
		r.tr.unsettle()
		refuse := func(seq int) { // each refusal logs an entry
			r.tr.deliverToAll(nodeMsgTopic(topic.NDATA, "n1", ""), sessMsg(uint64(seq%256), 100))
		}
		refuse(0)
		<-l.entered
		if got := r.a.DeliveryStats().LogEntriesDropped; got != 0 {
			t.Errorf("LogEntriesDropped %d before the queue was full", got)
		}
		for i := range sparkplugb.MaxQueuedLogEntries + 1 {
			refuse(i + 1)
		}
		synctest.Wait() // the lane has decided what it holds
		if got := r.a.DeliveryStats().LogEntriesDropped; got == 0 {
			t.Error("LogEntriesDropped 0 once more entries were made than the queue holds")
		}
		close(l.release)
		synctest.Wait()
	})
}
