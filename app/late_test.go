// SPDX-License-Identifier: MIT

package app

import (
	"context"
	"sync"
	"testing"

	"github.com/otfabric/go-sparkplugb/mqtt"
	"github.com/otfabric/go-sparkplugb/payload"
	pb "github.com/otfabric/go-sparkplugb/proto"
	"github.com/otfabric/go-sparkplugb/topic"
)

// TestApplicationDropsMessagesAfterSessionEnd (C7): a message the transport
// delivers once its connection has ended, by Disconnect, Close or its loss,
// as Paho does with those it queued behind a slow callback, is dropped and
// counted. It changes no state and reaches no callback.
func TestApplicationDropsMessagesAfterSessionEnd(t *testing.T) {
	for _, end := range []string{"Close", "Disconnect", "lost"} {
		t.Run(end, func(t *testing.T) {
			tr := newMockTransport()
			cfg := testConfig()
			var mu sync.Mutex
			var calls []string
			record := func(s string) { mu.Lock(); calls = append(calls, s); mu.Unlock() }
			cfg.OnNodeBirth = func(_, _ string, _ []*pb.Payload_Metric) { record("OnNodeBirth") }
			cfg.OnNodeData = func(_, _ string, _ []*pb.Payload_Metric) { record("OnNodeData") }
			rm := &recMetrics{}
			cfg.Metrics = rm
			a, err := New(tr, cfg)
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			if err := a.Connect(ctx); err != nil {
				t.Fatal(err)
			}
			defer a.Close(ctx)
			switch end {
			case "Close":
				err = a.Close(ctx)
			case "Disconnect":
				err = a.Disconnect(ctx)
			case "lost":
				tr.opts.OnConnectionLost(mqtt.ErrConnectionLost)
			}
			if err != nil {
				t.Fatal(err)
			}
			// The handler of the connection that ended, as the transport
			// still has it.
			tr.deliver(nodeTopic(topic.NBIRTH, "n1"), sessMsg(0, 1000, payload.BdSeqMetric(0)))
			tr.deliver(nodeTopic(topic.NDATA, "n1"), sessMsg(1, 1001))

			mu.Lock()
			defer mu.Unlock()
			if len(calls) != 0 {
				t.Errorf("callbacks %v after the session ended", calls)
			}
			if ns := a.GetNode("g1", "n1"); ns != nil {
				t.Errorf("node %+v applied after the session ended", ns)
			}
			rm.mu.Lock()
			if len(rm.messages) != 0 {
				t.Errorf("Metrics.OnMessage %v after the session ended", rm.messages)
			}
			rm.mu.Unlock()
			if n := a.lateDropped.Load(); n != 2 {
				t.Errorf("%d messages counted as dropped, want 2", n)
			}
		})
	}
}

// TestApplicationUnheldOutOfSequenceNotApplied: a message out of sequence that is
// too large to hold for reordering is not applied, whatever its type: the
// runtime releases its lock and requests a rebirth.
func TestApplicationUnheldOutOfSequenceNotApplied(t *testing.T) {
	for _, mt := range []topic.MessageType{topic.NDATA, topic.DBIRTH, topic.DDATA, topic.DDEATH} {
		t.Run(mt.String(), func(t *testing.T) {
			tr := newMockTransport()
			cfg := testConfig()
			var mu sync.Mutex
			var calls []string
			record := func(s string) { mu.Lock(); calls = append(calls, s); mu.Unlock() }
			cfg.OnNodeData = func(_, _ string, _ []*pb.Payload_Metric) { record("OnNodeData") }
			cfg.OnDeviceBirth = func(_, _, _ string, _ []*pb.Payload_Metric) { record("OnDeviceBirth") }
			cfg.OnDeviceData = func(_, _, _ string, _ []*pb.Payload_Metric) { record("OnDeviceData") }
			cfg.OnDeviceDeath = func(_, _, _ string) { record("OnDeviceDeath") }
			a, err := New(tr, cfg)
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			if err := a.Connect(ctx); err != nil {
				t.Fatal(err)
			}
			defer a.Close(ctx)
			tr.deliver(sessTopic(topic.NBIRTH, ""), sessMsg(0, 1000, payload.BdSeqMetric(0)))
			dev := ""
			if mt != topic.NDATA {
				dev = "d1"
			}
			tr.deliver(sessTopic(mt, dev), bytesData(t, 5, 2000, maxHeldBytes))

			mu.Lock()
			defer mu.Unlock()
			if len(calls) != 0 {
				t.Errorf("callbacks %v for a message out of sequence", calls)
			}
			if ns := a.GetNode("g1", "n1"); ns.LastSeq != 0 || len(ns.Devices) != 0 {
				t.Errorf("node %+v: the message was applied", ns)
			}
			if heldOf(a, "n1") != 0 {
				t.Error("the message was held")
			}
		})
	}
}
