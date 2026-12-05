// SPDX-License-Identifier: MIT

package host

import (
	"context"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/payload"
	pb "github.com/otfabric/go-sparkplugb/proto"
	"github.com/otfabric/go-sparkplugb/topic"
)

// largeMetric is a metric of n bytes, to make large payloads.
func largeMetric(t *testing.T, n int) *pb.Payload_Metric {
	t.Helper()
	m, err := payload.NewMetric("pad", pb.DataType_String, strings.Repeat("x", n))
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// TestDeliveryBytesBound (C5): while a callback blocks the delivery worker,
// the callbacks waiting behind it keep at most MaxQueuedNotificationBytes of
// message payloads: a message beyond that is not delivered, counted, and its
// edge node asked for a rebirth, though far fewer than
// MaxQueuedNotifications wait. Before v0.13.0 only their number was
// bounded, and every one of these was kept.
func TestDeliveryBytesBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered, release := make(chan struct{}), make(chan struct{})
		var once sync.Once
		tr := newMockTransport()
		tr.unsettle()
		cfg := testConfig()
		cfg.OnNodeData = func(string, string, []*pb.Payload_Metric) {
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
		tr.deliverToAll(nodeMsgTopic(topic.NBIRTH, "n1", ""), sessMsg(0, 100, payload.BdSeqMetric(1)))
		tr.deliverToAll(nodeMsgTopic(topic.NDATA, "n1", ""), sessMsg(1, 101))
		<-entered
		const sent = 100
		big := largeMetric(t, 256<<10)
		size := len(sessMsg(2, 102, big))
		for i := range sent {
			tr.deliverToAll(nodeMsgTopic(topic.NDATA, "n1", ""), sessMsg(uint64(2+i)%256, 102, big))
		}
		synctest.Wait()
		kept := sparkplugb.MaxQueuedNotificationBytes / size
		if got := a.DeliveryStats().NotificationsDropped; got != uint64(sent-kept) {
			t.Errorf("NotificationsDropped %d, want %d (%d of %d bytes kept)", got, sent-kept, kept, size)
		}
		if ncmds(tr) != 1 {
			t.Errorf("%d rebirth requests, want 1", ncmds(tr))
		}
		close(release)
	})
}
