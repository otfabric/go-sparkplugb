// SPDX-License-Identifier: MIT

package edge

import (
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/payload"
	pb "github.com/otfabric/go-sparkplugb/proto"
)

// TestCommandBytesBound (C5): while a command handler blocks the delivery
// worker, the handlers waiting behind it keep at most
// MaxQueuedNotificationBytes of command payloads: a command beyond that is
// reported CommandDropped and counted, though far fewer than
// MaxQueuedNotifications wait. Before v0.13.0 only their number was
// bounded, and every one of these was kept.
func TestCommandBytesBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered, release := make(chan struct{}), make(chan struct{})
		var calls atomic.Int32
		r := newCmdRig(t, nil, func(c *Config) { c.OnNodeCmd = blockFirst(entered, release, &calls) })
		r.tr.unsettle()
		r.send("", command(t, boolMetric("x", true)))
		<-entered
		pad, err := payload.NewMetric("pad", pb.DataType_String, strings.Repeat("x", 256<<10))
		if err != nil {
			t.Fatal(err)
		}
		big := command(t, boolMetric("x", true), pad)
		const sent = 100
		for range sent {
			r.send("", big)
		}
		kept := sparkplugb.MaxQueuedNotificationBytes / len(big)
		if got := r.n.DeliveryStats().NotificationsDropped; got != uint64(sent-kept) {
			t.Errorf("NotificationsDropped %d, want %d", got, sent-kept)
		}
		close(release)
		synctest.Wait()
		_, reports, _ := r.snapshot()
		dropped := 0
		for _, rep := range reports {
			if rep.Outcome == CommandDropped {
				dropped++
			}
		}
		if dropped != sent-kept {
			t.Errorf("%d reported dropped, want %d", dropped, sent-kept)
		}
	})
}
