// SPDX-License-Identifier: MIT

package edge

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/internal/fake"
	pb "github.com/otfabric/go-sparkplugb/proto"
)

// TestDisconnectBoundsItsWaitForAPublish (C11): Disconnect waits for a
// publish on its way to a transport that does not return when its context
// ends at most MaxTransportWait, or until its own ctx ends, then ends the
// session without it, counted. Before v0.13.0 it waited for the publish
// without bound.
func TestDisconnectBoundsItsWaitForAPublish(t *testing.T) {
	for _, tc := range []struct {
		name string
		ctx  time.Duration // Disconnect's deadline; 0 for none
		want time.Duration
	}{
		{"bound", 0, sparkplugb.MaxTransportWait},
		{"ctx", time.Second, time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				tr := &fake.Transport{}
				n := genNode(t, tr, func(c *Config) { c.Logger = sparkplugb.NopLogger() })
				defer n.Close(context.Background())
				g := tr.StallPublish(fake.Topic("/NDATA/"))
				published := async(func() error {
					return n.PublishNodeData(context.Background(), []*pb.Payload_Metric{intMetric(t, "x", 1)})
				})
				<-g.Arrived
				ctx := context.Background()
				if tc.ctx > 0 {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, tc.ctx)
					defer cancel()
				}
				start := time.Now()
				if err := n.Disconnect(ctx); err != nil && tc.ctx == 0 {
					t.Fatal(err)
				}
				if d := time.Since(start); d != tc.want {
					t.Errorf("Disconnect returned after %v, want %v", d, tc.want)
				}
				if s := n.State(); s != Disconnected {
					t.Errorf("state %s", s)
				}
				if got := n.DeliveryStats().TransportWaitsAbandoned; got != 1 {
					t.Errorf("TransportWaitsAbandoned %d, want 1", got)
				}
				g.Open()
				<-published
			})
		})
	}
}

// TestPublishWaitsForTheSequenceWithinItsContext (C11): a publish that waits
// for another one, held by a transport that does not return, gives up when
// its ctx ends, or with Close (ErrClosed); Close returns. Before v0.13.0
// each waited without bound.
func TestPublishWaitsForTheSequenceWithinItsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &fake.Transport{}
		n := genNode(t, tr, func(c *Config) { c.Logger = sparkplugb.NopLogger() })
		g := tr.StallPublish(fake.Topic("/NDATA/"))
		data := []*pb.Payload_Metric{intMetric(t, "x", 1)}
		first := async(func() error { return n.PublishNodeData(context.Background(), data) })
		<-g.Arrived
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := n.PublishNodeData(ctx, data); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("publish behind the stalled one: %v, want its ctx's error", err)
		}
		for name, publish := range map[string]func(context.Context) error{
			"PublishBirth":       func(ctx context.Context) error { return n.PublishBirth(ctx, data) },
			"PublishDeviceBirth": func(ctx context.Context) error { return n.PublishDeviceBirth(ctx, "d", data) },
			"PublishDeviceData":  func(ctx context.Context) error { return n.PublishDeviceData(ctx, "d", data) },
			"PublishDeviceDeath": func(ctx context.Context) error { return n.PublishDeviceDeath(ctx, "d") },
			"Rebirth":            n.Rebirth,
		} {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			if err := publish(ctx); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("%s behind the stalled publish: %v, want its ctx's error", name, err)
			}
			cancel()
		}
		third := async(func() error { return n.PublishNodeData(context.Background(), data) })
		synctest.Wait()
		if err := n.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := <-third; !errors.Is(err, ErrClosed) {
			t.Errorf("publish waiting at Close: %v, want ErrClosed", err)
		}
		g.Open()
		<-first
	})
}

// TestCloseWithStalledRebirth (C11): Close returns while a rebirth an NCMD
// asked for is in a transport that does not return: the call is counted as
// abandoned, and no goroutine of the node is left once it returns. Before
// v0.13.0 Close did not return.
func TestCloseWithStalledRebirth(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &fake.Transport{}
		n := genNode(t, tr, func(c *Config) { c.Logger = sparkplugb.NopLogger() })
		time.Sleep(time.Millisecond) // the rebirth's NBIRTH is stamped later
		g := tr.StallPublish(fake.Topic("/NBIRTH/"))
		tr.Deliver(1, genNCMD, command(t, boolMetric("Node Control/Rebirth", true)))
		<-g.Arrived
		start := time.Now()
		if err := n.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
		if d := time.Since(start); d != sparkplugb.MaxTransportWait {
			t.Errorf("Close returned after %v, want MaxTransportWait", d)
		}
		if running, _ := n.owned.Abandoned(); running != 1 {
			t.Errorf("%d abandoned, want the rebirth", running)
		}
		g.Open()
		synctest.Wait()
		if l := n.owned.Len(); l != 0 {
			t.Errorf("%d goroutines of the node left", l)
		}
	})
}
