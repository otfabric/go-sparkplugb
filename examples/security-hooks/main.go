// SPDX-License-Identifier: MIT

// Command security-hooks shows the decision points and facts of the
// runtimes: an edge node that lets a host write one metric and rebirth it
// only once it is born, and a host application that admits the edge nodes of
// one group and counts what it refuses and drops.
//
// They are supplemental to the broker's access control, which authenticates
// clients and decides who may publish to which topic (SECURITY.md).
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync/atomic"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/edge"
	"github.com/otfabric/go-sparkplugb/host"
	"github.com/otfabric/go-sparkplugb/mqtt"
	"github.com/otfabric/go-sparkplugb/payload"
	pb "github.com/otfabric/go-sparkplugb/proto"
)

// hostMetrics counts what the host drops. A Metrics that wraps another must
// implement and forward the optional interfaces too: the host finds them by
// type assertion on the value it is given, and a wrapper that embeds only
// host.Metrics hides them. The assertions below fail the build when one is
// lost. Config.OnNodeEvent reports the same drops and cannot be hidden.
type hostMetrics struct {
	host.NopMetrics
	sessionDrops, heldDrops atomic.Uint64
}

var (
	_ host.Metrics                  = (*hostMetrics)(nil)
	_ sparkplugb.SessionDropMetrics = (*hostMetrics)(nil)
	_ sparkplugb.HeldDropMetrics    = (*hostMetrics)(nil)
)

func (m *hostMetrics) OnSessionDrop(string, string, string) { m.sessionDrops.Add(1) }
func (m *hostMetrics) OnHeldDrop(string, string, string)    { m.heldDrops.Add(1) }

var errNotWritable = errors.New("not writable")

func main() {
	brokerURL := envOr("MQTT_BROKER", "tcp://localhost:1883")
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()

	var refused atomic.Uint64
	h, err := host.New(mqtt.NewPahoTransport(), host.Config{
		HostID:    "scada1",
		BrokerURL: brokerURL,
		Metrics:   &hostMetrics{},
		// The IDs of a topic are claimed by whoever published it: admit by
		// them only what the broker's access control already restricts.
		AuthorizeNode: func(_ context.Context, req sparkplugb.NodeRequest) error {
			if req.GroupID != "plant1" {
				return fmt.Errorf("group %q is not ours", req.GroupID)
			}
			return nil
		},
		// Called on the host's worker of the facts, in order, at the same
		// time as the callbacks of the messages: count, or hand to
		// a queue of the application's own, and return.
		OnNodeEvent: func(e sparkplugb.NodeEvent) {
			if e.Kind == sparkplugb.EventNodeRefused {
				refused.Add(1)
			}
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	if err := h.Connect(ctx); err != nil {
		log.Fatal(err)
	}
	defer h.Close(context.Background())

	node, err := edge.New(mqtt.NewPahoTransport(), edge.Config{
		GroupID:    "plant1",
		EdgeNodeID: "line1",
		BrokerURL:  brokerURL,
		AuthorizeCommand: func(_ context.Context, cmd edge.Command) error {
			if !cmd.Born {
				return errors.New("before the birth of the session")
			}
			for _, m := range cmd.Metrics {
				switch {
				case m.Name == "Node Control/Rebirth":
				case m.Name == "setpoint" && m.InBirth:
				default:
					return fmt.Errorf("%q: %w", m.Name, errNotWritable)
				}
			}
			return nil
		},
		OnNodeCmd: func(_ string, metrics []*pb.Payload_Metric) {
			fmt.Printf("write %d metrics\n", len(metrics))
		},
		OnCommand: func(rep edge.CommandReport) {
			fmt.Printf("command %d: %s %v\n", rep.ID, rep.Outcome, rep.Err)
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	if err := node.Connect(ctx); err != nil {
		log.Fatal(err)
	}
	defer node.Close(context.Background())
	sp, _ := payload.NewMetric("setpoint", pb.DataType_Double, 20.5)
	if err := node.PublishBirth(ctx, []*pb.Payload_Metric{sp}); err != nil {
		log.Fatal(err)
	}

	<-ctx.Done()
	fmt.Printf("refused %d messages of edge nodes\n", refused.Load())
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
