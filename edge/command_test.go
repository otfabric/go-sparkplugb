// SPDX-License-Identifier: MIT

package edge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/mqtt"
	"github.com/otfabric/go-sparkplugb/payload"
	pb "github.com/otfabric/go-sparkplugb/proto"
	"github.com/otfabric/go-sparkplugb/topic"
)

const (
	ncmdTopic  = "spBv1.0/testGroup/NCMD/testNode"
	dcmdFilter = "spBv1.0/testGroup/DCMD/testNode/+"
)

// cmdRig is an online, born node with device dev1 born, that records what
// its commands reach.
type cmdRig struct {
	tr *mockTransport
	n  *Node

	mu        sync.Mutex
	handled   []string // "node:<metric>" or "<device>:<metric>", per handler call
	reports   []CommandReport
	decisions []Command
}

func (r *cmdRig) handler(device string, metrics []*pb.Payload_Metric) {
	r.mu.Lock()
	defer r.mu.Unlock()
	names := make([]string, 0, len(metrics))
	for _, m := range metrics {
		names = append(names, m.GetName())
	}
	if device == "" {
		device = "node"
	}
	r.handled = append(r.handled, device+":"+strings.Join(names, ","))
}

func (r *cmdRig) snapshot() (handled []string, reports []CommandReport, decisions []Command) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.handled...), append([]CommandReport(nil), r.reports...), append([]Command(nil), r.decisions...)
}

// newCmdRig connects a node whose NBIRTH has "Node Control/Rebirth" with
// alias 1 and "setpoint" with alias 2, and dev1's DBIRTH "valve" with alias
// 3. decide, if not nil, is the AuthorizeCommand.
func newCmdRig(t *testing.T, decide func(context.Context, Command) error, edit func(*Config)) *cmdRig {
	t.Helper()
	r := &cmdRig{tr: newMockTransport()}
	cfg := testConfig()
	cfg.OnNodeCmd = r.handler
	cfg.OnDeviceCmd = r.handler
	cfg.OnCommand = func(rep CommandReport) {
		r.mu.Lock()
		r.reports = append(r.reports, rep)
		r.mu.Unlock()
	}
	if decide != nil {
		cfg.AuthorizeCommand = func(ctx context.Context, cmd Command) error {
			r.mu.Lock()
			r.decisions = append(r.decisions, cmd)
			r.mu.Unlock()
			return decide(ctx, cmd)
		}
	}
	if edit != nil {
		edit(&cfg)
	}
	n, err := New(r.tr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	r.n = n
	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	rebirth := payload.RebirthMetric(false)
	rebirth.Alias = ptr(uint64(1))
	sp, _ := payload.NewMetric("setpoint", pb.DataType_Int32, int32(0))
	sp.Alias = ptr(uint64(2))
	if err := n.PublishBirth(ctx, []*pb.Payload_Metric{rebirth, sp}); err != nil {
		t.Fatal(err)
	}
	valve, _ := payload.NewMetric("valve", pb.DataType_Boolean, false)
	valve.Alias = ptr(uint64(3))
	if err := n.PublishDeviceBirth(ctx, "dev1", []*pb.Payload_Metric{valve}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close(context.Background()) })
	return r
}

func ptr[T any](v T) *T { return &v }

// command encodes a command payload of metrics.
func command(t *testing.T, metrics ...*pb.Payload_Metric) []byte {
	t.Helper()
	b, err := payload.Encode(&pb.Payload{Metrics: metrics})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func boolMetric(name string, v bool) *pb.Payload_Metric {
	m, _ := payload.NewMetric(name, pb.DataType_Boolean, v)
	return m
}

func aliasMetric(alias uint64, dt pb.DataType, v any) *pb.Payload_Metric {
	m, _ := payload.NewMetric("", dt, v)
	m.Name = nil
	m.Alias = &alias
	return m
}

// send delivers a command: an NCMD for device "", a DCMD otherwise.
func (r *cmdRig) send(device string, data []byte) {
	if device == "" {
		r.tr.deliver(ncmdTopic, data)
		return
	}
	r.tr.mu.Lock()
	h := r.tr.handlers[dcmdFilter]
	r.tr.mu.Unlock()
	h(topic.Topic{GroupID: "testGroup", Type: topic.DCMD, EdgeNodeID: "testNode", DeviceID: device}.String(), data)
	r.tr.settleAll()
}

func (r *cmdRig) births() int {
	n := 0
	for _, m := range r.tr.getPublished() {
		if strings.Contains(m.Topic, "/NBIRTH/") || strings.Contains(m.Topic, "/DBIRTH/") {
			n++
		}
	}
	return n
}

// sweepCommands are every kind of command the node serves or passes on:
// each Node Control metric of Sparkplug 3.0.0 (Rebirth by name and by
// alias, Reboot, Next Server, Scan Rate), a metric by name and by alias, of
// the node and of a born and an unknown device.
func sweepCommands(t *testing.T) []struct {
	name, device string
	data         []byte
} {
	scan, _ := payload.NewMetric("Node Control/Scan Rate", pb.DataType_Int64, int64(1000))
	sp, _ := payload.NewMetric("setpoint", pb.DataType_Int32, int32(7))
	return []struct {
		name, device string
		data         []byte
	}{
		{"Node Control/Rebirth", "", command(t, boolMetric("Node Control/Rebirth", true))},
		{"Node Control/Rebirth by alias", "", command(t, aliasMetric(1, pb.DataType_Boolean, true))},
		{"Node Control/Rebirth and a metric", "", command(t, boolMetric("Node Control/Rebirth", true), sp)},
		{"Node Control/Reboot", "", command(t, boolMetric("Node Control/Reboot", true))},
		{"Node Control/Next Server", "", command(t, boolMetric("Node Control/Next Server", true))},
		{"Node Control/Scan Rate", "", command(t, scan)},
		{"node metric", "", command(t, sp)},
		{"node metric by alias", "", command(t, aliasMetric(2, pb.DataType_Int32, int32(8)))},
		{"empty NCMD", "", command(t)},
		{"device metric", "dev1", command(t, boolMetric("valve", true))},
		{"device metric by alias", "dev1", command(t, aliasMetric(3, pb.DataType_Boolean, true))},
		{"unknown device", "dev9", command(t, boolMetric("valve", true))},
		{"device Rebirth metric", "dev1", command(t, boolMetric("Node Control/Rebirth", true))},
	}
}

// TestAuthorizeCommandRefuseAllSweep refuses every command the node can
// receive: none reaches a handler, none rebirths the node, and each is
// reported refused with the decision's error.
func TestAuthorizeCommandRefuseAllSweep(t *testing.T) {
	errNo := errors.New("not allowed")
	r := newCmdRig(t, func(context.Context, Command) error { return errNo }, nil)
	before := r.births()
	cmds := sweepCommands(t)
	for _, c := range cmds {
		r.send(c.device, c.data)
	}
	time.Sleep(50 * time.Millisecond) // a rebirth would have started by now
	handled, reports, decisions := r.snapshot()
	if len(handled) != 0 {
		t.Errorf("handlers called for refused commands: %q", handled)
	}
	if got := r.births(); got != before {
		t.Errorf("births published: %d, want %d (no rebirth)", got, before)
	}
	if len(decisions) != len(cmds) || len(reports) != len(cmds) {
		t.Fatalf("%d decisions and %d reports for %d commands", len(decisions), len(reports), len(cmds))
	}
	for i, rep := range reports {
		if rep.Outcome != CommandRefused || !errors.Is(rep.Err, errNo) || rep.RebirthStarted {
			t.Errorf("%s: report %+v, want refused with the decision's error", cmds[i].name, rep)
		}
		if rep.ID != decisions[i].ID || rep.Connection != 1 {
			t.Errorf("%s: report ID %d connection %d, decision ID %d", cmds[i].name, rep.ID, rep.Connection, decisions[i].ID)
		}
	}
	if r.n.State() != Online {
		t.Errorf("state %s, want online", r.n.State())
	}
}

// TestAuthorizeCommandDescription checks what a decision is told, and that
// an allowed command has its effect.
func TestAuthorizeCommandDescription(t *testing.T) {
	r := newCmdRig(t, func(_ context.Context, cmd Command) error {
		for _, m := range cmd.Metrics {
			m.Metric.Value = nil // a description: the handler still gets the value
		}
		return nil
	}, nil)
	sp := aliasMetric(2, pb.DataType_Int32, int32(8))
	r.send("", command(t, aliasMetric(1, pb.DataType_Boolean, true), sp, boolMetric("other", true)))
	// The rebirth registers the aliases again, the device's after the NBIRTH.
	eventually(t, "rebirth", func() bool { return rebirthDone(r.n) })
	r.send("dev1", command(t, aliasMetric(3, pb.DataType_Boolean, true)))
	r.send("dev1", command(t, aliasMetric(2, pb.DataType_Int32, int32(1)))) // the node's alias
	r.send("dev9", command(t, boolMetric("valve", true)))
	eventually(t, "rebirth", func() bool { return rebirthDone(r.n) })
	_, reports, decisions := r.snapshot()
	if len(decisions) != 4 {
		t.Fatalf("%d decisions, want 4", len(decisions))
	}
	ncmd := decisions[0]
	if ncmd.Type != topic.NCMD || !ncmd.Born || !ncmd.Rebirth || ncmd.Connection != 1 || len(ncmd.Metrics) != 3 {
		t.Errorf("NCMD %+v", ncmd)
	}
	want := []CommandMetric{
		{Name: rebirthMetricName, Alias: 1, HasAlias: true, InBirth: true},
		{Name: "setpoint", Alias: 2, HasAlias: true, InBirth: true},
		{Name: "other"},
	}
	for i, w := range want {
		got := ncmd.Metrics[i]
		if got.Name != w.Name || got.Alias != w.Alias || got.HasAlias != w.HasAlias || got.InBirth != w.InBirth || got.Metric == nil {
			t.Errorf("NCMD metric %d = %+v, want %+v", i, got, w)
		}
	}
	if d := decisions[1]; d.Type != topic.DCMD || d.DeviceID != "dev1" || !d.Born || d.Metrics[0].Name != "valve" || !d.Metrics[0].InBirth {
		t.Errorf("DCMD dev1 %+v", d)
	}
	if d := decisions[2]; d.Metrics[0].Name != "" || d.Metrics[0].InBirth {
		t.Errorf("DCMD with an alias of the node: %+v, want no name", d.Metrics[0])
	}
	if d := decisions[3]; d.Born || d.Metrics[0].InBirth {
		t.Errorf("DCMD of an unknown device %+v, want not born", d)
	}
	if reports[0].Outcome != CommandHandled || !reports[0].Rebirth || !reports[0].RebirthStarted || reports[0].Metrics != 3 {
		t.Errorf("NCMD report %+v", reports[0])
	}
	handled, _, _ := r.snapshot()
	if len(handled) != 4 || handled[0] != "node:,other" {
		t.Errorf("handled %q", handled)
	}
	if sp.GetIntValue() != 8 {
		t.Error("the description changed the command")
	}
}

// TestAuthorizeCommandBeforeBirth: a command before the NBIRTH of the
// connection is described as not born.
func TestAuthorizeCommandBeforeBirth(t *testing.T) {
	tr := newMockTransport()
	cfg := testConfig()
	var got []Command
	cfg.AuthorizeCommand = func(_ context.Context, cmd Command) error {
		got = append(got, cmd)
		return errors.New("no")
	}
	n, err := New(tr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer n.Close(context.Background())
	tr.deliver(ncmdTopic, command(t, boolMetric("Node Control/Rebirth", true)))
	if len(got) != 1 || got[0].Born || !got[0].Rebirth || got[0].Metrics[0].InBirth {
		t.Errorf("decisions %+v", got)
	}
}

// TestAuthorizeCommandFailures: a decision that panics or calls
// runtime.Goexit refuses; the connection goes on.
func TestAuthorizeCommandFailures(t *testing.T) {
	t.Run("panic", func(t *testing.T) {
		r := newCmdRig(t, func(context.Context, Command) error { panic("decide") }, nil)
		r.send("", command(t, boolMetric("Node Control/Rebirth", true)))
		r.send("dev1", command(t, boolMetric("valve", true)))
		time.Sleep(20 * time.Millisecond)
		handled, reports, _ := r.snapshot()
		if len(handled) != 0 || len(reports) != 2 {
			t.Fatalf("handled %q, %d reports", handled, len(reports))
		}
		for _, rep := range reports {
			if rep.Outcome != CommandDecisionFailed || rep.Err == nil || rep.RebirthStarted {
				t.Errorf("report %+v", rep)
			}
		}
		if r.n.State() != Online || !rebirthDone(r.n) {
			t.Errorf("state %s, rebirth pending %v", r.n.State(), !rebirthDone(r.n))
		}
	})
	t.Run("goexit", func(t *testing.T) {
		for _, device := range []string{"", "dev1"} {
			r := newCmdRig(t, func(context.Context, Command) error { runtime.Goexit(); return nil }, nil)
			births := r.births()
			r.send(device, command(t, boolMetric("Node Control/Rebirth", true), boolMetric("valve", true)))
			handled, reports, _ := r.snapshot()
			if len(handled) != 0 || len(reports) != 1 {
				t.Fatalf("handled %q, reports %+v", handled, reports)
			}
			if rep := reports[0]; rep.Outcome != CommandDecisionFailed || !errors.Is(rep.Err, sparkplugb.ErrCallbackExited) {
				t.Errorf("report %+v", rep)
			}
			// The decision ran on a goroutine of its own: the connection,
			// and the transport's goroutine, go on (since v0.11.0).
			if r.n.State() != Online || publishedTo(r.tr, "spBv1.0/testGroup/NDEATH/testNode") {
				t.Errorf("state %s: the connection ended", r.n.State())
			}
			if r.births() != births {
				t.Error("want no rebirth")
			}
		}
	})
}

// TestAuthorizeCommandLate: a decision that allows after the connection
// ended, or after Close, has refused; its context ended with it.
func TestAuthorizeCommandLate(t *testing.T) {
	for _, end := range []string{"disconnect", "close", "lost"} {
		t.Run(end, func(t *testing.T) {
			entered, release, decided := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var ctxErr atomic.Value
			r := newCmdRig(t, func(ctx context.Context, _ Command) error {
				close(entered)
				<-release
				ctxErr.Store(fmt.Sprint(ctx.Err()))
				close(decided)
				return nil
			}, nil)
			done := make(chan struct{})
			go func() {
				defer close(done)
				r.send("", command(t, boolMetric("Node Control/Rebirth", true), boolMetric("x", true)))
			}()
			<-entered
			// While it blocks nothing is granted.
			if handled, _, _ := r.snapshot(); len(handled) != 0 {
				t.Errorf("handled while the decision blocks: %q", handled)
			}
			switch end {
			case "disconnect":
				_ = r.n.Disconnect(context.Background())
			case "close":
				_ = r.n.Close(context.Background())
			case "lost":
				r.tr.mu.Lock()
				lost := r.tr.connectOpts.OnConnectionLost
				r.tr.mu.Unlock()
				lost(errors.New("gone"))
			}
			births := r.births()
			close(release)
			<-done
			<-decided // the decision runs on a goroutine of its own
			handled, reports, _ := r.snapshot()
			// Close ends the decision, and its report can be queued for the
			// delivery worker before Close stops it: then it is dropped and
			// counted.
			dropped := end == "close" && len(reports) == 0 && r.n.DeliveryStats().NotificationsDropped == 1
			if len(handled) != 0 || (len(reports) != 1 && !dropped) {
				t.Fatalf("handled %q, reports %+v, stats %+v", handled, reports, r.n.DeliveryStats())
			}
			for _, rep := range reports {
				if rep.Outcome != CommandDecisionEnded || !errors.Is(rep.Err, sparkplugb.ErrDecisionEnded) || rep.RebirthStarted {
					t.Errorf("report %+v", rep)
				}
			}
			if ctxErr.Load() != context.Canceled.Error() {
				t.Errorf("decision context: %v, want canceled", ctxErr.Load())
			}
			if r.births() != births {
				t.Error("a rebirth after the late decision")
			}
		})
	}
}

// TestCommandAfterSessionEnd: a command that the transport delivers after
// Disconnect or Close is not passed on.
func TestCommandAfterSessionEnd(t *testing.T) {
	r := newCmdRig(t, nil, nil)
	_ = r.n.Disconnect(context.Background())
	r.send("", command(t, boolMetric("x", true)))
	r.send("dev1", command(t, boolMetric("valve", true)))
	_ = r.n.Close(context.Background())
	dropped := r.n.DeliveryStats().SecurityEventsDropped
	// After Close, its report is not delivered, and not called on the
	// transport's goroutine either: it is counted (since v0.12.0), as a fact
	// (since v0.17.0).
	r.send("", command(t, boolMetric("Node Control/Rebirth", true)))
	handled, reports, _ := r.snapshot()
	if len(handled) != 0 {
		t.Errorf("handled after the session ended: %q", handled)
	}
	if len(reports) != 2 {
		t.Fatalf("%d reports, want 2", len(reports))
	}
	if got := r.n.DeliveryStats().SecurityEventsDropped - dropped; got != 1 {
		t.Errorf("%d facts dropped after Close, want the report", got)
	}
	for _, rep := range reports {
		if rep.Outcome != CommandIgnored {
			t.Errorf("report %+v, want ignored", rep)
		}
	}
}

// TestCommandReports checks the outcome of each way a command ends.
func TestCommandReports(t *testing.T) {
	r := newCmdRig(t, nil, func(cfg *Config) {
		cfg.OnDeviceCmd = func(string, []*pb.Payload_Metric) { panic("device") }
	})
	r.send("", command(t, boolMetric("x", true)))
	r.send("", command(t, boolMetric("Node Control/Rebirth", true)))
	eventually(t, "rebirth", func() bool { return rebirthDone(r.n) })
	r.send("dev1", command(t, boolMetric("valve", true)))
	r.send("", []byte{0xff, 0xff})
	_, reports, _ := r.snapshot()
	want := []CommandOutcome{CommandHandled, CommandNoHandler, CommandHandlerFailed, CommandMalformed}
	if len(reports) != len(want) {
		t.Fatalf("reports %+v", reports)
	}
	for i, w := range want {
		if reports[i].Outcome != w || reports[i].ID != uint64(i+1) {
			t.Errorf("report %d: %+v, want %s", i, reports[i], w)
		}
	}
	if !reports[1].Rebirth || !reports[1].RebirthStarted {
		t.Errorf("rebirth report %+v", reports[1])
	}
	if reports[2].Err == nil || reports[3].Err == nil {
		t.Error("want the errors of the failed handler and of the malformed payload")
	}
}

// TestCommandWithoutHandlers: no handler set.
func TestCommandWithoutHandlers(t *testing.T) {
	r := newCmdRig(t, nil, func(cfg *Config) { cfg.OnNodeCmd, cfg.OnDeviceCmd = nil, nil })
	r.send("", command(t, boolMetric("x", true)))
	r.send("dev1", command(t, boolMetric("valve", true)))
	_, reports, _ := r.snapshot()
	if len(reports) != 2 || reports[0].Outcome != CommandNoHandler || reports[1].Outcome != CommandNoHandler {
		t.Errorf("reports %+v", reports)
	}
}

// TestHandlerGoexit: a handler, OnCommand or a Metrics method that calls
// runtime.Goexit ends a goroutine of the delivery worker, not the
// transport's: the connection goes on, the command is reported, and the
// callbacks of the next command are called (policy 1.8, C10).
func TestHandlerGoexit(t *testing.T) {
	cases := []struct {
		name string
		edit func(*Config)
		want CommandOutcome
	}{
		{"OnNodeCmd", func(c *Config) { c.OnNodeCmd = func(string, []*pb.Payload_Metric) { runtime.Goexit() } }, CommandHandlerFailed},
		{"OnCommand", func(c *Config) {
			on := c.OnCommand
			c.OnCommand = func(rep CommandReport) { on(rep); runtime.Goexit() }
		}, CommandHandled},
		{"OnDeviceCmd", func(c *Config) { c.OnDeviceCmd = func(string, []*pb.Payload_Metric) { runtime.Goexit() } }, CommandHandlerFailed},
		{"Metrics.OnMessage", func(c *Config) { c.Metrics = goexitMessage{} }, CommandHandled},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newCmdRig(t, nil, tc.edit)
			device := ""
			if tc.name == "OnDeviceCmd" {
				device = "dev1"
			}
			r.send(device, command(t, boolMetric("x", true)))
			r.send(device, command(t, boolMetric("y", true)))
			if r.n.State() != Online || publishedTo(r.tr, "spBv1.0/testGroup/NDEATH/testNode") {
				t.Errorf("state %s: the connection ended", r.n.State())
			}
			_, reports, _ := r.snapshot()
			if len(reports) != 2 || reports[0].Outcome != tc.want || reports[1].ID != 2 {
				t.Fatalf("reports %+v, want %s and the next command's", reports, tc.want)
			}
			if tc.want == CommandHandlerFailed && !errors.Is(reports[0].Err, sparkplugb.ErrCallbackExited) {
				t.Errorf("err %v", reports[0].Err)
			}
		})
	}
}

type goexitMessage struct{ NopMetrics }

func (goexitMessage) OnMessage(string) { runtime.Goexit() }

// TestDisconnectOfStaleConnection: the end of an earlier connection is not
// the end of a later one.
func TestDisconnectOfStaleConnection(t *testing.T) {
	r := newCmdRig(t, nil, nil)
	_ = r.n.Disconnect(context.Background())
	if err := r.n.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	if ended, err := r.n.disconnect(context.Background(), 1); ended || err != nil {
		t.Fatalf("disconnect of the first connection: %v, %v", ended, err)
	}
	eventually(t, "the node's goroutines", func() bool { return r.n.ownWork() == 0 })
	if r.n.State() != Online {
		t.Errorf("state %s, want the second connection online", r.n.State())
	}
}

// goexitPublish ends the goroutine of the first NBIRTH it is told about once
// armed.
type goexitPublish struct {
	NopMetrics
	armed atomic.Bool
}

func (m *goexitPublish) OnPublish(mt string, _ time.Duration, _ error) {
	if mt == "NBIRTH" && m.armed.CompareAndSwap(true, false) {
		runtime.Goexit()
	}
}

// TestRebirthAfterGoexitInOnPublish: a Metrics.OnPublish that calls
// runtime.Goexit during the rebirth an NCMD asked for does not leave the
// rebirth pending: the next request rebirths the node.
func TestRebirthAfterGoexitInOnPublish(t *testing.T) {
	met := &goexitPublish{}
	r := newCmdRig(t, nil, func(c *Config) { c.Metrics = met })
	met.armed.Store(true)
	r.send("", command(t, boolMetric("Node Control/Rebirth", true)))
	eventually(t, "rebirth after the Goexit", func() bool { return rebirthDone(r.n) })
	births := r.births()
	r.send("", command(t, boolMetric("Node Control/Rebirth", true)))
	eventually(t, "the next rebirth", func() bool { return r.births() >= births+2 })
}

// TestStartRebirthAfterClose: no rebirth starts once Close was called.
func TestStartRebirthAfterClose(t *testing.T) {
	r := newCmdRig(t, nil, nil)
	_ = r.n.Close(context.Background())
	if r.n.startRebirth(r.n.gen) {
		t.Error("a rebirth started after Close")
	}
}

// TestHostStateReports checks the report of each STATE of the primary host.
func TestHostStateReports(t *testing.T) {
	tr := newMockTransport()
	cfg := testConfig()
	cfg.PrimaryHostID = "h"
	var mu sync.Mutex
	var reports []HostStateReport
	cfg.OnHostState = func(rep HostStateReport) {
		mu.Lock()
		reports = append(reports, rep)
		mu.Unlock()
	}
	n, err := New(tr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close(context.Background())
	if err := n.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	st := topic.ForState("h")
	state := func(online bool, ts int64) []byte {
		b, _ := json.Marshal(statePayload{Online: online, Timestamp: ts})
		return b
	}
	// The offline STATE starts a walk on a goroutine of the node, which
	// leaves Online at once and comes back to the same server waiting for
	// the host. The transport holds the walk's NDEATH until the test has
	// seen the node leave, so that every run takes that order.
	release := tr.hold("/NDEATH/")
	defer release()
	tr.deliver(st, []byte("ONLINE"))
	tr.deliver(st, state(false, 1)) // not online yet
	tr.deliver(st, state(true, 10))
	tr.deliver(st, state(false, 5)) // older than the online one
	tr.deliver(st, state(false, 11))
	eventually(t, "the walk away from the server", func() bool { return n.State() != Online })
	release()
	eventually(t, "the walk back to the server", func() bool {
		return n.State() == WaitingForPrimaryHost && tr.isConnected()
	})
	mu.Lock()
	defer mu.Unlock()
	want := []HostStateOutcome{HostStateMalformed, HostStateIgnored, HostOnline, HostStateIgnored, HostOffline}
	if len(reports) < len(want) {
		t.Fatalf("reports %+v", reports)
	}
	for i, w := range want {
		if reports[i].Outcome != w || reports[i].Connection != 1 {
			t.Errorf("report %d %+v, want %s", i, reports[i], w)
		}
	}
	if reports[0].Err == nil || reports[4].Timestamp != 11 || reports[4].Online {
		t.Errorf("reports %+v", reports)
	}
}

// TestOnStateGoexit: an OnState that calls runtime.Goexit does not stop
// the delivery of later transitions.
func TestOnStateGoexit(t *testing.T) {
	tr := newMockTransport()
	cfg := testConfig()
	var mu sync.Mutex
	var seen []State
	exit := atomic.Bool{}
	exit.Store(true)
	cfg.OnState = func(_, s State) {
		mu.Lock()
		seen = append(seen, s)
		mu.Unlock()
		if s == Connecting && exit.CompareAndSwap(true, false) {
			runtime.Goexit()
		}
	}
	n, err := New(tr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = n.Connect(context.Background())
	}()
	<-done
	_ = n.Close(context.Background())
	mu.Lock()
	defer mu.Unlock()
	if len(seen) == 0 || seen[len(seen)-1] != Closed {
		t.Errorf("transitions %v, want them delivered up to closed", seen)
	}
}

// TestCommandPathAllocsUnset pins the allocations of an NCMD with no
// decision or observation, and of PublishNodeData: what the releases since
// v0.8.0 added costs nothing unset (allocsNCMD and allocsPublish, the counts
// of v0.8.0), but for the handoff of a handler to the delivery worker
// (allocsNCMDHandedOff).
func TestCommandPathAllocsUnset(t *testing.T) {
	t.Run("handler", func(t *testing.T) {
		commandPathAllocs(t, func(string, []*pb.Payload_Metric) {}, allocsNCMDHandedOff)
	})
	t.Run("none", func(t *testing.T) { commandPathAllocs(t, nil, allocsNCMD) })
}

// commandPathAllocs checks the allocations of an NCMD with handler as
// OnNodeCmd against budget, and those of PublishNodeData.
func commandPathAllocs(t *testing.T, handler CommandHandler, budget int) {
	tr := newMockTransport()
	cfg := testConfig()
	cfg.OnNodeCmd = handler
	n, err := New(tr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, n)
	ctx := context.Background()
	if err := n.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if err := n.PublishBirth(ctx, nil); err != nil {
		t.Fatal(err)
	}
	data := command(t, boolMetric("x", true))
	tr.mu.Lock()
	h := tr.handlers[ncmdTopic]
	tr.mu.Unlock()
	cmd := testing.AllocsPerRun(200, func() { h(ncmdTopic, data); n.settle() })
	m, _ := payload.NewMetric("x", pb.DataType_Int32, int32(1))
	ts := uint64(1)
	m.Timestamp = &ts
	tr.published = nil
	pub := testing.AllocsPerRun(200, func() {
		_ = n.PublishNodeData(ctx, []*pb.Payload_Metric{m})
		tr.mu.Lock()
		tr.published = tr.published[:0]
		tr.mu.Unlock()
	})
	if cmd > float64(budget) || pub > allocsPublish {
		t.Errorf("allocations: NCMD %.0f (budget %d), PublishNodeData %.0f (budget %d)", cmd, budget, pub, allocsPublish)
	}
}

// TestConfigFormatRedactsPassword: a printed Config shows no password.
func TestConfigFormatRedactsPassword(t *testing.T) {
	cfg := testConfig()
	cfg.Username, cfg.Password = "u", "s3cret"
	for _, verb := range []string{"%v", "%+v", "%#v", "%s"} {
		if got := fmt.Sprintf(verb, cfg); strings.Contains(got, "s3cret") || !strings.Contains(got, "[redacted]") {
			t.Errorf("%s: %s", verb, got)
		}
	}
	cfg.Password = ""
	if got := fmt.Sprintf("%+v", cfg); strings.Contains(got, "[redacted]") {
		t.Errorf("no password: %s", got)
	}
}

func TestOutcomeStrings(t *testing.T) {
	for o, want := range map[CommandOutcome]string{CommandHandled: "handled", CommandMalformed: "malformed", 0: "unknown", 99: "unknown"} {
		if o.String() != want {
			t.Errorf("%d: %q, want %q", o, o.String(), want)
		}
	}
	for o, want := range map[HostStateOutcome]string{HostOnline: "online", HostStateMalformed: "malformed", 0: "unknown", 9: "unknown"} {
		if o.String() != want {
			t.Errorf("%d: %q, want %q", o, o.String(), want)
		}
	}
}

// The allocations of the unset paths at v0.8.0, go1.27.4 darwin/arm64
// (TestCommandPathAllocsUnset), and the one more that hands OnNodeCmd to the
// delivery worker since v0.11.0 (policy 1.8, C12): none without a handler.
const (
	allocsNCMD          = 10
	allocsNCMDHandedOff = allocsNCMD + 1
	allocsPublish       = 11
)

// TestWalkTransportGoexit: a transport whose Connect or Subscribe calls
// runtime.Goexit while the walk connects to the next server leaves the node
// Disconnected, its connection ended, rather than between states with no
// goroutine to go on.
func TestWalkTransportGoexit(t *testing.T) {
	for _, at := range []string{"connect", "subscribe"} {
		t.Run(at, func(t *testing.T) {
			tr := &goexitTransport{mockTransport: newMockTransport(), at: at}
			n := walkingNode(t, tr, nil)
			tr.armed.Store(true)
			tr.deliver(topic.ForState("h"), stateJSON(t, false, 2))
			eventually(t, "the walk", func() bool { return n.ownWork() == 0 })
			if s := n.State(); s != Disconnected {
				t.Fatalf("state %s, want disconnected", s)
			}
			if tr.isConnected() {
				t.Error("the connection of the walk is still up")
			}
			if err := n.Connect(context.Background()); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestWalkOnStateGoexit: an OnState that calls runtime.Goexit during a walk
// ends a goroutine of the delivery worker, not the walk's: the walk connects
// to the next server, and the transitions after it are delivered (since
// v0.11.0).
func TestWalkOnStateGoexit(t *testing.T) {
	var armed atomic.Bool
	var mu sync.Mutex
	var seen []State
	tr := newMockTransport()
	n := walkingNode(t, tr, func(_, s State) {
		if s == Connecting && armed.CompareAndSwap(true, false) {
			runtime.Goexit()
		}
		mu.Lock()
		seen = append(seen, s)
		mu.Unlock()
	})
	armed.Store(true)
	tr.deliver(topic.ForState("h"), stateJSON(t, false, 2))
	eventually(t, "the walk", func() bool { return n.State() == WaitingForPrimaryHost })
	n.settle()
	mu.Lock()
	defer mu.Unlock()
	names := make([]string, 0, len(seen))
	for _, s := range seen {
		names = append(names, s.String())
	}
	if got := strings.Join(names, " "); !strings.HasSuffix(got, "disconnected subscribing waiting_for_primary_host") {
		t.Errorf("transitions delivered %s, want those after the Goexit", got)
	}
}

// walkingNode connects a node with two servers and primary host "h", which is
// online; onState, if not nil, is its OnState.
func walkingNode(t *testing.T, tr mqtt.Transport, onState StateHandler) *Node {
	t.Helper()
	cfg := testConfig()
	cfg.BrokerURL = ""
	cfg.ServerURLs = []string{"tcp://a:1883", "tcp://b:1883"}
	cfg.PrimaryHostID = "h"
	cfg.RetryPolicy = sparkplugb.NoRetry()
	cfg.OnState = onState
	n, err := New(tr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close(context.Background()) })
	if err := n.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	if m, ok := tr.(interface{ deliver(string, []byte) }); ok {
		m.deliver(topic.ForState("h"), stateJSON(t, true, 1))
	}
	return n
}

func stateJSON(t *testing.T, online bool, ts int64) []byte {
	t.Helper()
	b, err := json.Marshal(statePayload{Online: online, Timestamp: ts})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// goexitTransport is the mock transport whose Connect or Subscribe (at)
// calls runtime.Goexit once armed.
type goexitTransport struct {
	*mockTransport
	at    string
	armed atomic.Bool
}

func (g *goexitTransport) Connect(ctx context.Context, opts mqtt.ConnectOpts) error {
	if g.at == "connect" && g.armed.CompareAndSwap(true, false) {
		runtime.Goexit()
	}
	return g.mockTransport.Connect(ctx, opts)
}

func (g *goexitTransport) Subscribe(ctx context.Context, t string, qos byte, h mqtt.MessageHandler) error {
	if g.at == "subscribe" && g.armed.CompareAndSwap(true, false) {
		runtime.Goexit()
	}
	return g.mockTransport.Subscribe(ctx, t, qos, h)
}
