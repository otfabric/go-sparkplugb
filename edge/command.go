// SPDX-License-Identifier: MIT

package edge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/internal/callback"
	"github.com/otfabric/go-sparkplugb/internal/deliver"
	"github.com/otfabric/go-sparkplugb/internal/ident"
	"github.com/otfabric/go-sparkplugb/internal/routine"
	"github.com/otfabric/go-sparkplugb/mqtt"
	"github.com/otfabric/go-sparkplugb/payload"
	pb "github.com/otfabric/go-sparkplugb/proto"
	"github.com/otfabric/go-sparkplugb/topic"
	"google.golang.org/protobuf/proto"
)

// CommandAuthorizer decides an NCMD or DCMD before the node acts on it: nil
// allows, any error refuses. It is set as Config.AuthorizeCommand.
//
// It is asked for every command that arrives on the connection of the
// current session, before the node's own effect, a rebirth for "Node
// Control/Rebirth", and before OnNodeCmd or OnDeviceCmd: a refused command
// has neither. Sparkplug has no negative acknowledgement of a command, so a
// refusal is not sent: the command is discarded, and reported to
// Config.OnCommand. To tell a host that a value was not written, publish the
// metric's current value as data.
//
// It is supplemental: it comes after what the node checks itself, and the
// broker's access control comes before both. The broker authenticates the
// clients and decides who may publish to the node's NCMD and DCMD topics; it
// cannot see the metrics of a payload, which this decision can. MQTT 3.1.1
// tells a subscriber nothing about who published a message; a transport that
// can tell (mqtt.IdentitySubscriber) resolves the publisher into
// Command.Publisher, which is unresolved otherwise. To require an identity,
// return the error of Command.Publisher.Require.
//
// It grants one command: what the handler does with it, and the rebirth.
//
// It is called on a goroutine of its own, with none of the node's locks
// held, after the publisher's resolution (mqtt.ResolveFunc), within one
// Config.DecisionTimeout for both. The transport's goroutine does not wait
// for it (since v0.13.0): the command waits in the node's command lane,
// with the commands that arrive after it, at most
// sparkplugb.MaxQueuedForDecision of them and
// sparkplugb.MaxQueuedForDecisionBytes of payload; one that finds no room
// is refused unasked (CommandDecisionFailed, sparkplugb.ErrDecisionBusy).
// It should return quickly, and may call the node. ctx ends when Close is
// called, the connection ends (Disconnect, a lost connection, a walk to
// another server) or the DecisionTimeout has passed. A decision that has not returned by then has
// refused (CommandDecisionEnded, sparkplugb.ErrDecisionEnded), and goes on
// unwaited for; while sparkplugb.MaxAbandonedDecisions of them run, the next
// is not asked and refuses (CommandDecisionFailed,
// sparkplugb.ErrDecisionBusy). A decision that panics or calls
// runtime.Goexit has refused too; since v0.11.0 Goexit no longer ends the
// connection, and the deadline is new.
type CommandAuthorizer func(ctx context.Context, cmd Command) error

// Command describes an NCMD or DCMD for a CommandAuthorizer. It is a copy:
// changing it changes nothing the node does.
type Command struct {
	// ID numbers the commands the node received, from 1; the CommandReport of
	// this command has it.
	ID uint64
	// Connection numbers the connections of the node, from 1 for the first
	// Connect; a walk to another server is a new one.
	Connection uint64
	// Type is topic.NCMD or topic.DCMD.
	Type topic.MessageType
	// DeviceID is the device of a DCMD topic, as it is: also one the node
	// published no DBIRTH for.
	DeviceID string
	// Born reports, for an NCMD, that the program published the NBIRTH of
	// this connection; for a DCMD, that the device has a DBIRTH on this
	// connection and no DDEATH since. A command can arrive before either,
	// since the node subscribes before its birth.
	Born bool
	// Rebirth reports that the command sets "Node Control/Rebirth" to true:
	// allowed, the node publishes its births again (see Node.Rebirth).
	Rebirth bool
	// Metrics are the metrics of the command, in order, the Rebirth one
	// included.
	Metrics []CommandMetric
	// Publisher is the resolved identity of the publisher of the command,
	// next to the claimed DeviceID of its topic: resolved once the payload
	// decoded, within the decision. It is sparkplugb.IdentityUnresolved
	// with a transport that cannot tell (mqtt.IdentitySubscriber), and never
	// stands for an authenticated publisher then.
	Publisher sparkplugb.PublisherIdentity
}

// CommandMetric is a metric of a Command.
type CommandMetric struct {
	// Name is the metric's name, or, for a metric sent by alias only, the
	// name that the birth of the node (NCMD) or of the device (DCMD) gave the
	// alias; "" when it has neither.
	Name string
	// Alias is the metric's alias, when HasAlias.
	Alias    uint64
	HasAlias bool
	// InBirth reports that a metric of this name is in the birth of the node
	// (NCMD; "Node Control/Rebirth" and "bdSeq" included) or of the device
	// (DCMD) on this connection.
	InBirth bool
	// Metric is a copy of the metric as received, with the value to be
	// written.
	Metric *pb.Payload_Metric
}

// CommandOutcome is what the node did with a command, for a CommandReport.
type CommandOutcome uint8

const (
	// CommandHandled: the command was handed to OnNodeCmd or OnDeviceCmd,
	// which returned. It does not say that a device acted on it.
	CommandHandled CommandOutcome = iota + 1
	// CommandNoHandler: no handler was called: none is set for the command,
	// or nothing was left for it once "Node Control/Rebirth" was taken out.
	CommandNoHandler
	// CommandHandlerFailed: the handler panicked or called runtime.Goexit
	// (Err wraps sparkplugb.ErrCallbackExited); what it did before is
	// unknown.
	CommandHandlerFailed
	// CommandRefused: Config.AuthorizeCommand returned Err. Neither the
	// rebirth nor the handler ran.
	CommandRefused
	// CommandDecisionFailed: Config.AuthorizeCommand panicked or called
	// runtime.Goexit (Err), or was not asked because earlier decisions that
	// did not return in time still run (Err is sparkplugb.ErrDecisionBusy).
	// Neither the rebirth nor the handler ran.
	CommandDecisionFailed
	// CommandDecisionEnded: Config.AuthorizeCommand allowed after Close or the
	// end of the connection, or did not return within Config.DecisionTimeout
	// (Err matches sparkplugb.ErrDecisionEnded). Neither the rebirth nor the
	// handler ran.
	CommandDecisionEnded
	// CommandIgnored: the command arrived after the session of its
	// connection ended (Disconnect, Close, a lost connection), and was
	// dropped.
	CommandIgnored
	// CommandMalformed: the payload did not decode (Err); the command was
	// dropped.
	CommandMalformed
	// CommandDropped: the handler was not called: the node's delivery worker
	// held sparkplugb.MaxQueuedNotifications callbacks that waited for
	// earlier ones (see Node.DeliveryStats). The rebirth, when the command
	// asked for one, was started (since v0.11.0).
	CommandDropped
)

var commandOutcomeStrings = [...]string{
	"", "handled", "no_handler", "handler_failed", "refused",
	"decision_failed", "decision_ended", "ignored", "malformed", "dropped",
}

func (o CommandOutcome) String() string {
	if int(o) < len(commandOutcomeStrings) && o != 0 {
		return commandOutcomeStrings[o]
	}
	return "unknown"
}

// CommandReport is the fact of one NCMD or DCMD the node received, for
// Config.OnCommand. It is keyed by Connection and ID, as the Command of the
// decision is.
type CommandReport struct {
	ID         uint64
	Connection uint64
	Type       topic.MessageType
	DeviceID   string
	// Metrics is the number of metrics of the command.
	Metrics int
	// Rebirth reports that the command asked for a rebirth; RebirthStarted
	// that the node started one for it, or that one already on its way
	// serves it. That is not an NBIRTH published: Metrics.OnPublish reports
	// those.
	Rebirth        bool
	RebirthStarted bool
	Outcome        CommandOutcome
	Err            error
	// Publisher is the identity the node resolved for the publisher of the
	// command, as Command.Publisher has it. Without a decision it is
	// resolved for the report, on a delivery worker, within the
	// DecisionTimeout and the budget of abandoned decisions:
	// sparkplugb.IdentityFailed when it was not resolved in time. It is
	// unresolved for a command that did not decode, arrived after its
	// session ended or was refused before its decision (CommandMalformed,
	// CommandIgnored, sparkplugb.ErrDecisionBusy), which the node does not
	// resolve.
	Publisher sparkplugb.PublisherIdentity
}

// HostStateOutcome is what the node did with a STATE of its primary host,
// for a HostStateReport.
type HostStateOutcome uint8

const (
	// HostOnline: an online STATE, recorded; a node that waited for it went
	// Online.
	HostOnline HostStateOutcome = iota + 1
	// HostOffline: an offline STATE made the node leave its server, as
	// Sparkplug requires: it publishes its NDEATH, disconnects and walks to
	// the next server.
	HostOffline
	// HostStateIgnored: an offline STATE older than the last online one, or
	// one that arrived while the node was not Online, was already walking or
	// was closed.
	HostStateIgnored
	// HostStateMalformed: the payload is not the JSON of a STATE (Err).
	HostStateMalformed
)

var hostStateOutcomeStrings = [...]string{"", "online", "offline", "ignored", "malformed"}

func (o HostStateOutcome) String() string {
	if int(o) < len(hostStateOutcomeStrings) && o != 0 {
		return hostStateOutcomeStrings[o]
	}
	return "unknown"
}

// HostStateReport is the fact of a STATE of the primary host that the node
// received, for Config.OnHostState. Anyone the broker lets publish to the
// STATE topic of the primary host can make the node leave its server.
type HostStateReport struct {
	Connection uint64
	Online     bool
	Timestamp  int64
	Outcome    HostStateOutcome
	Err        error
	// Publisher is the resolved identity of the publisher of the STATE,
	// resolved for the report, on the worker of the facts, as
	// CommandReport.Publisher is without a decision (since v0.13.0 the node
	// acts on the STATE first); unresolved for a malformed STATE, or with a transport that cannot tell
	// (mqtt.IdentitySubscriber). The node acts on a STATE whatever its
	// publisher: Sparkplug gives it no choice.
	Publisher sparkplugb.PublisherIdentity
}

// handleCommand handles an NCMD or DCMD that arrived on connection connGen,
// and reports it to Config.OnCommand. On the transport's goroutine, which
// calls none of the application's code for it: with Config.AuthorizeCommand
// the command goes to the command lane (lane.go), where it is decided;
// without, the handler resolves the publisher for the report first, on the
// delivery worker.
func (n *Node) handleCommand(connGen uint64, t topic.Topic, data []byte, resolve mqtt.ResolveFunc) {
	n.mu.Lock()
	n.commands++
	rep := CommandReport{ID: n.commands, Connection: connGen, Type: t.Type, DeviceID: t.DeviceID}
	n.mu.Unlock()
	if n.cfg.AuthorizeCommand != nil {
		n.queueCommand(laneCmd{t: t, data: data, resolve: resolve, rep: rep})
		return
	}
	n.processCommand(t, data, resolve, rep)
}

// processCommand receives, validates (the payload decoded), decides, with
// the resolution of its publisher, and dispatches the command rep of
// connection rep.Connection. On the transport's goroutine without a
// decision, on the command lane with one.
func (n *Node) processCommand(t topic.Topic, data []byte, resolve mqtt.ResolveFunc, rep CommandReport) {
	connGen := rep.Connection
	n.mu.Lock()
	// The session of this connection ended, or a later connection has the
	// node: a command delivered late on an earlier one is not its.
	ended := n.state == Disconnected || n.state == Closed || n.gen != connGen
	n.mu.Unlock()

	p, err := payload.Decode(data)
	if err != nil {
		n.cfg.Logger.Warnf("ignoring malformed payload on %q: %v", t.String(), err)
		rep.Outcome, rep.Err = CommandMalformed, err
		n.reportCommand(rep)
		return
	}
	rep.Metrics = len(p.Metrics)
	if !n.nopMetrics {
		n.observe("Metrics.OnMessage", func() { n.cfg.Metrics.OnMessage(t.Type.String()) })
	}
	if ended {
		// The session of this connection has ended: a command for it has
		// nothing to act on.
		rep.Outcome = CommandIgnored
		n.reportCommand(rep)
		return
	}

	metrics := p.Metrics
	if t.Type == topic.NCMD {
		metrics = make([]*pb.Payload_Metric, 0, len(p.Metrics))
		n.mu.Lock()
		for _, m := range p.Metrics {
			if m.GetBooleanValue() && n.isRebirthMetric(m) {
				rep.Rebirth = true
				continue
			}
			metrics = append(metrics, m)
		}
		n.mu.Unlock()
	}

	decided := n.cfg.AuthorizeCommand != nil
	if decided && !n.authorize(connGen, t, p, resolve, &rep) {
		n.reportCommand(rep)
		return
	}
	if rep.Rebirth {
		n.cfg.Logger.Infof("rebirth requested")
		rep.RebirthStarted = n.startRebirth(connGen)
	}
	name, handler := n.handlerOf(t)
	if handler == nil || rep.Rebirth && len(metrics) == 0 {
		rep.Outcome = CommandNoHandler
		if decided || resolve == nil {
			n.reportCommand(rep)
		} else if n.cfg.OnCommand != nil {
			queued := rep // a copy the closure holds: rep itself stays on the stack
			n.report("Config.OnCommand", reportSize(rep)+resolverSize(t, data), func() {
				queued.Publisher = n.resolvePublisher(resolve)
				n.callReport(queued)
			})
		}
		return
	}
	// The handler runs on the delivery worker, in the order the commands
	// arrived, and hands its report to the worker of the facts once it has
	// returned; the transport's goroutine goes on. Without a decision, the
	// publisher is resolved before the handler, for the report.
	push := n.worker.PushSized
	if n.cfg.OnCommand != nil {
		push = n.worker.PushReporting
	}
	if !decided && n.cfg.OnCommand != nil && resolve != nil {
		queued := rep
		if push(name, len(data)+resolverSize(t, data), func() {
			queued.Publisher = n.resolvePublisher(resolve)
			n.runHandler(name, handler, t.DeviceID, metrics, queued)
		}) {
			return
		}
	} else {
		queued := rep
		if push(name, len(data), func() { n.runHandler(name, handler, t.DeviceID, metrics, queued) }) {
			return
		}
	}
	rep.Outcome = CommandDropped
	n.cfg.Logger.Warnf("%s %d dropped: the delivery worker is full", t.Type, rep.ID)
	n.reportCommand(rep)
}

// handlerOf returns the handler of commands of t's type and its name.
func (n *Node) handlerOf(t topic.Topic) (string, CommandHandler) {
	if t.Type == topic.DCMD {
		return "Config.OnDeviceCmd", n.cfg.OnDeviceCmd
	}
	return "Config.OnNodeCmd", n.cfg.OnNodeCmd
}

// resolvePublisher returns the identity that resolve gives, asked as a
// decision is, within Config.DecisionTimeout and the budget of abandoned
// decisions, with the context of the current connection: one that did not
// return in time, or was not asked, gives sparkplugb.IdentityFailed. On a
// delivery worker, never on the transport's goroutine.
func (n *Node) resolvePublisher(resolve mqtt.ResolveFunc) sparkplugb.PublisherIdentity {
	if resolve == nil {
		return sparkplugb.PublisherIdentity{}
	}
	n.mu.Lock()
	ctx := n.connCtx
	n.mu.Unlock()
	var id sparkplugb.PublisherIdentity
	derr := n.decider.Decide(ctx, n.decisionTimeout, func(context.Context) { id = ident.Resolve(n.cfg.Logger, resolve) })
	if derr != nil { // id is not read: an abandoned resolver may still set it
		return sparkplugb.PublisherIdentity{Result: sparkplugb.IdentityFailed, Err: decisionErr("mqtt.ResolveFunc", derr)}
	}
	return id
}

// decisionErr returns the error of a decision of the callback name that
// Decide ended with derr.
func decisionErr(name string, derr error) error {
	switch {
	case errors.Is(derr, deliver.ErrBusy):
		return sparkplugb.ErrDecisionBusy
	case errors.Is(derr, deliver.ErrExited):
		return fmt.Errorf("sparkplugb: %s: %w", name, sparkplugb.ErrCallbackExited)
	default:
		return fmt.Errorf("%w: %w", sparkplugb.ErrDecisionEnded, derr)
	}
}

// runHandler calls handler, the command handler name, with deviceID and
// metrics, and reports rep with the outcome (reportHandled). On the delivery
// worker.
func (n *Node) runHandler(name string, handler CommandHandler, deviceID string, metrics []*pb.Payload_Metric, rep CommandReport) {
	returned := false
	defer func() {
		if !returned { // the handler ended this goroutine (runtime.Goexit)
			rep.Outcome = CommandHandlerFailed
			rep.Err = fmt.Errorf("sparkplugb: %s: %w", name, sparkplugb.ErrCallbackExited)
			n.reportHandled(rep)
		}
	}()
	fail := callback.Try(name, func() { handler(deviceID, metrics) })
	returned = true
	callback.Report(n.cfg.Logger, fail)
	rep.Outcome = CommandHandled
	if fail != nil {
		rep.Outcome, rep.Err = CommandHandlerFailed, fail
	}
	n.reportHandled(rep)
}

// authorize resolves the publisher of cmd and asks Config.AuthorizeCommand
// about it, both within one decision (DecisionTimeout, and the budget of
// abandoned decisions), and reports whether it was allowed in time; when
// not, it sets the outcome in rep. On the command lane.
func (n *Node) authorize(connGen uint64, t topic.Topic, p *pb.Payload, resolve mqtt.ResolveFunc, rep *CommandReport) bool {
	n.mu.Lock()
	ctx := n.connCtx // set by Connect before it subscribes
	n.mu.Unlock()
	var err error
	var fail *callback.Failure
	var publisher sparkplugb.PublisherIdentity
	asked := *rep      // what the decision reads: rep is the caller's again once it was abandoned
	resolving := false // under the decision's goroutine; read only after it returned
	derr := n.decider.Decide(ctx, n.decisionTimeout, func(dctx context.Context) {
		resolving = true
		publisher = ident.Resolve(n.cfg.Logger, resolve)
		resolving = false
		if dctx.Err() != nil { // the resolver took the decision's time
			return
		}
		c := n.describe(connGen, t, p, &asked, publisher)
		fail = callback.Try("Config.AuthorizeCommand", func() { err = n.cfg.AuthorizeCommand(dctx, c) })
	})
	if derr == nil {
		rep.Publisher = publisher
	}
	switch {
	case errors.Is(derr, deliver.ErrExited) && resolving:
		rep.Outcome, rep.Err = CommandDecisionFailed, decisionErr("mqtt.ResolveFunc", derr)
	case errors.Is(derr, deliver.ErrBusy), errors.Is(derr, deliver.ErrExited):
		rep.Outcome, rep.Err = CommandDecisionFailed, decisionErr("Config.AuthorizeCommand", derr)
	case derr != nil:
		rep.Outcome, rep.Err = CommandDecisionEnded, decisionErr("", derr)
	case fail != nil:
		callback.Report(n.cfg.Logger, fail)
		rep.Outcome, rep.Err = CommandDecisionFailed, fail
	case err != nil:
		rep.Outcome, rep.Err = CommandRefused, err
	default:
		n.mu.Lock()
		ended := n.gen != connGen || n.state == Disconnected || n.state == Closed || ctx.Err() != nil
		n.mu.Unlock()
		if !ended {
			return true
		}
		rep.Outcome, rep.Err = CommandDecisionEnded, sparkplugb.ErrDecisionEnded
	}
	n.cfg.Logger.Infof("%s %d refused: %v", t.Type, rep.ID, rep.Err)
	return false
}

// describe returns the Command of p for Config.AuthorizeCommand: copies of
// its metrics, with the names their aliases have in the births of this
// connection.
func (n *Node) describe(connGen uint64, t topic.Topic, p *pb.Payload, rep *CommandReport, publisher sparkplugb.PublisherIdentity) Command {
	cmd := Command{
		ID:         rep.ID,
		Connection: connGen,
		Type:       t.Type,
		DeviceID:   t.DeviceID,
		Rebirth:    rep.Rebirth,
		Metrics:    make([]CommandMetric, 0, len(p.Metrics)),
		Publisher:  publisher,
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	owner := ""
	var birth []*pb.Payload_Metric
	if t.Type == topic.NCMD {
		cmd.Born = n.born
		birth = n.birthMetrics
	} else {
		owner = t.DeviceID
		if dev := n.devices[t.DeviceID]; dev != nil && dev.Online && n.born {
			cmd.Born = true
			birth = dev.Metrics
		}
	}
	for _, m := range p.Metrics {
		cm := CommandMetric{Name: m.GetName(), Metric: proto.Clone(m).(*pb.Payload_Metric)}
		if m.Alias != nil {
			cm.Alias, cm.HasAlias = m.GetAlias(), true
			if cm.Name == "" && n.owners[cm.Alias] == owner {
				cm.Name = n.aliases[cm.Alias]
			}
		}
		if cmd.Born && cm.Name != "" {
			cm.InBirth = hasMetric(birth, cm.Name) ||
				t.Type == topic.NCMD && (cm.Name == rebirthMetricName || cm.Name == "bdSeq")
		}
		cmd.Metrics = append(cmd.Metrics, cm)
	}
	return cmd
}

// reportCommand queues rep for Config.OnCommand (report).
func (n *Node) reportCommand(rep CommandReport) {
	if n.cfg.OnCommand != nil {
		n.report("Config.OnCommand", reportSize(rep), func() { n.callReport(rep) })
	}
}

// reportHandled is reportCommand for a command whose handler has returned.
// When Close left that handler running and has stopped the worker of the
// facts since, the report is part of the call left running: it is made here.
func (n *Node) reportHandled(rep CommandReport) {
	if n.cfg.OnCommand != nil && n.facts.Stopped() {
		callback.Run(n.cfg.Logger, "Config.OnCommand", func() { n.callReport(rep) })
		return
	}
	n.reportCommand(rep)
}

// reportSize is the size of rep for report: the text of its error is counted
// for a payload that did not decode, which the publisher chose; that of an
// error of the application is application code, not called here.
func reportSize(rep CommandReport) int {
	size := deliver.FactSize(rep.DeviceID, rep.Publisher.Identity.Name)
	if rep.Outcome == CommandMalformed {
		size += len(rep.Err.Error())
	}
	return size
}

// resolverSize is what a notification holds more that keeps the
// mqtt.ResolveFunc of the message of topic t with payload data until it is
// called. The runtime cannot see what that keeps, and takes it to be the
// message, as it is for a transport whose resolver reads the message it
// received.
func resolverSize(t topic.Topic, data []byte) int {
	return len(t.GroupID) + len(t.EdgeNodeID) + len(t.DeviceID) + len(data)
}

// report queues f, which calls the report name and holds about size bytes,
// for the worker of the facts. One that does not fit, or comes once Close
// has stopped the worker, is dropped and counted (SecurityEventsDropped): it
// is never called on the goroutine that found it.
func (n *Node) report(name string, size int, f func()) { n.facts.PushSized(name, size, f) }

// callReport calls Config.OnCommand with rep. On the worker of the facts,
// which guards it.
func (n *Node) callReport(rep CommandReport) { n.cfg.OnCommand(rep) }

type statePayload struct {
	Online    bool  `json:"online"`
	Timestamp int64 `json:"timestamp"`
}

// handleState handles a STATE of the primary host that arrived on connection
// connGen, and reports it to Config.OnHostState.
func (n *Node) handleState(connGen uint64, data []byte, resolve mqtt.ResolveFunc) {
	rep := HostStateReport{Connection: connGen}
	var sp statePayload
	if err := json.Unmarshal(data, &sp); err != nil {
		n.cfg.Logger.Warnf("ignoring malformed STATE payload: %v", err)
		rep.Outcome, rep.Err = HostStateMalformed, err
		n.reportHostState(rep)
		return
	}
	rep.Online, rep.Timestamp = sp.Online, sp.Timestamp

	n.mu.Lock()
	switch {
	case n.gen != connGen:
		// A STATE delivered late on a connection that a later one replaced:
		// it is not about the server of that one.
		rep.Outcome = HostStateIgnored
	case sp.Online:
		// The last online STATE received counts, not the highest timestamp
		// seen: the broker delivers the STATEs of the host in the order the
		// host published them, so a later online STATE with an earlier
		// timestamp (a clock set back) replaces one stamped ahead.
		n.hostOnlineTS = sp.Timestamp
		if n.state == WaitingForPrimaryHost {
			n.setState(Online)
		}
		rep.Outcome = HostOnline
	// The primary host went offline. Sparkplug 3.0: the node disconnects
	// from this server and starts over on the next one of its list (the same
	// one when it has only one), unless the offline STATE is older than the
	// last online one: that is the end of an earlier session of the host.
	// Close waits for the walk; none starts once Close was called.
	case n.state == Online && sp.Timestamp >= n.hostOnlineTS && !n.walking && !n.closed:
		n.walking = true
		ctx, stop := context.WithCancel(n.life)
		n.walkStop = stop
		n.owned.Go(func(r *routine.Run) { n.walkServers(ctx, r, stop, connGen) })
		rep.Outcome = HostOffline
	default:
		rep.Outcome = HostStateIgnored
	}
	n.mu.Unlock()
	// The transport's goroutine: OnState is the delivery worker's.
	n.stateDrain.Kick()
	if n.cfg.OnHostState != nil {
		// The publisher is resolved for the report, on the worker of the
		// facts, and keeps the message until then (resolverSize).
		size := deliver.FactSize()
		if resolve != nil {
			size += len(n.cfg.PrimaryHostID) + len(data)
		}
		n.report("Config.OnHostState", size, func() {
			rep.Publisher = n.resolvePublisher(resolve)
			n.cfg.OnHostState(rep)
		})
	}
}

// reportHostState queues rep, of a STATE that did not decode, for
// Config.OnHostState (report).
func (n *Node) reportHostState(rep HostStateReport) {
	if n.cfg.OnHostState != nil {
		n.report("Config.OnHostState", deliver.FactSize(rep.Err.Error()), func() { n.cfg.OnHostState(rep) })
	}
}
