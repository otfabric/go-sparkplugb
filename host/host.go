// SPDX-License-Identifier: MIT

package host

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/internal/callback"
	"github.com/otfabric/go-sparkplugb/internal/deliver"
	"github.com/otfabric/go-sparkplugb/internal/generation"
	"github.com/otfabric/go-sparkplugb/internal/ident"
	"github.com/otfabric/go-sparkplugb/internal/lock"
	"github.com/otfabric/go-sparkplugb/internal/routine"
	"github.com/otfabric/go-sparkplugb/mqtt"
	"github.com/otfabric/go-sparkplugb/payload"
	pb "github.com/otfabric/go-sparkplugb/proto"
	"github.com/otfabric/go-sparkplugb/topic"
	"google.golang.org/protobuf/proto"
)

var (
	// ErrClosed is returned by Connect on a host that Close was called on, and
	// by a Connect that Close overtook. After Close the commands return an
	// error that matches ErrClosed and ErrNotConnected.
	ErrClosed       = errors.New("sparkplugb: host closed")
	ErrNotConnected = errors.New("sparkplugb: host not connected")
)

// errClosedNotConnected is what the commands return once Close was called:
// it matches ErrClosed, and ErrNotConnected, which they return while the
// host is open and not connected.
var errClosedNotConnected = fmt.Errorf("%w: %w", ErrClosed, ErrNotConnected)

// errConnectEnded is the error of a Connect whose connection ended before it
// was set up: Disconnect, a lost connection, or a later Connect.
var errConnectEnded = fmt.Errorf("sparkplugb: connect: connection ended: %w", mqtt.ErrConnectionLost)

type State uint8

const (
	Disconnected State = iota
	Connecting
	Connected
	Closed
)

var stateStrings = [...]string{"disconnected", "connecting", "connected", "closed"}

func (s State) String() string {
	if int(s) < len(stateStrings) {
		return stateStrings[s]
	}
	return "unknown"
}

// StateHandler is called with each transition of the host's state, in the
// order of the transitions and one call at a time, after the host has
// released its locks: on the goroutine that made the transition (the
// caller of Connect, Disconnect or Close, or the transport's when the
// connection is lost), or on one that was delivering an earlier transition
// when it was made. It may call the host, Close and Connect included; a
// transition such a call makes is delivered after the handler returns.
// Disconnected after Disconnect, or after a Connect that failed, is
// delivered once the host has ended the connection, so a Connect from the
// handler is not ended with it. A handler that does not return normally is
// logged with its stack, and the host goes on.
type StateHandler func(old, new State)

// NodeHandler is called with the metrics of an NBIRTH or NDATA, DeviceHandler
// with those of a DBIRTH or DDATA, NodeEventHandler for an NDEATH and
// DeviceEventHandler for a DDEATH. They are called on the transport's
// goroutine, without a lock of the host held, so they may call the host;
// the next message waits until they return, so they should not block. The
// metrics are the handler's: the host keeps copies of what it stores. A
// handler that does not return normally is logged with its stack, and the
// host goes on with the next message.
type NodeHandler func(groupID, nodeID string, metrics []*pb.Payload_Metric)
type DeviceHandler func(groupID, nodeID, deviceID string, metrics []*pb.Payload_Metric)
type NodeEventHandler func(groupID, nodeID string)
type DeviceEventHandler func(groupID, nodeID, deviceID string)

type Config struct {
	HostID    string
	BrokerURL string
	ClientID  string

	ServerURLs []string

	// Username and Password log in to every broker. A Password needs a
	// Username. They are passed to the transport and never logged; use TLS,
	// since MQTT carries them in clear.
	Username string
	Password string

	ReorderTimeout time.Duration

	// SessionChecks makes stricter checks on the data messages of every edge
	// node around its NBIRTH, beyond what Sparkplug asks for: they drop a
	// message of the session that ended instead of applying it to the new
	// one, and drop valid messages of edge nodes that do not meet their
	// assumptions. None by default; see sparkplugb.SessionChecks.
	SessionChecks sparkplugb.SessionChecks
	// SessionChecksFor, when set, returns the checks for one edge node in
	// place of SessionChecks. It is called for each NBIRTH and each data
	// message, before they are applied, with none of the runtime's locks
	// held; it must not block. If it does not return normally, SessionChecks
	// applies.
	SessionChecksFor func(groupID, edgeNodeID string) sparkplugb.SessionChecks

	Logger        sparkplugb.Logger
	Metrics       Metrics
	OnState       StateHandler
	OnNodeBirth   NodeHandler
	OnDeviceBirth DeviceHandler
	OnNodeData    NodeHandler
	OnDeviceData  DeviceHandler
	OnNodeDeath   NodeEventHandler
	OnDeviceDeath DeviceEventHandler

	// AuthorizeNode, if set, decides which edge nodes the host admits: every
	// NBIRTH, and every message of an edge node the host does not track,
	// before the host keeps anything of it, calls a handler or requests a
	// rebirth from it. See sparkplugb.NodeAuthorizer and
	// sparkplugb.NodeRequest.
	AuthorizeNode sparkplugb.NodeAuthorizer
	// DecisionTimeout bounds a decision of the application: AuthorizeNode,
	// with the publisher's resolution, and SessionChecksFor, each on the
	// lane of its edge node, which the transport's goroutine does not wait
	// for (since v0.13.0; admission.go).
	// Zero is sparkplugb.DefaultDecisionTimeout; above
	// sparkplugb.MaxDecisionTimeout, New returns an error that matches
	// sparkplugb.ErrInvalidConfig (since v0.15.0). A decision that does not
	// return in time has refused, and SessionChecksFor gives SessionChecks;
	// see sparkplugb.MaxAbandonedDecisions (since v0.11.0).
	DecisionTimeout time.Duration
	// OnNodeEvent, if set, is called with each sparkplugb.NodeEvent: the
	// decisions of AuthorizeNode, messages that do not decode, breaks of
	// sequence, bdSeq and templates, dropped messages and the rebirth requests
	// the host makes. It is called on the host's worker of the
	// facts, in the order they were found, with none of the host's
	// locks held. It may run at the same time as the callbacks of the
	// messages, OnState, the Metrics and the Logger, which do not hold it
	// however long they block (since v0.17.0; before, on the delivery worker,
	// one at a time with them). Close lets the facts left be delivered for up
	// to sparkplugb.MaxCloseDrain. It may call the host;
	// what it does changes nothing the host does.
	OnNodeEvent func(sparkplugb.NodeEvent)
}

// Format prints the Config with the Password, when set, as "[redacted]", for
// every verb of package fmt.
func (c Config) Format(f fmt.State, verb rune) {
	type config Config // without this method
	cc := config(c)
	if cc.Password != "" {
		cc.Password = "[redacted]"
	}
	_, _ = fmt.Fprintf(f, fmt.FormatString(f, verb), cc)
}

type EdgeNodeState struct {
	GroupID    string
	EdgeNodeID string
	Online     bool
	BdSeq      uint64
	LastSeq    uint64
	Metrics    map[string]*pb.Payload_Metric
	Devices    map[string]*DeviceState
	Aliases    map[uint64]string // alias -> metric name
	Stale      bool
}

type DeviceState struct {
	DeviceID string
	Online   bool
	Metrics  map[string]*pb.Payload_Metric
	Aliases  map[uint64]string
	Stale    bool
}

type App struct {
	cfg       Config
	transport mqtt.Transport

	mu            sync.RWMutex
	logs          callback.Held // log entries made with mu held, written by unlock
	state         State
	closed        bool // Close was called: Connect refuses, and one in progress ends with ErrClosed
	nodes         map[string]*EdgeNodeState
	transitions   callback.Queue[transition]      // state transitions not yet delivered (notify)
	reorderTimers map[string]*routine.Timer       // nodeKey -> pending rebirth timer
	rebirthAsked  map[string]time.Time            // nodeKey -> last rebirth request the host made itself
	rebirthMissed map[string]bool                 // nodeKey -> a request was throttled while one was pending
	rebirthOnRoom map[string]topic.Topic          // nodeKey -> its NBIRTH found no room for a decision (askRebirthsWithRoom)
	deaths        map[string]death                // nodeKey -> last NDEATH
	held          map[string][]heldMsg            // nodeKey -> messages ahead of their sequence
	sessions      map[string]*session             // nodeKey -> current session
	templates     map[string]payload.TemplateDefs // nodeKey -> template definitions of the NBIRTH
	sessionTimers map[string]*routine.Timer       // nodeKey -> pending wait for an NBIRTH
	sessionWait   time.Duration                   // sessionWait, shorter in tests
	lateBirthWait time.Duration                   // lateBirthWait, shorter in tests

	heldCount        int            // messages in held, over every node
	heldBytes        int            // their payload bytes
	heldDropped      uint64         // held messages dropped for maxHeldTotal and maxHeldBytes
	lastSweep        time.Time      // when sweep last ran
	sweepTimer       *routine.Timer // pending sweep of the held messages (armSweep)
	rebirthsInFlight int            // rebirth requests being sent (askRebirth)

	// life ends when Close is called (stop): the rebirth requests on their
	// way are sent with it, so that Close ends them, and owned has them and
	// the timers, so that Close waits for them.
	life  context.Context
	stop  context.CancelFunc
	owned routine.Group
	// ended ends once Close has disconnected the transport (end): a command
	// on its way is sent with a context that ends with it (publishCommand).
	ended context.Context
	end   context.CancelFunc

	// msgMu is held to apply a message, by the transport's goroutine or a
	// lane, one at a time; laneMu guards lanes, the messages that wait for a
	// decision of the application (admission.go), and laneBytes, their
	// payload bytes. Taken in that order, before mu.
	msgMu     sync.Mutex
	laneMu    sync.Mutex
	lanes     map[string]*lane
	laneBytes int
	laneIdle  sync.Cond // on laneMu, once set (waitLanes): broadcast when the last lane ends

	// stateMu keeps the STATE messages of a connection in order: Connect
	// holds it from its last check for Close to the STATE birth, Disconnect
	// while it publishes the STATE death, so that no birth follows the death.
	// Taken before mu. A waiter gives up with its context, Close or after
	// MaxTransportWait (transportWaits): the holder may be in a transport
	// that does not return.
	stateMu        lock.Mutex
	transportWaits atomic.Uint64

	// gen numbers the connections; connCtx ends with the connection of gen
	// (connEnd) and with Close: the context of the decisions of AuthorizeNode.
	// The goroutines, callbacks and cleanups of a connection act only while
	// it is current, and gens has its work on the transport, so that the
	// next connection takes the transport only once that work is done
	// (WaitDisconnected).
	gen     uint64
	gens    generation.Tracker
	connCtx context.Context
	connEnd context.CancelFunc
	events  callback.Queue[sparkplugb.NodeEvent] // facts not yet delivered (deliverEvents)

	// lateDropped counts the messages dropped because their connection had
	// ended or been replaced when they arrived (makeHandler).
	lateDropped atomic.Uint64
	// eventsDropped counts the facts not queued for OnNodeEvent: the queue
	// held MaxQueuedNodeEvents (event).
	eventsDropped atomic.Uint64
	// transitionsDropped counts the transitions not delivered: the queue
	// held sparkplugb.MaxQueuedTransitions (setState), or Close dropped them.
	transitionsDropped atomic.Uint64
	// eventsOff is set once Close has stopped the workers: a fact
	// found after that is not queued, and counted in eventsDropped.
	eventsOff atomic.Bool

	// The delivery workers (internal/deliver). worker (policy 1.8): the
	// callbacks of the messages, the transitions the transport's goroutine and
	// the runtime's own goroutines make, the ordinary Metrics, and the
	// Logger's entries (logq, nil without a Logger), run on it. facts
	// (policy 1.11): the security-relevant facts, for OnNodeEvent (events)
	// and Metrics.OnSessionDrop and OnHeldDrop, run on it. The decisions run on decider, within
	// decisionTimeout.
	worker          *deliver.Worker
	facts           *deliver.Worker
	eventsDrain     *deliver.Drain
	stateDrain      *deliver.Drain
	logq            *deliver.Logger
	decider         *deliver.Decider
	decisionTimeout time.Duration
	nopMetrics      bool // Metrics is NopMetrics: nothing to observe
}

// transition is a change of the host's state, for StateHandler.
type transition struct{ old, new State }

func New(transport mqtt.Transport, cfg Config) (*App, error) {
	if cfg.HostID == "" {
		return nil, errors.New("sparkplugb: HostID required")
	}
	// The STATE topic of the host: valid UTF-8, without '/', '+' or '#'.
	if _, err := topic.Parse(topic.ForState(cfg.HostID)); err != nil {
		return nil, fmt.Errorf("sparkplugb: HostID %q: %w", cfg.HostID, topic.ErrInvalidID)
	}
	if cfg.Password != "" && cfg.Username == "" {
		return nil, errors.New("sparkplugb: Password requires Username")
	}
	if cfg.DecisionTimeout > sparkplugb.MaxDecisionTimeout {
		return nil, fmt.Errorf("%w: DecisionTimeout %v is above MaxDecisionTimeout (%v)", sparkplugb.ErrInvalidConfig, cfg.DecisionTimeout, sparkplugb.MaxDecisionTimeout)
	}
	if cfg.BrokerURL == "" && len(cfg.ServerURLs) == 0 {
		return nil, errors.New("sparkplugb: BrokerURL or ServerURLs required")
	}
	if cfg.ClientID == "" {
		cfg.ClientID = fmt.Sprintf("sparkplug_host_%s", cfg.HostID)
	}
	if cfg.SessionChecks&^sparkplugb.SessionChecksAll != 0 {
		return nil, fmt.Errorf("sparkplugb: unknown SessionChecks %#x", uint8(cfg.SessionChecks&^sparkplugb.SessionChecksAll))
	}
	if cfg.Metrics == nil {
		cfg.Metrics = NopMetrics{}
	}
	cfg.Logger = callback.Logger(sparkplugb.ComponentLogger(cfg.Logger, "host"))

	life, stop := context.WithCancel(context.Background())
	ended, end := context.WithCancel(context.Background())
	a := &App{
		stateMu:       lock.New(),
		cfg:           cfg,
		transport:     transport,
		nodes:         make(map[string]*EdgeNodeState),
		reorderTimers: make(map[string]*routine.Timer),
		sessionWait:   sessionWait,
		lateBirthWait: lateBirthWait,
		life:          life,
		stop:          stop,
		ended:         ended,
		end:           end,
	}
	a.initDelivery()
	if testNew != nil {
		testNew(a)
	}
	return a, nil
}

func (a *App) Connect(ctx context.Context) error {
	url, start := "", time.Now()
	err := a.connect(ctx, &url)
	if url != "" && !a.nopMetrics {
		d := time.Since(start)
		callback.Run(a.cfg.Logger, "Metrics.OnConnect", func() { a.cfg.Metrics.OnConnect(url, d, err) })
	}
	return err
}

// connect is Connect; it sets url to the broker's once it has started to
// connect.
func (a *App) connect(ctx context.Context, url *string) error {
	a.mu.Lock()
	if a.closed {
		a.unlock()
		return ErrClosed
	}
	brokerURL := a.cfg.BrokerURL
	if brokerURL == "" && len(a.cfg.ServerURLs) > 0 {
		brokerURL = a.cfg.ServerURLs[0]
	}
	*url = brokerURL
	a.setState(Connecting)
	a.gen++
	gen := a.gen
	if a.connEnd != nil {
		a.connEnd()
	}
	a.connCtx, a.connEnd = context.WithCancel(a.life)
	a.unlock()
	a.notify()
	handler := a.makeHandler(gen)

	// The connections before this one let go of the transport first: the
	// STATE death and the Disconnect of one that ended. Otherwise that
	// Disconnect would end this connection.
	if err := a.gens.WaitBefore(ctx, gen); err != nil {
		return a.connectFailed(gen, fmt.Errorf("sparkplugb: host connect: %w", err))
	}

	ts := time.Now().UnixMilli()
	willPayload, _ := json.Marshal(statePayload{Online: false, Timestamp: ts})
	stateTopic := topic.ForState(a.cfg.HostID)

	opts := mqtt.ConnectOpts{
		BrokerURL:    brokerURL,
		ClientID:     a.cfg.ClientID,
		CleanSession: true,
		WillTopic:    stateTopic,
		WillPayload:  willPayload,
		WillQoS:      1,
		WillRetained: true,
		Username:     a.cfg.Username,
		Password:     a.cfg.Password,

		OnConnectionLost: a.makeConnLostHandler(gen),
	}
	if err := a.use(ctx, gen, func(ctx context.Context) error { return a.transport.Connect(ctx, opts) }); err != nil {
		return a.connectFailed(gen, fmt.Errorf("sparkplugb: host connect: %w", err))
	}
	if a.connEnded(gen) {
		return a.abortConnect(ctx, gen, false, errConnectEnded)
	}

	if err := a.use(ctx, gen, func(ctx context.Context) error { return ident.Subscribe(ctx, a.transport, stateTopic, 1, handler) }); err != nil {
		return a.abortConnect(ctx, gen, false, fmt.Errorf("sparkplugb: subscribe STATE: %w", err))
	}
	if a.connEnded(gen) {
		return a.abortConnect(ctx, gen, false, errConnectEnded)
	}

	if err := a.use(ctx, gen, func(ctx context.Context) error {
		return ident.Subscribe(ctx, a.transport, topic.Namespace+"/#", 1, handler)
	}); err != nil {
		return a.abortConnect(ctx, gen, false, fmt.Errorf("sparkplugb: subscribe spBv1.0/#: %w", err))
	}

	// Within ctx and until Close (ErrClosed): a Disconnect may hold it in a
	// transport that does not return.
	if err := a.stateMu.Lock(ctx, a.life.Done()); err != nil {
		return a.abortConnect(ctx, gen, false, fmt.Errorf("sparkplugb: host connect: %w", err))
	}
	if a.connEnded(gen) {
		a.stateMu.Unlock()
		return a.abortConnect(ctx, gen, false, errConnectEnded)
	}
	birthPayload, _ := json.Marshal(statePayload{Online: true, Timestamp: ts})
	if err := a.use(ctx, gen, func(ctx context.Context) error { return a.transport.Publish(ctx, stateTopic, 1, true, birthPayload) }); err != nil {
		err = a.abortConnect(ctx, gen, true, fmt.Errorf("sparkplugb: publish STATE birth: %w", err))
		a.stateMu.Unlock()
		a.notify()
		return err
	}
	a.mu.Lock()
	if a.connEndedLocked(gen) {
		a.unlock()
		// Close or Disconnect came while the birth was on its way: they
		// wait for stateMu, so the death goes out here, after the birth.
		err := a.abortConnect(ctx, gen, true, errConnectEnded)
		a.stateMu.Unlock()
		a.notify()
		return err
	}
	a.setState(Connected)
	a.unlock()
	a.stateMu.Unlock()
	a.notify()

	return nil
}

// use runs f, work of connection gen on the transport, recorded for the
// connections after it (WaitBefore), with ctx carrying that work.
func (a *App) use(ctx context.Context, gen uint64, f func(context.Context) error) error {
	w, ctx := a.gens.Begin(ctx, gen)
	defer w.End()
	return f(ctx)
}

// connectFailed ends a Connect of connection gen whose transport did not
// connect, and returns err, or ErrClosed after Close. The state goes back to
// Disconnected, unless Close, Disconnect or a later Connect has the host.
func (a *App) connectFailed(gen uint64, err error) error {
	a.mu.Lock()
	closed := a.closed
	if !closed && a.gen == gen {
		a.setState(Disconnected)
	}
	a.unlock()
	a.notify()
	if closed {
		return ErrClosed
	}
	return err
}

// connEnded reports whether the Connect of connection gen must stop: Close was
// called, or the connection ended (Disconnect, a lost connection, a later
// Connect).
func (a *App) connEnded(gen uint64) bool {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.connEndedLocked(gen)
}

// connEndedLocked is connEnded, called with a.mu held.
func (a *App) connEndedLocked(gen uint64) bool {
	return a.closed || a.gen != gen || a.state == Disconnected || a.state == Closed
}

// abortConnect ends connection gen, on which the session could not be set
// up, or that Close or Disconnect ended meanwhile, and returns err, or
// ErrClosed after Close. Left up, the connection kept its will armed and the
// host in Connecting, and the next Connect opened a second one beside it. A
// DISCONNECT discards the will, so when the STATE birth may have reached the
// broker (birthSent) the STATE death is published first: edge nodes would
// otherwise keep the host's retained STATE online. When birthSent the caller
// holds stateMu, and delivers the transitions (notify) once it has released
// it. A connection that is no longer current is left alone: the transport
// has a later one.
func (a *App) abortConnect(ctx context.Context, gen uint64, birthSent bool, err error) error {
	a.mu.Lock()
	current := a.gen == gen
	if !current || a.state == Disconnected {
		// Disconnect or a lost connection ended it first: what failed
		// since is a consequence.
		err = errConnectEnded
	}
	if current && a.state != Closed {
		a.setState(Disconnected)
		a.stopTimers()
	}
	if a.closed {
		err = ErrClosed
	}
	var w *generation.Work
	var wctx context.Context
	if current {
		w, wctx = a.gens.Begin(context.WithoutCancel(ctx), gen)
	}
	a.unlock()

	if current {
		func() {
			defer w.End()
			ctx := wctx
			if birthSent {
				deathPayload, _ := json.Marshal(statePayload{Online: false, Timestamp: time.Now().UnixMilli()})
				_ = a.transport.Publish(ctx, topic.ForState(a.cfg.HostID), 1, true, deathPayload)
			}
			_ = a.transport.Disconnect(ctx)
		}()
	}
	// Delivered once the connection has ended: a StateHandler that calls
	// Connect when the host is Disconnected starts on a transport that is
	// free, and its connection is not the one ended here.
	if !birthSent {
		a.notify()
	}
	return err
}

// Disconnect ends the connection: the host publishes its STATE death and
// disconnects the transport. The state is Disconnected from the moment it
// starts, before the STATE death and the transport's Disconnect. Disconnect
// returns, and OnState is called with Disconnected, once the host has let
// go of the transport; a Connect meanwhile, on another goroutine, waits for
// that (see WaitDisconnected).
func (a *App) Disconnect(ctx context.Context) error {
	return a.disconnect(ctx, 0)
}

// disconnect is Disconnect, of connection gen only unless gen is 0.
func (a *App) disconnect(ctx context.Context, gen uint64) error {
	held := a.lockState(ctx)
	unlockState := func() {
		if held {
			held = false
			a.stateMu.Unlock()
		}
	}
	a.mu.Lock()
	if a.state == Closed || a.state == Disconnected || gen != 0 && a.gen != gen {
		a.unlock()
		unlockState()
		return nil
	}
	a.setState(Disconnected)
	a.stopTimers()
	w, wctx := a.gens.Begin(ctx, a.gen)
	a.unlock()

	var err error
	func() {
		ctx := wctx
		defer w.End()
		ts := time.Now().UnixMilli()
		deathPayload, _ := json.Marshal(statePayload{Online: false, Timestamp: ts})
		stateTopic := topic.ForState(a.cfg.HostID)
		_ = a.transport.Publish(ctx, stateTopic, 1, true, deathPayload)
		unlockState()
		err = a.transport.Disconnect(ctx)
	}()
	a.notifyFrom(ctx) // once the connection has ended, as in abortConnect
	return err
}

// lockState takes stateMu for disconnect, within ctx and MaxTransportWait,
// and reports whether it did. Given up, counted, the STATE death goes out
// without it: a Connect holds it in a STATE birth that the transport does
// not return from, and a birth that the transport sends late is followed by
// its Disconnect.
func (a *App) lockState(ctx context.Context) bool {
	if a.stateMu.LockWithin(ctx, sparkplugb.MaxTransportWait) {
		return true
	}
	a.transportWaits.Add(1)
	a.cfg.Logger.Warnf("disconnect: the STATE birth has not returned from the transport: publishing the STATE death without waiting for it")
	return false
}

// Close disconnects the host, as Disconnect does, and closes it: Connect
// then returns ErrClosed, and a Connect in progress ends with ErrClosed and
// leaves no connection up. The commands return an error that matches
// ErrClosed and ErrNotConnected; Disconnect returns nil.
//
// A command on its way to the transport when Close is called ends with
// it: once Close has disconnected the transport, the context the transport
// has for the command ends. An error the transport returns for it comes
// back wrapped, so that it matches ErrClosed as well as the transport's
// error (with PahoTransport, mqtt.ErrConnectionLost). Close does not wait
// for the command.
//
// Close returns once the work of the host on the goroutines it started
// has ended: the rebirth requests on their way, which end with Close, and
// the timers of the host, which it stops. It does not wait for the
// application's code those goroutines run (OnNodeEvent, the Logger): a
// goroutine in such a call when Close is ready to return is left running
// and counted (DeliveryStats.CallbacksAbandoned, CallbacksLeftRunning;
// since v0.15.0), and once the call returns it sends nothing and ends (since
// v0.11.0; before, Close waited for it). When ctx ends before the host's
// own work, Close stops waiting and returns an error that matches ctx's. A
// message the transport delivers after Close, or after Disconnect, is
// dropped: it changes nothing and reaches no callback.
//
// Close calls no callback on its caller's goroutine. The delivery workers
// call what was queued before Close and what Close makes, each in order: one
// the callbacks of the messages, the transitions (OnState and
// Metrics.OnStateChange with Disconnected and Closed), the ordinary Metrics
// and the Logger's entries, the
// other the security-relevant facts (OnNodeEvent, Metrics.OnSessionDrop, OnHeldDrop).
// Close waits for both, together for up to sparkplugb.MaxCloseDrain, within
// ctx; a callback called from one of them that calls Close is not waited
// for, and what the other one has queued is delivered (since v0.17.0;
// before, there was one worker for both). What is still queued then is
// dropped and counted (DeliveryStats, NodeEventsDropped), and a callback still running is left
// running and counted (DeliveryStats.CallbacksAbandoned), one of each worker
// at most. A callback called from a delivery worker of another runtime that
// calls Close is not told apart from one of this runtime's worker of the
// same kind: while that one delivers, Close does not wait for it either, and
// counts what that leaves. Once Close has
// returned, neither the host's goroutines nor the transport's call a
// callback, but one left running: what they find is dropped and counted
// (since v0.12.0; before, Close called the transitions, the facts and the
// Logger on its caller's goroutine and waited for them without bound, and
// dropped what was queued, and the facts and log entries found after Close
// were delivered on the goroutine that found them).
//
// Close is safe to call more than once and from several goroutines: the
// first call closes the host, the others return nil at once.
func (a *App) Close(ctx context.Context) error {
	a.mu.Lock()
	if a.closed {
		a.unlock()
		return nil
	}
	a.closed = true
	if a.sweepTimer != nil {
		a.sweepTimer.Stop()
		a.sweepTimer = nil
	}
	a.unlock()
	a.stop()

	// The application's code that closing makes (OnState with Disconnected
	// and Closed, OnNodeEvent, the Logger) goes to the delivery workers, not
	// to the caller of Close: Close waits for both within one
	// MaxCloseDrain.
	err := a.Disconnect(routine.Queued(ctx))
	// After the transport was disconnected: a transport that ends a publish
	// with the connection returns that error for a command on its way.
	a.end()
	a.mu.Lock()
	a.setState(Closed)
	a.stopTimers() // also those armed after the connection was lost
	a.unlock()
	drain, cancel := context.WithTimeout(ctx, sparkplugb.MaxCloseDrain)
	defer cancel()
	a.stateDrain.Kick()
	a.worker.Settle(drain)
	a.facts.Settle(drain)
	abandoned, werr := a.owned.Wait(ctx)
	if abandoned > 0 {
		a.cfg.Logger.Warnf("close: %d goroutines left running in application code", abandoned)
	}
	a.eventsDrain.Kick() // the facts found meanwhile
	a.worker.Settle(drain)
	a.facts.Settle(drain)
	a.worker.Stop() // what it has not delivered is dropped, counted
	a.facts.Stop()
	a.transitionsDropped.Add(uint64(a.transitions.DiscardIdle()))
	a.eventsOff.Store(true)
	a.eventsDropped.Add(uint64(a.events.Discard()))
	if a.logq != nil {
		a.logq.Discard()
	}
	if err == nil && werr != nil {
		err = fmt.Errorf("sparkplugb: close: %w", werr)
	}
	return err
}

func (a *App) SendNodeCommand(ctx context.Context, groupID, nodeID string, metrics []*pb.Payload_Metric) error {
	a.mu.RLock()
	if a.closed {
		a.mu.RUnlock()
		return errClosedNotConnected
	}
	if a.state != Connected {
		a.mu.RUnlock()
		return ErrNotConnected
	}
	a.mu.RUnlock()

	p := &pb.Payload{Metrics: metrics}
	ts := uint64(time.Now().UnixMilli())
	p.Timestamp = &ts

	b, err := payload.Encode(p)
	if err != nil {
		return fmt.Errorf("sparkplugb: encode NCMD: %w", err)
	}

	t := topic.Topic{
		GroupID:    groupID,
		Type:       topic.NCMD,
		EdgeNodeID: nodeID,
	}.String()

	return a.publishCommand(ctx, t, b)
}

// publishCommand hands a command to the transport, with a context that
// also ends once Close has disconnected the transport. The error of a
// command on its way when Close was called matches ErrClosed as well as the
// transport's error.
func (a *App) publishCommand(ctx context.Context, t string, b []byte) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(a.ended, cancel)()
	err := a.transport.Publish(ctx, t, 0, false, b)
	if err != nil && a.life.Err() != nil {
		return fmt.Errorf("%w: %w", ErrClosed, err)
	}
	return err
}

func (a *App) SendDeviceCommand(ctx context.Context, groupID, nodeID, deviceID string, metrics []*pb.Payload_Metric) error {
	a.mu.RLock()
	if a.closed {
		a.mu.RUnlock()
		return errClosedNotConnected
	}
	if a.state != Connected {
		a.mu.RUnlock()
		return ErrNotConnected
	}
	a.mu.RUnlock()

	p := &pb.Payload{Metrics: metrics}
	ts := uint64(time.Now().UnixMilli())
	p.Timestamp = &ts

	b, err := payload.Encode(p)
	if err != nil {
		return fmt.Errorf("sparkplugb: encode DCMD: %w", err)
	}

	t := topic.Topic{
		GroupID:    groupID,
		Type:       topic.DCMD,
		EdgeNodeID: nodeID,
		DeviceID:   deviceID,
	}.String()

	return a.publishCommand(ctx, t, b)
}

func (a *App) RequestRebirth(ctx context.Context, groupID, nodeID string) error {
	return a.SendNodeCommand(ctx, groupID, nodeID, []*pb.Payload_Metric{
		payload.RebirthMetric(true),
	})
}

// GetNode returns a snapshot of what is known about an edge node, or nil.
// The snapshot is a copy: it does not change as messages arrive, and reading
// it needs no locking.
func (a *App) GetNode(groupID, nodeID string) *EdgeNodeState {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.nodes[nodeKey(groupID, nodeID)].clone()
}

// Nodes returns a snapshot of every edge node known, as GetNode does.
func (a *App) Nodes() []*EdgeNodeState {
	a.mu.RLock()
	defer a.mu.RUnlock()
	out := make([]*EdgeNodeState, 0, len(a.nodes))
	for _, n := range a.nodes {
		out = append(out, n.clone())
	}
	return out
}

// State returns the state of the host. After Disconnect or Close, or a
// callback that called runtime.Goexit, the host is Disconnected from the
// moment the connection starts to end, while it still publishes its STATE
// death and disconnects the transport; WaitDisconnected returns once that is
// done. Connect waits for it on its own.
func (a *App) State() State {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.state
}

// WaitDisconnected returns nil once the host is Disconnected or Closed and
// has let go of the transport: the STATE death of the connection that ended
// handed to the transport and the transport's Disconnect returned. It
// returns ctx.Err() if ctx ends first, and waits for as long as the host is
// connecting or connected.
//
// Connect waits for the same before it opens a connection, so a Connect
// right after the host became Disconnected does not have the end of the
// previous connection end the new one. WaitDisconnected is for a program
// that wants to know when the transport is free without connecting. It may
// return before OnState is called with Disconnected.
func (a *App) WaitDisconnected(ctx context.Context) error {
	for {
		ch := a.gens.Changed()
		a.mu.RLock()
		s := a.state
		a.mu.RUnlock()
		if (s == Disconnected || s == Closed) && a.gens.Idle() {
			return nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// ResolveAlias resolves a metric alias for a given edge node.
func (a *App) ResolveAlias(groupID, nodeID string, alias uint64) (string, bool) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	ns := a.nodes[nodeKey(groupID, nodeID)]
	if ns == nil {
		return "", false
	}
	if name, ok := ns.Aliases[alias]; ok {
		return name, true
	}
	for _, ds := range ns.Devices {
		if name, ok := ds.Aliases[alias]; ok {
			return name, true
		}
	}
	return "", false
}

// makeConnLostHandler returns the OnConnectionLost of connection gen: the
// end of a connection that a later one replaced is not the end of that one.
func (a *App) makeConnLostHandler(gen uint64) func(error) {
	return func(err error) {
		a.mu.Lock()
		if a.gen != gen || a.state == Closed || a.state == Disconnected {
			a.unlock()
			return
		}
		a.stopTimers()
		a.setState(Disconnected)
		a.unlock()
		// The transport's goroutine: OnState is the delivery worker's.
		a.stateDrain.Kick()
		a.cfg.Logger.Warnf("transport lost: %v", err)
	}
}

// setState changes the state and queues the transition for notify, which
// the caller runs once it holds none of the host's locks. Called with a.mu
// held.
func (a *App) setState(s State) {
	old := a.state
	a.state = s
	if (s == Disconnected || s == Closed) && a.connEnd != nil {
		a.connEnd() // the decisions of the connection end
	}
	if old != s {
		a.worker.Keep(s != Disconnected && s != Closed)
		a.facts.Keep(s != Disconnected && s != Closed)
		if a.transitions.PushNewest(transition{old, s}, sparkplugb.MaxQueuedTransitions) {
			a.transitionsDropped.Add(1)
		}
		a.gens.Kick() // WaitDisconnected
	}
}

// notify delivers the queued state transitions to Metrics.OnStateChange and
// OnState, in order, and logs each one after them: a Logger that ends its
// goroutine with runtime.Goexit loses only its entry. Called with none of the
// host's locks held, which the Logger, application code too, needs as well.
func (a *App) notify() {
	a.transitions.Deliver(func(tr transition) {
		callback.Run(a.cfg.Logger, "Metrics.OnStateChange", func() { a.cfg.Metrics.OnStateChange(tr.old, tr.new) })
		if a.cfg.OnState != nil {
			callback.Run(a.cfg.Logger, "Config.OnState", func() { a.cfg.OnState(tr.old, tr.new) })
		}
		a.cfg.Logger.Infof("host state: %s -> %s", tr.old, tr.new)
	})
}

type statePayload struct {
	Online    bool  `json:"online"`
	Timestamp int64 `json:"timestamp"`
}

// apply applies the message t, admitted: with birthChecks, the
// SessionChecks of the session an NBIRTH starts. Called with msgMu held, by
// the transport's goroutine or a lane (admission.go); it runs none of the
// application's code.
func (a *App) apply(t topic.Topic, data []byte, birthChecks sparkplugb.SessionChecks) {
	switch t.Type {
	case topic.STATE:
		return
	case topic.NBIRTH:
		a.handleNBIRTH(t, data, birthChecks)
		a.drain(t)
	case topic.NDEATH:
		a.handleNDEATH(t, data)
	case topic.DBIRTH, topic.DDEATH, topic.NDATA, topic.DDATA:
		if a.hold(t, data) {
			return
		}
		a.dispatch(t, data)
		a.drain(t)
	}
}

func (a *App) dispatch(t topic.Topic, data []byte) {
	switch t.Type {
	case topic.DBIRTH:
		a.handleDBIRTH(t, data)
	case topic.DDEATH:
		a.handleDDEATH(t, data)
	case topic.NDATA:
		a.handleNDATA(t, data)
	case topic.DDATA:
		a.handleDDATA(t, data)
	}
}

// maxHeld is how many messages per edge node are held for reordering.
const maxHeld = 256

// heldMsg is a message that arrived ahead of its sequence number, or behind
// it (nextSession): a message of the edge node's next session that the broker
// delivered before that session's NBIRTH.
type heldMsg struct {
	t           topic.Topic
	seq         uint64
	data        []byte
	ts          uint64 // payload timestamp
	at          time.Time
	nextSession bool
}

// session is the current session of an edge node, as far as its NBIRTH tells:
// messages carry no session number but bdSeq in the births and deaths.
type session struct {
	birthTS uint64    // payload timestamp of the NBIRTH
	bornAt  time.Time // when the NBIRTH arrived
	applied []heldMsg // the last messages applied to this session
	// checks are the SessionChecks of the session: Config.SessionChecksFor's
	// answer when its NBIRTH was admitted, or Config.SessionChecks (since
	// v0.13.0; before, SessionChecksFor was asked for every message).
	checks sparkplugb.SessionChecks
}

// maxApplied is how many applied messages a session keeps, for the next
// NBIRTH to take back what was its own (see handleNBIRTH).
const maxApplied = 32

func (s *session) remember(m heldMsg) {
	if s == nil || len(m.data) > maxHeldBytes {
		return // a message that could not be held again is not kept for it
	}
	if len(s.applied) == maxApplied {
		s.applied = append(s.applied[:0], s.applied[1:]...)
	}
	s.applied = append(s.applied, m)
}

// hold keeps a message that cannot be applied yet: one from an edge node
// whose NBIRTH has not arrived, or one ahead of the next sequence number.
// MQTT orders messages per topic only, so a broker may deliver the messages
// of one edge node out of publishing order (NanoMQ does); they are applied in
// sequence order once the gap is filled (see drain). A rebirth is requested
// as for a message that is lost. A message behind the expected sequence
// number is held for the next session: a restarted node starts again at 0,
// and its DBIRTH may arrive before its NBIRTH. It is applied after that
// NBIRTH. When that NBIRTH does not come, a rebirth is requested (see
// expectSession): either the message is lost, or the host is ahead of the
// edge node and would otherwise hold everything it sends.
//
// A message published before the current NBIRTH, out of sequence, belongs to
// a session that has ended (see superseded). It is dropped: applied to this
// session it would take the place of a message of this session, or carry
// the sequence number past the edge node's. A message in sequence is applied
// whatever its timestamp: an edge node may stamp a DBIRTH before its NBIRTH,
// and dropping it would drop that DBIRTH at every rebirth. So is a message of
// the ending session that arrives with the seq this one expects next; the
// message of this session with that seq is then behind the sequence, and a
// rebirth follows (see expectSession, and LIMITATIONS.md).
//
// With CheckOlderInSequence, an NDATA or DDATA in sequence but published
// before the current NBIRTH is dropped too (see sparkplugb.SessionChecks).
func (a *App) hold(t topic.Topic, data []byte) bool {
	p, err := payload.Decode(data)
	if err != nil {
		return false // the handler reports it
	}
	held, dropped, trimmed := a.holdLocked(t, data, p.GetSeq(), p.GetTimestamp())
	if dropped {
		a.sessionDropped([]topic.Topic{t})
	}
	a.heldDrops(trimmed)
	return held
}

// holdLocked is hold once the message is decoded. It reports whether the
// message is held or dropped, and whether it was dropped as of a session that
// has ended, and returns the held messages it dropped to make room for it.
func (a *App) holdLocked(t topic.Topic, data []byte, seq, ts uint64) (held, dropped bool, trimmed []topic.Topic) {
	key := nodeKey(t.GroupID, t.EdgeNodeID)
	a.mu.Lock()
	defer a.unlock()
	checks := a.cfg.SessionChecks
	if s := a.sessions[key]; s != nil {
		checks = s.checks
	}
	now := time.Now()
	a.sweep(now)
	ns := a.nodes[key]
	behind := false
	if ns != nil {
		expected := (ns.LastSeq + 1) % 256
		if seq == expected {
			if checks&sparkplugb.CheckOlderInSequence != 0 && isData(t.Type) && a.superseded(key, ts) {
				a.logs.Debugf("%s: dropped %s, seq %d: in sequence, published before the NBIRTH (CheckOlderInSequence)",
					logNode(t), t.Type, seq)
				return true, true, nil
			}
			a.sessions[key].remember(heldMsg{t: t, seq: seq, data: data, ts: ts})
			return false, false, nil
		}
		if a.superseded(key, ts) {
			a.logs.Debugf("%s: dropped %s, seq %d: published before the NBIRTH",
				logNode(t), t.Type, seq)
			return true, true, nil
		}
		behind = (seq-expected+256)%256 > 128
	}
	if len(a.held[key]) >= maxHeld || len(data) > maxHeldBytes {
		return false, false, nil
	}
	trimmed = a.trimHeld(1, len(data))
	a.setHeld(key, append(a.held[key], heldMsg{t: t, seq: seq, data: data, ts: ts, at: now, nextSession: behind}))
	switch {
	case behind:
		a.expectSession(t)
	case ns == nil:
		a.unknownNode(t)
	default:
		a.validateSeq(ns, seq, t) // starts the reorder timer or requests a rebirth
	}
	return true, false, trimmed
}

// isData reports whether a message of type mt is NDATA or DDATA, the only
// messages that sparkplugb.SessionChecks drop.
func isData(mt topic.MessageType) bool {
	return mt == topic.NDATA || mt == topic.DDATA
}

// askSessionChecks returns the SessionChecks for the session that the NBIRTH
// t starts: Config.SessionChecksFor's answer, asked within the
// DecisionTimeout, or Config.SessionChecks. Called by a lane (admission.go)
// with none of the runtime's locks held, never on the transport's
// goroutine.
func (a *App) askSessionChecks(t topic.Topic) sparkplugb.SessionChecks {
	checks := a.cfg.SessionChecks
	if f := a.cfg.SessionChecksFor; f != nil {
		var c sparkplugb.SessionChecks
		var fail *callback.Failure
		err := a.decider.Decide(a.life, a.decisionTimeout, func(context.Context) {
			fail = callback.Try("Config.SessionChecksFor", func() { c = f(t.GroupID, t.EdgeNodeID) })
		})
		switch {
		case err != nil:
			a.logWarn("Config.SessionChecksFor for %s did not return: %v: the default SessionChecks apply", logNode(t), err)
		case fail != nil:
			callback.Report(a.cfg.Logger, fail)
		default:
			checks = c
		}
	}
	return checks
}

// sessionDropped reports the messages dropped as of a session that has ended
// to the Metrics, when they implement sparkplugb.SessionDropMetrics. Called
// with none of the runtime's locks held.
func (a *App) sessionDropped(ts []topic.Topic) {
	if a.cfg.OnNodeEvent != nil {
		for _, t := range ts {
			a.eventErr(sparkplugb.EventSessionDrop, t, nil)
		}
	}
	m, ok := a.cfg.Metrics.(sparkplugb.SessionDropMetrics)
	if !ok {
		return
	}
	for _, t := range ts {
		if !a.nopMetrics {
			a.observeDrop("Metrics.OnSessionDrop", t, func() { m.OnSessionDrop(t.GroupID, t.EdgeNodeID, t.Type.String()) })
		}
	}
}

// heldDrops reports the held messages dropped to keep the held messages
// within maxHeldTotal and maxHeldBytes to the Metrics, when they implement
// sparkplugb.HeldDropMetrics. Called with none of the runtime's locks held.
func (a *App) heldDrops(ts []topic.Topic) {
	if len(ts) == 0 {
		return
	}
	if a.cfg.OnNodeEvent != nil {
		for _, t := range ts {
			a.eventErr(sparkplugb.EventHeldDrop, t, nil)
		}
	}
	m, ok := a.cfg.Metrics.(sparkplugb.HeldDropMetrics)
	if !ok {
		return
	}
	for _, t := range ts {
		if !a.nopMetrics {
			a.observeDrop("Metrics.OnHeldDrop", t, func() { m.OnHeldDrop(t.GroupID, t.EdgeNodeID, t.Type.String()) })
		}
	}
}

// maxHeldTotal and maxHeldBytes bound the messages held for reordering over
// every edge node, known or not, by count and by payload bytes. When a
// message would pass either, the oldest held message is dropped; a message
// larger than maxHeldBytes by itself is not held.
const (
	maxHeldTotal = 4096
	maxHeldBytes = 8 << 20
)

// setHeld sets the held messages of key, keeping heldCount and heldBytes,
// and deletes the key when none is left. Called with a.mu held.
func (a *App) setHeld(key string, msgs []heldMsg) {
	old := a.held[key]
	a.heldCount += len(msgs) - len(old)
	a.heldBytes += heldSize(msgs) - heldSize(old)
	if len(msgs) == 0 {
		delete(a.held, key)
		return
	}
	if a.held == nil {
		a.held = make(map[string][]heldMsg)
	}
	a.held[key] = msgs
	a.armSweep()
}

func heldSize(msgs []heldMsg) int {
	n := 0
	for i := range msgs {
		n += len(msgs[i].data)
	}
	return n
}

// trimHeld drops the held messages that arrived first, of any edge node,
// until n more messages of size payload bytes in all fit maxHeldTotal and
// maxHeldBytes, and returns the topics of those it dropped, for heldDrops. It
// sorts the held messages once, however many it drops. Called with a.mu
// held, size at most maxHeldBytes.
func (a *App) trimHeld(n, size int) (dropped []topic.Topic) {
	fits := func(count, bytes int) bool { return count+n <= maxHeldTotal && bytes+size <= maxHeldBytes }
	if fits(a.heldCount, a.heldBytes) {
		return nil
	}
	type ref struct {
		key string
		i   int
		at  time.Time
	}
	refs := make([]ref, 0, a.heldCount)
	for key, msgs := range a.held {
		for i := range msgs {
			refs = append(refs, ref{key, i, msgs[i].at})
		}
	}
	slices.SortFunc(refs, func(x, y ref) int {
		if c := x.at.Compare(y.at); c != 0 {
			return c
		}
		if c := strings.Compare(x.key, y.key); c != 0 {
			return c
		}
		return cmp.Compare(x.i, y.i)
	})
	drop := make(map[string]map[int]bool)
	count, bytes := a.heldCount, a.heldBytes
	for _, r := range refs {
		if fits(count, bytes) {
			break
		}
		m := a.held[r.key][r.i]
		count, bytes = count-1, bytes-len(m.data)
		if drop[r.key] == nil {
			drop[r.key] = make(map[int]bool)
		}
		drop[r.key][r.i] = true
		a.heldDropped++
		dropped = append(dropped, m.t)
		a.logs.Debugf("%q: dropped a held %s, seq %d: %d messages, %d bytes held",
			r.key, m.t.Type, m.seq, count, bytes)
	}
	for key, idx := range drop {
		msgs := a.held[key]
		kept := make([]heldMsg, 0, len(msgs)-len(idx))
		for i := range msgs {
			if !idx[i] {
				kept = append(kept, msgs[i])
			}
		}
		a.setHeld(key, kept)
	}
	return dropped
}

// rehold holds msgs, applied to the session that an NBIRTH of key just
// ended, again for the new session, ahead of the messages held for it, within
// the bounds of every held message: those that would pass maxHeld or
// maxHeldBytes by themselves are left out, and the oldest held messages make
// room for the others; it returns the topics of those, for heldDrops. Called
// with a.mu held.
func (a *App) rehold(key string, msgs []heldMsg) (trimmed []topic.Topic) {
	room := maxHeld - len(a.held[key])
	var ours []heldMsg
	size := 0
	for _, m := range msgs {
		if len(ours) >= room {
			break
		}
		if size+len(m.data) > maxHeldBytes {
			continue
		}
		ours = append(ours, m)
		size += len(m.data)
	}
	if len(ours) == 0 {
		return nil
	}
	trimmed = a.trimHeld(len(ours), size)
	a.setHeld(key, append(ours, a.held[key]...)) // on a tie, drain takes the held one
	return trimmed
}

// armSweep makes sure a sweep follows when the oldest held message has
// waited heldMaxAge, also when no message comes to run it: a held message
// stays at most heldMaxAge and sweepInterval. Called with a.mu held.
func (a *App) armSweep() {
	if a.sweepTimer != nil || a.heldCount == 0 || a.closed {
		return
	}
	oldest := time.Now()
	for _, msgs := range a.held {
		for i := range msgs {
			if msgs[i].at.Before(oldest) {
				oldest = msgs[i].at
			}
		}
	}
	wait := max(time.Until(oldest.Add(heldMaxAge+time.Millisecond)), sweepInterval)
	a.sweepTimer = a.owned.AfterFunc(wait, a.sweepHeld)
}

// sweepHeld is the sweep armSweep schedules.
func (a *App) sweepHeld(r *routine.Run) {
	a.mu.Lock()
	defer a.unlock()
	a.lastSweep = time.Time{}
	a.sweep(time.Now()) // with sweepTimer set, setHeld does not arm another
	a.sweepTimer = nil
	a.armSweep()
}

// sweepInterval is how often sweep runs, at most.
const sweepInterval = time.Second

// sweep drops the held messages of every edge node that waited longer than
// heldMaxAge, and forgets the rebirth requests, throttled requests and
// deaths whose time has passed, so that edge nodes that send nothing more
// leave nothing behind. It runs at most once per sweepInterval. Called with
// a.mu held.
func (a *App) sweep(now time.Time) {
	if now.Sub(a.lastSweep) < sweepInterval {
		return
	}
	a.lastSweep = now
	for key, msgs := range a.held {
		var kept []heldMsg
		for i := range msgs {
			if now.Sub(msgs[i].at) <= heldMaxAge {
				kept = append(kept, msgs[i])
			}
		}
		if len(kept) < len(msgs) {
			a.setHeld(key, kept)
		}
	}
	for key, at := range a.rebirthAsked {
		if now.Sub(at) >= rebirthInterval {
			delete(a.rebirthAsked, key)
		}
	}
	for key := range a.rebirthMissed {
		if _, pending := a.rebirthAsked[key]; !pending && a.nodes[key] == nil {
			delete(a.rebirthMissed, key)
		}
	}
	for key, d := range a.deaths {
		if now.Sub(d.at) > a.lateBirthWait {
			delete(a.deaths, key)
		}
	}
}

// heldMaxAge is how long a held message may wait for the gap before it.
const heldMaxAge = 30 * time.Second

// superseded reports whether a message with payload timestamp ts was
// published before the NBIRTH of the edge node's current session, so by an
// earlier session: Sparkplug has the timestamp be the time of publishing, and
// the edge node's clock stamps both. Only for heldMaxAge after the NBIRTH: a
// late message is late by that much at most, and an edge node whose clock
// goes back must not lose messages for longer. A message without a timestamp
// is not judged. Called with a.mu held.
func (a *App) superseded(key string, ts uint64) bool {
	s, ok := a.sessions[key]
	return ok && ts != 0 && ts < s.birthTS && time.Since(s.bornAt) <= heldMaxAge
}

// expectSession gives the NBIRTH that a message behind the expected sequence
// number announces time to arrive, and requests a rebirth when it does not.
// Called with a.mu held.
func (a *App) expectSession(t topic.Topic) {
	key := nodeKey(t.GroupID, t.EdgeNodeID)
	if _, pending := a.sessionTimers[key]; pending || a.closed {
		return // Close stops the timers and waits for them: none is armed after it
	}
	if a.sessionTimers == nil {
		a.sessionTimers = make(map[string]*routine.Timer)
	}
	a.sessionTimers[key] = a.owned.AfterFunc(a.sessionWait, func(r *routine.Run) {
		defer a.eventsDrain.Kick()
		a.mu.Lock()
		defer a.unlock()
		if _, pending := a.sessionTimers[key]; !pending {
			return
		}
		delete(a.sessionTimers, key)
		a.askRebirth(t, sparkplugb.RebirthNoBirth, "message behind the sequence, no NBIRTH followed")
	})
}

// stopTimers ends every pending rebirth request: the waits for a missing
// sequence number and the waits for a NBIRTH. Called with a.mu held.
func (a *App) stopTimers() {
	for k, t := range a.reorderTimers {
		t.Stop()
		delete(a.reorderTimers, k)
	}
	for k, t := range a.sessionTimers {
		t.Stop()
		delete(a.sessionTimers, k)
	}
}

// drain applies the held messages of the edge node that are next in
// sequence, one after the other, and drops those that waited too long.
func (a *App) drain(t topic.Topic) {
	key := nodeKey(t.GroupID, t.EdgeNodeID)
	for {
		a.mu.Lock()
		ns, held := a.nodes[key], a.held[key]
		if ns == nil || len(held) == 0 {
			a.unlock()
			return
		}
		expected := (ns.LastSeq + 1) % 256
		var (
			next  *heldMsg
			kept  = make([]heldMsg, 0, len(held))
			found bool
		)
		for i := range held {
			if !held[i].nextSession && held[i].seq == expected && (next == nil || held[i].ts >= next.ts) {
				next, found = &held[i], true // the latest of a seq sent twice
			}
		}
		for i := range held {
			switch {
			case &held[i] == next:
			case time.Since(held[i].at) > heldMaxAge:
			default:
				kept = append(kept, held[i])
			}
		}
		a.setHeld(key, kept)
		if found {
			a.sessions[key].remember(*next)
		} else {
			for i := range kept {
				if !kept[i].nextSession && (kept[i].seq-expected+256)%256 > 128 {
					a.expectSession(t) // two sessions shared this seq
					break
				}
			}
		}
		a.unlock()
		if !found {
			return
		}
		m := *next
		a.dispatch(m.t, m.data)
	}
}

// lateBirthWait is how long after an NDEATH an NBIRTH with its bdSeq is taken
// for one the broker delivered late (see lateBirth).
const lateBirthWait = 250 * time.Millisecond

// death is the last NDEATH of an edge node.
type death struct {
	bdSeq uint64
	at    time.Time
}

func bdSeqOf(p *pb.Payload) (uint64, bool) {
	for _, m := range p.Metrics {
		if m.GetName() == "bdSeq" {
			return m.GetLongValue(), true
		}
	}
	return 0, false
}

// lateBirth reports whether an NBIRTH is of a session whose NDEATH arrived
// just before it. MQTT orders messages per topic only, so a broker may deliver
// a will ahead of a rebirth that was in flight when the edge node died; that
// NBIRTH must not bring a dead node back online. A message carries no proof
// of being late, and an edge node that restarts with the bdSeq of its NDEATH
// looks the same (srad and SparkplugNet start at 0), so only the time tells:
// a late NBIRTH follows within milliseconds, a restart takes longer. Within
// lateBirthWait of the NDEATH such an NBIRTH is dropped and a rebirth is
// requested after sessionWait, for an edge node that was that fast. died reports that the node went offline
// here: its NDEATH had a bdSeq ahead of the session the host knew, and was
// ignored until this NBIRTH matched it. Called with a.mu held.
func (a *App) lateBirth(t topic.Topic, p *pb.Payload) (late, died bool) {
	key := nodeKey(t.GroupID, t.EdgeNodeID)
	d, ok := a.deaths[key]
	if !ok {
		return false, false
	}
	if bd, has := bdSeqOf(p); !has || bd != d.bdSeq || time.Since(d.at) > a.lateBirthWait {
		delete(a.deaths, key)
		return false, false
	}
	delete(a.rebirthAsked, key) // what it answered is dropped with it
	a.expectSession(t)
	if ns := a.nodes[key]; ns != nil && ns.Online {
		setOffline(ns)
		died = true
	}
	return true, died
}

func setOffline(ns *EdgeNodeState) {
	ns.Online = false
	ns.Stale = true
	for _, dev := range ns.Devices {
		dev.Online = false
		dev.Stale = true
	}
}

func (a *App) handleNBIRTH(t topic.Topic, data []byte, checks sparkplugb.SessionChecks) {
	p, err := payload.Decode(data)
	if err != nil {
		a.logWarn("decode NBIRTH from %s: %v", logNode(t), err)
		a.eventErr(sparkplugb.EventMalformed, t, err)
		return
	}
	// The host keeps copies: the metrics of p are OnNodeBirth's.
	stored := cloneSlice(p.Metrics)
	// A template that breaks Sparkplug is reported, and the NBIRTH is still
	// applied: the invalid definitions are left out of templates.
	templates, err := payload.NewTemplateDefs(stored)
	if err != nil {
		a.logWarn("NBIRTH from %s: %v", logNode(t), err)
		a.eventErr(sparkplugb.EventInvalidTemplate, t, err)
	}

	birthMs := checks&sparkplugb.CheckBirthMillisecond != 0

	a.mu.Lock()
	if late, died := a.lateBirth(t, p); late {
		e := a.nodeEvent(sparkplugb.EventLateBirth, t)
		e.BdSeq, e.HasBdSeq = bdSeqOf(p)
		e.Seq = p.GetSeq()
		a.event(e)
		a.unlock()
		a.cfg.Logger.Debugf("%s: dropped NBIRTH: its session has ended", logNode(t))
		if died {
			a.nodeDied(t)
		}
		return
	}
	key := nodeKey(t.GroupID, t.EdgeNodeID)
	ns := &EdgeNodeState{
		GroupID:    t.GroupID,
		EdgeNodeID: t.EdgeNodeID,
		Online:     true,
		LastSeq:    p.GetSeq(),
		Metrics:    make(map[string]*pb.Payload_Metric),
		Devices:    make(map[string]*DeviceState),
		Aliases:    make(map[uint64]string),
	}
	for _, m := range stored {
		if m.GetName() == "bdSeq" {
			ns.BdSeq = m.GetLongValue()
		} else {
			ns.Metrics[m.GetName()] = m
			if m.Alias != nil {
				ns.Aliases[m.GetAlias()] = m.GetName()
			}
		}
	}
	a.nodes[key] = ns
	if a.templates == nil {
		a.templates = make(map[string]payload.TemplateDefs)
	}
	a.templates[key] = templates
	if a.sessions == nil {
		a.sessions = make(map[string]*session)
	}
	birthTS := p.GetTimestamp()
	var trimmed []topic.Topic
	if prev := a.sessions[key]; prev != nil && birthTS != 0 {
		// A message newer than this NBIRTH that the broker delivered before
		// it, whose seq happened to be the next of the session that just
		// ended, is of this session: the state it went into is gone. So is a
		// message of the same millisecond: an edge node's births share it, and
		// data can follow them that fast. Had it come before this NBIRTH, its
		// value is in the NBIRTH and its seq does not follow it. With
		// CheckBirthMillisecond, data of the same millisecond is taken for
		// the ended session's.
		var ours []heldMsg
		for _, m := range prev.applied {
			if m.ts > birthTS || m.ts == birthTS && (!birthMs || !isData(m.t.Type)) {
				m.at = time.Now()
				ours = append(ours, m)
			}
		}
		trimmed = a.rehold(key, ours)
	}
	a.sessions[key] = &session{birthTS: birthTS, bornAt: time.Now(), checks: checks}
	a.answeredRebirth(t)
	if timer, ok := a.sessionTimers[key]; ok {
		timer.Stop()
		delete(a.sessionTimers, key)
	}
	var dropped []topic.Topic
	if held := a.held[key]; len(held) > 0 {
		kept := make([]heldMsg, 0, len(held))
		for _, m := range held {
			switch {
			case a.superseded(key, m.ts): // of a session that has ended
			case birthMs && isData(m.t.Type) && birthTS != 0 && m.ts == birthTS:
				a.logs.Debugf("%s: dropped %s, seq %d: in the NBIRTH's millisecond, before it (CheckBirthMillisecond)",
					logNode(t), m.t.Type, m.seq)
			default:
				m.nextSession = false // this NBIRTH starts their session
				kept = append(kept, m)
				continue
			}
			dropped = append(dropped, m.t)
		}
		a.setHeld(key, kept)
	}
	if timer, ok := a.reorderTimers[key]; ok {
		timer.Stop()
		delete(a.reorderTimers, key)
	}
	a.unlock()
	a.sessionDropped(dropped)
	a.heldDrops(trimmed)

	if !a.nopMetrics {
		a.observe("Metrics.OnNodeBirth", func() { a.cfg.Metrics.OnNodeBirth(t.GroupID, t.EdgeNodeID) })
	}
	if a.cfg.OnNodeBirth != nil {
		a.post(t, len(data), "Config.OnNodeBirth", func() { a.cfg.OnNodeBirth(t.GroupID, t.EdgeNodeID, p.Metrics) })
	}
}

// nodeDied reports the death of the edge node of t to Metrics.OnNodeDeath
// and OnNodeDeath. Called with none of the host's locks held.
func (a *App) nodeDied(t topic.Topic) {
	if !a.nopMetrics {
		a.observe("Metrics.OnNodeDeath", func() { a.cfg.Metrics.OnNodeDeath(t.GroupID, t.EdgeNodeID) })
	}
	if a.cfg.OnNodeDeath != nil {
		a.post(t, 0, "Config.OnNodeDeath", func() { a.cfg.OnNodeDeath(t.GroupID, t.EdgeNodeID) })
	}
}

func (a *App) handleNDEATH(t topic.Topic, data []byte) {
	p, err := payload.Decode(data)
	if err != nil {
		a.logWarn("decode NDEATH from %s: %v", logNode(t), err)
		a.eventErr(sparkplugb.EventMalformed, t, err)
		return
	}

	a.mu.Lock()
	a.sweep(time.Now())
	key := nodeKey(t.GroupID, t.EdgeNodeID)
	if bd, ok := bdSeqOf(p); ok {
		if a.deaths == nil {
			a.deaths = make(map[string]death)
		}
		a.deaths[key] = death{bdSeq: bd, at: time.Now()}
	}
	ns := a.nodes[key]
	if ns != nil {
		for _, m := range p.Metrics {
			if m.GetName() == "bdSeq" {
				if m.GetLongValue() != ns.BdSeq {
					e := a.nodeEvent(sparkplugb.EventBdSeqMismatch, t)
					e.BdSeq, e.Expected, e.Seq = m.GetLongValue(), ns.BdSeq, p.GetSeq()
					a.event(e)
					a.unlock()
					a.logWarn("NDEATH bdSeq mismatch for %s: got %d, expected %d",
						logNode(t), m.GetLongValue(), ns.BdSeq)
					return
				}
			}
		}
		if !ns.Online {
			// The session already ended: the will of an edge node that
			// published its NDEATH and then disconnected with reason code
			// 0x04 (MQTT 5.0), as Sparkplug requires of it, or one delivered
			// twice. It died once.
			a.unlock()
			a.cfg.Logger.Debugf("NDEATH of %s, already offline: ignored", logNode(t))
			return
		}
		setOffline(ns)
		if s := a.sessions[key]; s != nil {
			s.applied = nil // the next NBIRTH takes back nothing of a dead session
		}
	}
	a.unlock()

	if ns != nil { // a node never born did not die
		a.nodeDied(t)
	}
}

func (a *App) handleDBIRTH(t topic.Topic, data []byte) {
	p, err := payload.Decode(data)
	if err != nil {
		a.logWarn("decode DBIRTH from %s: %v", logDevice(t), err)
		a.eventErr(sparkplugb.EventMalformed, t, err)
		return
	}

	// The host keeps copies: the metrics of p are OnDeviceBirth's.
	stored := cloneSlice(p.Metrics)
	a.mu.Lock()
	ns := a.nodes[nodeKey(t.GroupID, t.EdgeNodeID)]
	if ns == nil {
		a.unknownNode(t)
	}
	var defs payload.TemplateDefs
	if ns != nil {
		if !a.validateSeq(ns, p.GetSeq(), t) {
			a.unlock()
			return
		}
		defs = a.templates[nodeKey(t.GroupID, t.EdgeNodeID)]
		ds := &DeviceState{
			DeviceID: t.DeviceID,
			Online:   ns.Online,
			Stale:    ns.Stale, // as setOffline left the node's devices
			Metrics:  make(map[string]*pb.Payload_Metric),
			Aliases:  make(map[uint64]string),
		}
		for _, m := range stored {
			ds.Metrics[m.GetName()] = m
			if m.Alias != nil {
				ds.Aliases[m.GetAlias()] = m.GetName()
			}
		}
		ns.Devices[t.DeviceID] = ds
	}
	a.unlock()

	// The definitions of an NBIRTH are not changed once stored: they are
	// checked against without the lock.
	if ns != nil {
		if err := defs.Check(stored, true); err != nil {
			a.logWarn("DBIRTH from %s: %v", logDevice(t), err)
			a.eventErr(sparkplugb.EventInvalidTemplate, t, err)
		}
	}
	if a.cfg.OnDeviceBirth != nil {
		a.post(t, len(data), "Config.OnDeviceBirth", func() { a.cfg.OnDeviceBirth(t.GroupID, t.EdgeNodeID, t.DeviceID, p.Metrics) })
	}
}

func (a *App) handleDDEATH(t topic.Topic, data []byte) {
	p, err := payload.Decode(data)
	if err != nil {
		a.logWarn("decode DDEATH from %s: %v", logDevice(t), err)
		a.eventErr(sparkplugb.EventMalformed, t, err)
		return
	}

	a.mu.Lock()
	ns := a.nodes[nodeKey(t.GroupID, t.EdgeNodeID)]
	if ns == nil {
		a.unknownNode(t)
	}
	if ns != nil {
		if !a.validateSeq(ns, p.GetSeq(), t) {
			a.unlock()
			return
		}
		if ds, ok := ns.Devices[t.DeviceID]; ok {
			ds.Online = false
			ds.Stale = true
		}
	}
	a.unlock()

	if a.cfg.OnDeviceDeath != nil {
		a.post(t, len(data), "Config.OnDeviceDeath", func() { a.cfg.OnDeviceDeath(t.GroupID, t.EdgeNodeID, t.DeviceID) })
	}
}

func (a *App) handleNDATA(t topic.Topic, data []byte) {
	p, err := payload.Decode(data)
	if err != nil {
		a.logWarn("decode NDATA from %s: %v", logNode(t), err)
		a.eventErr(sparkplugb.EventMalformed, t, err)
		return
	}

	a.mu.Lock()
	ns := a.nodes[nodeKey(t.GroupID, t.EdgeNodeID)]
	if ns == nil {
		a.unknownNode(t)
	}
	var defs payload.TemplateDefs
	if ns != nil {
		if !a.validateSeq(ns, p.GetSeq(), t) {
			a.unlock()
			return
		}
		defs = a.templates[nodeKey(t.GroupID, t.EdgeNodeID)]
		for _, m := range p.Metrics {
			name := a.resolveMetricName(ns, m)
			if name != "" {
				ns.Metrics[name] = withBirth(ns.Metrics[name], m, name)
			}
		}
	}
	a.unlock()

	if ns != nil {
		if err := defs.Check(p.Metrics, false); err != nil {
			a.logWarn("NDATA from %s: %v", logNode(t), err)
			a.eventErr(sparkplugb.EventInvalidTemplate, t, err)
		}
	}
	if a.cfg.OnNodeData != nil {
		a.post(t, len(data), "Config.OnNodeData", func() { a.cfg.OnNodeData(t.GroupID, t.EdgeNodeID, p.Metrics) })
	}
}

func (a *App) handleDDATA(t topic.Topic, data []byte) {
	p, err := payload.Decode(data)
	if err != nil {
		a.logWarn("decode DDATA from %s: %v", logDevice(t), err)
		a.eventErr(sparkplugb.EventMalformed, t, err)
		return
	}

	a.mu.Lock()
	ns := a.nodes[nodeKey(t.GroupID, t.EdgeNodeID)]
	if ns == nil {
		a.unknownNode(t)
	}
	var defs payload.TemplateDefs
	if ns != nil {
		if !a.validateSeq(ns, p.GetSeq(), t) {
			a.unlock()
			return
		}
		defs = a.templates[nodeKey(t.GroupID, t.EdgeNodeID)]
		if ds, ok := ns.Devices[t.DeviceID]; ok {
			for _, m := range p.Metrics {
				name := a.resolveDeviceMetricName(ds, m)
				if name != "" {
					ds.Metrics[name] = withBirth(ds.Metrics[name], m, name)
				}
			}
		}
	}
	a.unlock()

	if ns != nil {
		if err := defs.Check(p.Metrics, false); err != nil {
			a.logWarn("DDATA from %s: %v", logDevice(t), err)
			a.eventErr(sparkplugb.EventInvalidTemplate, t, err)
		}
	}
	if a.cfg.OnDeviceData != nil {
		a.post(t, len(data), "Config.OnDeviceData", func() { a.cfg.OnDeviceData(t.GroupID, t.EdgeNodeID, t.DeviceID, p.Metrics) })
	}
}

// resolveMetricName returns the metric name, resolving alias if needed.
func (a *App) resolveMetricName(ns *EdgeNodeState, m *pb.Payload_Metric) string {
	if name := m.GetName(); name != "" {
		return name
	}
	if m.Alias != nil {
		if name, ok := ns.Aliases[m.GetAlias()]; ok {
			return name
		}
	}
	return ""
}

// resolveDeviceMetricName returns the metric name, resolving alias if needed.
func (a *App) resolveDeviceMetricName(ds *DeviceState, m *pb.Payload_Metric) string {
	if name := m.GetName(); name != "" {
		return name
	}
	if m.Alias != nil {
		if name, ok := ds.Aliases[m.GetAlias()]; ok {
			return name
		}
	}
	return ""
}

func (a *App) validateSeq(ns *EdgeNodeState, seq uint64, t topic.Topic) bool {
	expected := (ns.LastSeq + 1) % 256
	if seq != expected {
		if a.cfg.OnNodeEvent != nil {
			e := a.nodeEvent(sparkplugb.EventSeqGap, t)
			e.Seq, e.Expected = seq, expected
			a.event(e)
		}
		key := nodeKey(t.GroupID, t.EdgeNodeID)
		if a.cfg.ReorderTimeout > 0 {
			if _, pending := a.reorderTimers[key]; !pending && !a.closed {
				a.logs.Warnf("seq gap on %s: got %d, expected %d — waiting %v for reorder",
					logNode(t), seq, expected, a.cfg.ReorderTimeout)
				a.reorderTimers[key] = a.owned.AfterFunc(a.cfg.ReorderTimeout, func(r *routine.Run) {
					defer a.eventsDrain.Kick()
					a.mu.Lock()
					_, stillPending := a.reorderTimers[key]
					delete(a.reorderTimers, key)
					a.unlock()
					if !stillPending {
						return
					}
					a.mu.Lock()
					a.askRebirth(t, sparkplugb.RebirthReorderTimeout, "reorder timeout")
					a.unlock()
				})
			}
		} else {
			a.askRebirth(t, sparkplugb.RebirthSeqGap, fmt.Sprintf("seq gap: got %d, expected %d", seq, expected))
		}
		return false
	}
	ns.LastSeq = seq
	key := nodeKey(t.GroupID, t.EdgeNodeID)
	if timer, ok := a.reorderTimers[key]; ok {
		timer.Stop()
		delete(a.reorderTimers, key)
	}
	return true
}

// unlock releases a.mu, then writes the log entries made while it was held
// (a.logs): the Logger is application code, and runs with none of the
// runtime's locks held. Every release of a.mu taken for writing goes through
// unlock, so the entries are written by the goroutine that made them.
func (a *App) unlock() {
	logs := a.logs.Take()
	a.mu.Unlock()
	logs.Write(a.cfg.Logger)
}

// logWarn logs a warning. Called with none of the runtime's locks held; with
// a.mu held, a.logs.Warnf keeps it for unlock.
func (a *App) logWarn(format string, args ...any) {
	a.cfg.Logger.Warnf(format, args...)
}

func nodeKey(groupID, nodeID string) string {
	return groupID + "/" + nodeID
}

// logNode and logDevice name the edge node or device of t in a log entry,
// quoted: the IDs of a received topic may hold control characters.
func logNode(t topic.Topic) string { return strconv.Quote(nodeKey(t.GroupID, t.EdgeNodeID)) }

func logDevice(t topic.Topic) string {
	return strconv.Quote(nodeKey(t.GroupID, t.EdgeNodeID) + "/" + t.DeviceID)
}

// withBirth returns the data metric m as the state keeps it: under its name
// and with the datatype of the birth when m carries only an alias or no
// datatype, as Sparkplug allows after the birth. m is not modified.
func withBirth(prev, m *pb.Payload_Metric, name string) *pb.Payload_Metric {
	c := proto.Clone(m).(*pb.Payload_Metric)
	c.Name = &name
	if c.Datatype == nil && prev != nil && prev.Datatype != nil {
		dt := prev.GetDatatype()
		c.Datatype = &dt
	}
	return c
}

// clone returns a deep copy of the state, nil for nil.
func (s *EdgeNodeState) clone() *EdgeNodeState {
	if s == nil {
		return nil
	}
	c := *s
	c.Metrics = cloneMetrics(s.Metrics)
	c.Aliases = make(map[uint64]string, len(s.Aliases))
	for k, v := range s.Aliases {
		c.Aliases[k] = v
	}
	c.Devices = make(map[string]*DeviceState, len(s.Devices))
	for id, d := range s.Devices {
		dc := *d
		dc.Metrics = cloneMetrics(d.Metrics)
		dc.Aliases = make(map[uint64]string, len(d.Aliases))
		for k, v := range d.Aliases {
			dc.Aliases[k] = v
		}
		c.Devices[id] = &dc
	}
	return &c
}

// cloneSlice returns deep copies of metrics.
func cloneSlice(metrics []*pb.Payload_Metric) []*pb.Payload_Metric {
	out := make([]*pb.Payload_Metric, len(metrics))
	for i, m := range metrics {
		out[i] = proto.Clone(m).(*pb.Payload_Metric)
	}
	return out
}

func cloneMetrics(in map[string]*pb.Payload_Metric) map[string]*pb.Payload_Metric {
	out := make(map[string]*pb.Payload_Metric, len(in))
	for k, m := range in {
		out[k] = proto.Clone(m).(*pb.Payload_Metric)
	}
	return out
}

// rebirthInterval is how long a rebirth request the host makes on its own
// (a seq gap, a reorder timeout, a node whose NBIRTH has not been seen) waits for its NBIRTH: until it arrives no other request goes to
// that edge node (see answeredRebirth). A broker that reorders messages
// across topics (HiveMQ CE, NanoMQ) makes several messages in a row look out
// of sequence; one request each would make the node publish one NBIRTH
// each, a rebirth storm.
const rebirthInterval = 2 * time.Second

// sessionWait is how long a message behind the expected sequence number
// waits for an NBIRTH before a rebirth is requested. Reordering across topics
// is a matter of milliseconds: the wait only has to be longer than that, and
// short enough that the host does not sit on a stale view.
const sessionWait = 2 * time.Second

// unknownNode requests a rebirth from an edge node that sent a message
// before any NBIRTH was seen: a host joining while the node is online, or an
// NBIRTH that a broker delivered after the messages that followed it (MQTT
// orders messages per topic only). Called with a.mu held.
func (a *App) unknownNode(t topic.Topic) {
	a.askRebirth(t, sparkplugb.RebirthUnknownNode, fmt.Sprintf("%s before its NBIRTH", t.Type))
}

// askRebirth requests a rebirth from the edge node of t, at most once per
// rebirthInterval, and while fewer than maxRebirthRequests requests are on
// their way. Called with a.mu held.
func (a *App) askRebirth(t topic.Topic, why sparkplugb.RebirthReason, reason string) {
	if a.closed {
		return // Close waits for the requests on their way: none starts after it
	}
	key := nodeKey(t.GroupID, t.EdgeNodeID)
	if a.rebirthAsked == nil {
		a.rebirthAsked = make(map[string]time.Time)
	}
	rt := topic.Topic{GroupID: t.GroupID, EdgeNodeID: t.EdgeNodeID, Type: topic.NCMD}
	if last, ok := a.rebirthAsked[key]; ok && time.Since(last) < rebirthInterval {
		if a.rebirthMissed == nil {
			a.rebirthMissed = make(map[string]bool)
		}
		a.rebirthMissed[key] = true
		if a.cfg.OnNodeEvent != nil {
			e := a.nodeEvent(sparkplugb.EventRebirthNotRequested, rt)
			e.Reason = why
			a.event(e)
		}
		return
	}
	if a.rebirthsInFlight >= maxRebirthRequests {
		a.logs.Debugf("%s: %s — rebirth not requested: %d requests on their way",
			logNode(t), reason, a.rebirthsInFlight)
		if a.cfg.OnNodeEvent != nil {
			e := a.nodeEvent(sparkplugb.EventRebirthNotRequested, rt)
			e.Reason = why
			a.event(e)
		}
		return
	}
	a.rebirthAsked[key] = time.Now()
	a.rebirthsInFlight++
	a.logs.Warnf("%s: %s — requesting rebirth", logNode(t), reason)
	a.owned.Go(func(r *routine.Run) {
		defer a.eventsDrain.Kick()
		defer a.askRebirthsWithRoom() // one request less on its way
		defer func() {
			a.mu.Lock()
			a.rebirthsInFlight--
			a.unlock()
		}()
		ctx, cancel := context.WithTimeout(a.life, 5*time.Second)
		defer cancel()
		err := a.RequestRebirth(ctx, t.GroupID, t.EdgeNodeID)
		if a.cfg.OnNodeEvent != nil {
			a.mu.RLock()
			e := a.nodeEvent(sparkplugb.EventRebirthRequested, rt)
			a.mu.RUnlock()
			e.Reason, e.Err = why, err
			a.event(e)
		}
	})
}

// maxRebirthRequests bounds the rebirth requests the host sends at once,
// over every edge node: a request beyond it is not sent, and the next
// message out of sequence asks again.
const maxRebirthRequests = 16

// answeredRebirth is called with a.mu held when an NBIRTH arrives: the
// pending rebirth request, if any, is answered. A request throttled while it
// was pending is made now: its message may be a DBIRTH of this new session
// that the broker delivered before the NBIRTH, which the NBIRTH has dropped.
func (a *App) answeredRebirth(t topic.Topic) {
	key := nodeKey(t.GroupID, t.EdgeNodeID)
	delete(a.rebirthAsked, key)
	if a.rebirthMissed[key] {
		delete(a.rebirthMissed, key)
		a.askRebirth(t, sparkplugb.RebirthMissed, "out of sequence before this NBIRTH")
	}
}
