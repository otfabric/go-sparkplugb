// SPDX-License-Identifier: MIT

package edge

import (
	"context"
	"errors"
	"fmt"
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
	// ErrClosed is returned by Connect on a node that Close was called on,
	// and by a Connect that Close overtook. After Close the publishes and
	// Rebirth return an error that matches ErrClosed, and ErrNotConnected or
	// ErrNoBirth as they do on an open node that is not online or not born.
	ErrClosed       = errors.New("sparkplugb: closed")
	ErrNotConnected = errors.New("sparkplugb: not connected")
	ErrNoBirth      = errors.New("sparkplugb: birth not published")
	// ErrDuplicateID is returned by PublishBirth and PublishDeviceBirth when an
	// alias is used twice in one birth or by another part of the edge node.
	ErrDuplicateID = errors.New("sparkplugb: duplicate device or alias ID")
	// ErrAlreadyConnected is returned by Connect when the node is connecting
	// or connected: a node has one connection at a time. Disconnect it first.
	ErrAlreadyConnected = errors.New("sparkplugb: already connected")
	// ErrInvalidState is not returned by this package.
	//
	// Deprecated: operations in the wrong state return ErrNotConnected, ErrNoBirth
	// or ErrClosed. It stays for source compatibility.
	ErrInvalidState = errors.New("sparkplugb: invalid state transition")
)

// errClosedNotConnected and errClosedNoBirth are what the operations return
// once Close was called: they match ErrClosed, and the error the operation
// returns while the node is open and not connected or not born.
var (
	errClosedNotConnected = fmt.Errorf("%w: %w", ErrClosed, ErrNotConnected)
	errClosedNoBirth      = fmt.Errorf("%w: %w", ErrClosed, ErrNoBirth)
	// errConnectEnded is the error of a Connect whose connection ended
	// before the node was online: Disconnect, or a lost connection.
	errConnectEnded = fmt.Errorf("sparkplugb: connect: connection ended: %w", mqtt.ErrConnectionLost)
	// errConnectionEnded is the error of a rebirth an NCMD asked for on a
	// connection that ended before the rebirth started.
	errConnectionEnded = fmt.Errorf("sparkplugb: the connection of the request ended: %w", ErrNotConnected)
)

type State uint8

const (
	Disconnected State = iota
	Connecting
	Subscribing
	WaitingForPrimaryHost
	Online
	Closed
)

var stateStrings = [...]string{
	"disconnected", "connecting", "subscribing",
	"waiting_for_primary_host", "online", "closed",
}

func (s State) String() string {
	if int(s) < len(stateStrings) {
		return stateStrings[s]
	}
	return "unknown"
}

// StateHandler is called with each transition of the node's state, in the
// order of the transitions and one call at a time, after the node has
// released its locks: on the goroutine that made the transition (the caller
// of Connect, Disconnect or Close, the transport's for a lost connection or
// the primary host's STATE, or the node's own while it walks to another
// server), or on one that was delivering an earlier transition when it was
// made. It may call the node: PublishBirth when the state becomes Online,
// Close, or Connect after Disconnected. A transition such a call makes is
// delivered after the handler returns. Disconnected after Disconnect, or
// after a Connect that failed, is delivered once the node has ended the
// connection, so a Connect from the handler is not ended with it. A handler
// that does not return normally is logged with its stack, and the node goes
// on.
//
// The node does not publish an NBIRTH by itself: every session needs one,
// after Connect and after each walk to another server, so publish it when
// the state becomes Online.
type StateHandler func(old, new State)

// CommandHandler is called with the metrics of an NCMD (deviceID "") or a
// DCMD, on the node's delivery worker and without a lock of the node held,
// so it may call the node; the next message does not wait for it, the next
// handler does (since v0.11.0; before, it ran on the transport's goroutine,
// which waited for it). See API.md, "Callbacks". The metrics are the handler's. A handler that does not
// return normally is logged with its stack, and the node goes on.
//
// An NCMD that sets "Node Control/Rebirth" to true, by name or by the alias
// the node's birth gave it, starts a rebirth (see Rebirth); its other
// metrics, if any, go to OnNodeCmd without that one. A DCMD is passed on with
// the device ID of its topic as it is, whether or not the node published a
// DBIRTH for that device: the handler checks the ID.
type CommandHandler func(deviceID string, metrics []*pb.Payload_Metric)

type Config struct {
	GroupID    string
	EdgeNodeID string
	BrokerURL  string
	ClientID   string

	// PrimaryHostID, if set, is the Host ID whose STATE the node waits for:
	// after each connect it stays WaitingForPrimaryHost until that host's
	// online STATE arrives, which Sparkplug B 3.0 requires the host to
	// publish retained, so the broker delivers it when the node subscribes.
	// With a host that publishes STATE non-retained, a STATE sent before the
	// node subscribes is not seen, and the node waits for the next one.
	PrimaryHostID string
	ServerURLs    []string

	// Username and Password log in to every broker of the node. A Password
	// needs a Username. They are passed to the transport and never logged; use
	// TLS, since MQTT carries them in clear.
	Username string
	Password string

	Logger  sparkplugb.Logger
	Metrics Metrics
	// RetryPolicy decides whether, and after how long, a walk to another
	// server connects again after a failed attempt; nil is
	// sparkplugb.ExponentialBackoff{}, called on the walk's goroutine. A
	// configured one is a decision: it runs on a goroutine of its own,
	// waited for within DecisionTimeout (since v0.14.0), and only its own
	// answer lets the walk go on (since v0.15.0; before, the default
	// policy decided when it gave none). One that has not returned by then
	// goes on unwaited for, counted (DeliveryStats.RetryDecisionsAbandoned,
	// RetryDecisionsRunning until it returns; its late answer is ignored,
	// RetryDecisionsLate); one that panics or calls runtime.Goexit is
	// counted (RetryDecisionsFailed); while sparkplugb.MaxAbandonedDecisions
	// of them run, the next is not asked (RetryDecisionsNotAsked). Each of
	// those ends the walk, and Node.WalkErr says why. A policy that wants
	// the walk to go on when its own evaluation fails (a lookup that times
	// out, say) handles that failure itself and answers.
	RetryPolicy sparkplugb.RetryPolicy
	OnState     StateHandler
	OnNodeCmd   CommandHandler
	OnDeviceCmd CommandHandler

	// AuthorizeCommand, if set, decides every NCMD and DCMD before the node
	// acts on it: a refused command neither rebirths the node nor reaches
	// OnNodeCmd or OnDeviceCmd. See CommandAuthorizer.
	AuthorizeCommand CommandAuthorizer
	// DecisionTimeout bounds a decision: the publisher's resolution and
	// AuthorizeCommand together, on the command lane, which the transport's
	// goroutine does not wait for (since v0.13.0). Zero is
	// sparkplugb.DefaultDecisionTimeout; above sparkplugb.MaxDecisionTimeout,
	// New returns an error that matches sparkplugb.ErrInvalidConfig (since
	// v0.15.0). A command whose decision does not
	// return in time is not acted on (CommandDecisionEnded); see
	// sparkplugb.MaxAbandonedDecisions (since v0.11.0). Without
	// AuthorizeCommand it bounds the resolution of the publisher for the
	// reports, and it bounds RetryPolicy (since v0.14.0).
	DecisionTimeout time.Duration
	// OnCommand, if set, is called with the report of every NCMD and DCMD the
	// node received on the connection of its session, once the node is done
	// with it: after the handler returned, on the node's worker of the facts,
	// with none of the node's locks held. It may run at the same time as the
	// handlers, OnState, the Metrics and the Logger, and the report of a
	// command that has no handler to wait for may come before the report of
	// an earlier one (since v0.17.0; before, on the delivery worker, in the
	// order of the commands). It may call the node. What it does changes
	// nothing the node does.
	OnCommand func(CommandReport)
	// OnHostState, if set, is called with the report of every STATE of the
	// primary host the node received, after the node acted on it: on the
	// node's worker of the facts, as OnCommand is. The transitions the STATE
	// made may be delivered to OnState after it (since v0.17.0; before, they
	// were delivered first). It may call the node.
	OnHostState func(HostStateReport)

	BdSeqStore BdSeqStore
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

// BdSeqStore keeps the bdSeq of the node between runs: Connect loads the
// last one and stores the next before any will or NBIRTH carries it.
// Connect calls the store with none of the node's locks held, on a goroutine
// of its own, one call at a time per node, and waits for it within its
// context and until Close (since v0.11.0; before, it called it with the
// node's lock held), so the store may call the node. A call that does not
// return in that time fails Connect with ErrBdSeqUncertain (ErrClosed after
// Close), and the next Connect waits for it to end before it loads again,
// within its own context. A Load or Store that
// returns an error, panics or ends its goroutine with runtime.Goexit
// (testing.T.FailNow, for example) fails Connect, and leaves the node
// Disconnected. A store that implements BdSeqStoreContext gets Connect's
// context, and one that implements ConditionalBdSeqStore is written
// conditionally on the value loaded.
type BdSeqStore interface {
	Load() (uint64, error)
	Store(bdSeq uint64) error
}

type memBdSeqStore struct {
	mu    sync.Mutex
	bdSeq uint64
}

func (s *memBdSeqStore) Load() (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.bdSeq, nil
}

func (s *memBdSeqStore) Store(bdSeq uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bdSeq = bdSeq
	return nil
}

type Node struct {
	cfg       Config
	transport mqtt.Transport

	mu      sync.Mutex
	state   State
	closed  bool // Close was called: Connect refuses, and one in progress ends with ErrClosed
	bdSeq   uint64
	seq     uint64
	devices map[string]*Device
	order   []string          // device IDs in the order of their first DBIRTH
	aliases map[uint64]string // alias -> metric name
	owners  map[uint64]string // alias -> device ID, "" for the node
	born    bool
	// gen numbers the connections (generations): every Connect starts one.
	// The goroutines, callbacks and cleanups of a connection act only while
	// it is current, and gens has its work on the transport, so that the
	// next connection takes the transport only once that work is done
	// (WaitDisconnected).
	gen  uint64
	gens generation.Tracker

	// connCtx ends with the connection of gen (connEnd), and with Close: the
	// context of the decisions on its commands.
	connCtx  context.Context
	connEnd  context.CancelFunc
	commands uint64 // commands received, for Command.ID

	// life ends when Close is called (stop): the goroutines of the node wait
	// on it, so that Close ends what they wait for, and owned has them, so
	// that Close waits for them: the rebirth an NCMD asks for, and the walk
	// to another server.
	life  context.Context
	stop  context.CancelFunc
	owned routine.Group

	transitions callback.Queue[transition] // state transitions not yet delivered (notify)
	// transitionsDropped counts the transitions not delivered: the queue
	// held sparkplugb.MaxQueuedTransitions (setState), or Close dropped them.
	transitionsDropped atomic.Uint64

	// Birth state for auto-rebirth
	birthMetrics []*pb.Payload_Metric
	// templates are the template definitions of the last NBIRTH: the
	// instances of later messages must refer to them.
	templates payload.TemplateDefs

	// Server walking
	serverIdx int
	walking   bool
	walkErr   error              // why the last walk stopped reconnecting (WalkErr)
	walkStop  context.CancelFunc // ends the walk in progress: Disconnect

	// hostOnlineTS is the timestamp of the last online STATE of the primary
	// host received: an offline STATE older than it is ignored.
	hostOnlineTS int64

	// seqMu keeps the messages of a session in sequence on the wire: it is
	// held from taking a seq until the message is published, and by Rebirth
	// for its whole birth sequence, so no message of the ending session
	// follows the NBIRTH and no data goes between it and the DBIRTHs. Taken
	// before mu. A waiter gives up with its context or Close (lockSeq): the
	// holder may be in a transport that does not return.
	seqMu lock.Mutex
	// lastTS is the payload timestamp of the last message handed to the
	// transport, under seqMu: the next NBIRTH is stamped later (birthTime).
	lastTS uint64
	// published are the messages handed to the transport under seqMu, for
	// Metrics.OnPublish once seqMu is released (unlockSeq).
	published []publication
	now       func() time.Time // the clock of birthTime
	// inflight counts the publishes handed to the transport, under mu;
	// ending, the Disconnects that wait for them (no new publish starts
	// meanwhile), and inflightIdle is closed when the last one returns,
	// once one waits. transportWaits counts the waits given up
	// (DeliveryStats.TransportWaitsAbandoned).
	inflight       int
	ending         int
	inflightIdle   chan struct{}
	transportWaits atomic.Uint64
	rebirthMu      sync.Mutex
	rebirthPending bool

	// The command lane (lane.go), with Config.AuthorizeCommand: the
	// commands that wait for their decision, in order, and the bytes of
	// their payloads. laneRunning while its goroutine runs. laneMu is taken
	// after none of the node's locks.
	laneMu      sync.Mutex
	lane        []laneCmd
	laneBytes   int
	laneRunning bool
	laneIdle    sync.Cond // laneRunning became false: waitLane

	// storing is the call of the BdSeqStore under way, nil when none: one
	// at a time per node, also once a Connect abandoned it (bdseq.go).
	// storeAbandoned counts the calls a Connect stopped waiting for.
	storing        *storeCall
	storeAbandoned uint64

	// The delivery workers (internal/deliver). worker (policy 1.8): the
	// handlers of the commands, the transitions the transport's goroutine
	// and the node's own goroutines make, the ordinary Metrics, and the
	// Logger's entries (logq, nil without a Logger), run on it. facts
	// (policy 1.11): the security-relevant facts, for OnCommand, OnHostState
	// and the Metrics.OnConnect of a walk, run on it. AuthorizeCommand and the
	// publisher's resolution run on decider, within decisionTimeout, asked
	// by the command lane (lane.go) or a delivery worker.
	worker          *deliver.Worker
	facts           *deliver.Worker
	stateDrain      *deliver.Drain
	logq            *deliver.Logger
	decider         *deliver.Decider
	retryDecider    *deliver.Decider // RetryPolicy.ShouldRetry (retry.go)
	retryFailed     atomic.Uint64    // RetryPolicy calls that panicked or exited
	decisionTimeout time.Duration
	nopMetrics      bool // Metrics is NopMetrics: nothing to observe
}

// transition is a change of the node's state, for StateHandler.
type transition struct{ old, new State }

// publication is a message handed to the transport, for Metrics.OnPublish:
// its type, how long the transport's Publish took, and the error it
// returned.
type publication struct {
	mt  topic.MessageType
	d   time.Duration
	err error
}

type Device struct {
	ID      string
	Metrics []*pb.Payload_Metric
	Online  bool
}

func New(transport mqtt.Transport, cfg Config) (*Node, error) {
	if cfg.GroupID == "" || cfg.EdgeNodeID == "" {
		return nil, errors.New("sparkplugb: GroupID and EdgeNodeID are required")
	}
	if cfg.BrokerURL == "" && len(cfg.ServerURLs) == 0 {
		return nil, errors.New("sparkplugb: BrokerURL or ServerURLs required")
	}
	if cfg.Password != "" && cfg.Username == "" {
		return nil, errors.New("sparkplugb: Password requires Username")
	}
	if cfg.DecisionTimeout > sparkplugb.MaxDecisionTimeout {
		return nil, fmt.Errorf("%w: DecisionTimeout %v is above MaxDecisionTimeout (%v)", sparkplugb.ErrInvalidConfig, cfg.DecisionTimeout, sparkplugb.MaxDecisionTimeout)
	}
	for _, id := range []struct{ name, value string }{
		{"GroupID", cfg.GroupID},
		{"EdgeNodeID", cfg.EdgeNodeID},
		{"PrimaryHostID", cfg.PrimaryHostID},
	} {
		if id.value != "" && !validID(id.value) {
			return nil, fmt.Errorf("sparkplugb: %s %q: %w", id.name, id.value, topic.ErrInvalidID)
		}
	}
	if cfg.BdSeqStore == nil {
		cfg.BdSeqStore = &memBdSeqStore{}
	}
	if cfg.Metrics == nil {
		cfg.Metrics = NopMetrics{}
	}
	cfg.Logger = callback.Logger(sparkplugb.ComponentLogger(cfg.Logger, "edge"))
	if cfg.ClientID == "" {
		cfg.ClientID = fmt.Sprintf("sparkplug_%s_%s", cfg.GroupID, cfg.EdgeNodeID)
	}

	life, stop := context.WithCancel(context.Background())
	n := &Node{
		seqMu:     lock.New(),
		cfg:       cfg,
		transport: transport,
		devices:   make(map[string]*Device),
		aliases:   make(map[uint64]string),
		owners:    make(map[uint64]string),
		life:      life,
		stop:      stop,
		now:       time.Now,
	}
	n.initDelivery()
	if testNew != nil {
		testNew(n)
	}
	return n, nil
}

// Connect connects the node to its broker, or to the current server of
// ServerURLs. It returns ErrAlreadyConnected, and leaves the connection
// as it is, while the node is connecting or connected: a node has one
// connection at a time.
func (n *Node) Connect(ctx context.Context) error {
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return ErrClosed
	}
	if n.state != Disconnected {
		n.mu.Unlock()
		return ErrAlreadyConnected
	}
	// Connecting reserves the node, its bdSeq included: one Connect at a
	// time, a walk's too.
	n.setState(Connecting)
	n.gen++
	connGen := n.gen
	if n.connEnd != nil {
		n.connEnd()
	}
	n.connCtx, n.connEnd = context.WithCancel(n.life)
	n.mu.Unlock()
	n.notify(ctx)

	// Persisted before any will or NBIRTH carries it, with none of the
	// node's locks held (bdseq.go).
	bdSeq, willBytes, err := n.nextBdSeq(ctx, connGen)
	if err != nil {
		return n.connectFailed(ctx, connGen, err)
	}

	n.mu.Lock()
	if n.ended(connGen) {
		n.mu.Unlock()
		return n.connectFailed(ctx, connGen, errConnectEnded)
	}
	n.bdSeq = bdSeq
	n.mu.Unlock()
	willTopic := topic.Topic{
		GroupID:    n.cfg.GroupID,
		Type:       topic.NDEATH,
		EdgeNodeID: n.cfg.EdgeNodeID,
	}.String()

	// The connections before this one let go of the transport first: the
	// NDEATH and the Disconnect of one that ended, a publish still on its
	// way. Otherwise that Disconnect would end this connection.
	if err := n.gens.WaitBefore(ctx, connGen); err != nil {
		return n.connectFailed(ctx, connGen, fmt.Errorf("sparkplugb: connect: %w", err))
	}

	// A Connect that a callback held (OnState of a walk) past Close or
	// Disconnect connects nothing.
	n.mu.Lock()
	ended := n.ended(connGen)
	n.mu.Unlock()
	if ended {
		return n.connectFailed(ctx, connGen, errConnectEnded)
	}

	brokerURL := n.brokerURL()
	opts := mqtt.ConnectOpts{
		BrokerURL:    brokerURL,
		ClientID:     n.cfg.ClientID,
		CleanSession: true,
		WillTopic:    willTopic,
		WillPayload:  willBytes,
		WillQoS:      1,
		WillRetained: false,
		Username:     n.cfg.Username,
		Password:     n.cfg.Password,

		OnConnectionLost: n.makeConnLostHandler(connGen),
	}
	if err := n.use(ctx, connGen, func(ctx context.Context) error { return n.transport.Connect(ctx, opts) }); err != nil {
		return n.connectFailed(ctx, connGen, fmt.Errorf("sparkplugb: connect: %w", err))
	}

	if !n.advance(ctx, connGen, Subscribing) {
		return n.abortConnect(ctx, connGen, errConnectEnded)
	}

	ncmdTopic := topic.ForNCMD(n.cfg.GroupID, n.cfg.EdgeNodeID)
	if err := n.subscribe(ctx, connGen, ncmdTopic, n.makeHandler(connGen)); err != nil {
		return n.abortConnect(ctx, connGen, fmt.Errorf("sparkplugb: subscribe NCMD: %w", err))
	}

	dcmdTopic := topic.Topic{
		GroupID:    n.cfg.GroupID,
		Type:       topic.DCMD,
		EdgeNodeID: n.cfg.EdgeNodeID,
		DeviceID:   "+",
	}.String()
	if err := n.subscribe(ctx, connGen, dcmdTopic, n.makeHandler(connGen)); err != nil {
		return n.abortConnect(ctx, connGen, fmt.Errorf("sparkplugb: subscribe DCMD: %w", err))
	}

	if n.cfg.PrimaryHostID != "" {
		// Waiting before subscribing: the retained STATE can arrive before
		// Subscribe returns, and it only counts while the node waits for it.
		if !n.advance(ctx, connGen, WaitingForPrimaryHost) {
			return n.abortConnect(ctx, connGen, errConnectEnded)
		}
		stateTopic := topic.ForState(n.cfg.PrimaryHostID)
		if err := n.subscribe(ctx, connGen, stateTopic, n.makeStateHandler(connGen)); err != nil {
			return n.abortConnect(ctx, connGen, fmt.Errorf("sparkplugb: subscribe STATE: %w", err))
		}
		n.mu.Lock()
		ended := n.ended(connGen)
		n.mu.Unlock()
		if ended {
			return n.abortConnect(ctx, connGen, errConnectEnded)
		}
	} else if !n.advance(ctx, connGen, Online) {
		return n.abortConnect(ctx, connGen, errConnectEnded)
	}

	return nil
}

// use runs f, work of connection gen on the transport, recorded for the
// connections after it (WaitBefore), with ctx carrying that work.
func (n *Node) use(ctx context.Context, gen uint64, f func(context.Context) error) error {
	w, ctx := n.gens.Begin(ctx, gen)
	defer w.End()
	return f(ctx)
}

// subscribe is a Subscribe of connection gen to t at QoS 1.
func (n *Node) subscribe(ctx context.Context, gen uint64, t string, h mqtt.IdentityHandler) error {
	return n.use(ctx, gen, func(ctx context.Context) error { return ident.Subscribe(ctx, n.transport, t, 1, h) })
}

// connectFailed ends a Connect of connection gen whose transport did not
// connect, and returns err, or ErrClosed after Close. The state goes back to
// Disconnected, unless Close, Disconnect or a later Connect has it.
func (n *Node) connectFailed(ctx context.Context, gen uint64, err error) error {
	n.mu.Lock()
	closed := n.closed
	if !closed && n.gen == gen {
		n.setState(Disconnected)
	}
	n.mu.Unlock()
	n.notify(ctx)
	if closed {
		return ErrClosed
	}
	return err
}

// ended reports whether the Connect of connection gen must stop: Close was
// called, or the connection ended (Disconnect, a lost connection) and
// another may have started. Called with n.mu held.
func (n *Node) ended(gen uint64) bool {
	return n.closed || n.gen != gen || n.state == Disconnected || n.state == Closed
}

// advance moves the Connect of connection gen to state s, and reports true,
// unless Close was called or the connection ended meanwhile: then the state
// stays as Close, Disconnect or the lost connection left it.
func (n *Node) advance(ctx context.Context, gen uint64, s State) bool {
	n.mu.Lock()
	if n.ended(gen) {
		n.mu.Unlock()
		return false
	}
	n.setState(s)
	n.mu.Unlock()
	n.notify(ctx)
	return true
}

// abortConnect ends connection gen, on which the session could not be set
// up, or that Close or Disconnect ended meanwhile, and returns err, or
// ErrClosed after Close. Left up, the connection kept its will armed and the
// node between Connecting and Online, and the next Connect opened a second
// one beside it. No NBIRTH went out on it, so the node publishes no NDEATH:
// a DISCONNECT ends it, which discards the will over MQTT 3.1.1 and asks the
// broker to publish it over MQTT 5.0 (endConnection). A connection that is no
// longer current is left alone: the transport has a later one.
func (n *Node) abortConnect(ctx context.Context, gen uint64, err error) error {
	n.mu.Lock()
	current := n.gen == gen
	if !current || n.state == Disconnected {
		// Disconnect or a lost connection ended it first: what failed
		// since is a consequence.
		err = errConnectEnded
	}
	if current && n.state != Closed {
		n.setState(Disconnected)
	}
	if n.closed {
		err = ErrClosed
	}
	var w *generation.Work
	var wctx context.Context
	if current {
		w, wctx = n.gens.Begin(context.WithoutCancel(ctx), gen)
	}
	n.mu.Unlock()
	if current {
		func() {
			defer w.End()
			_ = n.endConnection(wctx)
		}()
	}
	// Delivered once the connection has ended: a StateHandler that calls
	// Connect when the node is Disconnected starts on a transport that is
	// free, and its connection is not the one ended here.
	n.notify(ctx)
	return err
}

// endConnection disconnects the transport. Over MQTT 5.0 Sparkplug requires
// the DISCONNECT of an edge node to carry the reason code "Disconnect with
// Will Message" (0x04; Sparkplug B 3.0.0, 6.4.25, printed page 93,
// tck-id-payloads-ndeath-will-message-publisher-disconnect-mqtt50), so that
// the broker publishes the will, the NDEATH, on top of the one the node
// published: endConnection asks for it when the transport can
// (mqtt.WillDisconnecter), and disconnects as before when it cannot, which
// over MQTT 3.1.1 discards the will. Every DISCONNECT of the node goes
// through it: Disconnect, Close, a walk, and a Connect that fails after the
// transport connected.
// The requirement has no exception for a connection without an NBIRTH, so
// the DISCONNECT carries 0x04 before the birth too, with no NDEATH of the
// node before it: the broker publishes the will, whose bdSeq no NBIRTH used
// (TestWillBeforeBirth).
func (n *Node) endConnection(ctx context.Context) error {
	if wd, ok := n.transport.(mqtt.WillDisconnecter); ok {
		err := wd.DisconnectWithWill(ctx)
		if !errors.Is(err, errors.ErrUnsupported) {
			return err
		}
		routine.App(ctx, func() { n.cfg.Logger.Debugf("transport cannot disconnect with will: %v", err) })
	}
	return n.transport.Disconnect(ctx)
}

// PublishBirth publishes the NBIRTH of a new session with nodeMetrics, after
// bdSeq and "Node Control/Rebirth". It sets the timestamp of a metric that
// has none. The node keeps copies of the metrics for Rebirth: a change the
// caller makes to its metrics afterwards is not published by a rebirth
// until it is sent as data, and the caller may go on using its metrics.
func (n *Node) PublishBirth(ctx context.Context, nodeMetrics []*pb.Payload_Metric) error {
	if err := n.lockSeq(ctx); err != nil {
		return err
	}
	defer n.unlockSeq(ctx)
	return n.publishBirth(ctx, nodeMetrics)
}

func (n *Node) publishBirth(ctx context.Context, nodeMetrics []*pb.Payload_Metric) error {
	n.mu.Lock()
	if n.closed || n.state != Online {
		err := n.notConnected()
		n.mu.Unlock()
		return err
	}
	// An NBIRTH starts a new session, so only its own metrics can collide.
	if err := aliasConflict(nil, "", nodeMetrics); err != nil {
		n.mu.Unlock()
		return err
	}
	// Template instances of this node and its devices refer to the
	// definitions of this NBIRTH (tck-id-topics-nbirth-templates).
	templates, err := payload.NewTemplateDefs(nodeMetrics)
	if err != nil {
		n.mu.Unlock()
		return err
	}
	n.templates = templates
	n.seq = 0
	n.born = true
	n.aliases = make(map[uint64]string)
	n.owners = make(map[uint64]string)

	// Copies for the rebirth, stamped as the NBIRTH is: the caller's
	// metrics stay the caller's.
	payload.StampMetrics(nodeMetrics)
	n.birthMetrics = cloneSlice(nodeMetrics)

	// Register aliases from birth metrics
	for _, m := range nodeMetrics {
		if m.Alias != nil {
			n.aliases[m.GetAlias()] = m.GetName()
			n.owners[m.GetAlias()] = ""
		}
	}

	seq := n.seq
	bdSeq := n.bdSeq
	n.mu.Unlock()

	birthMetrics := make([]*pb.Payload_Metric, 0, len(nodeMetrics)+2)
	birthMetrics = append(birthMetrics, payload.BdSeqMetric(bdSeq))
	// Sparkplug 3.0.0 requires "Node Control/Rebirth" in every NBIRTH, so
	// that a host knows it can ask for one. Added unless the caller has it.
	if !hasMetric(nodeMetrics, rebirthMetricName) {
		birthMetrics = append(birthMetrics, payload.RebirthMetric(false))
	}
	birthMetrics = append(birthMetrics, nodeMetrics...)

	p := payload.NewPayload(seq, birthMetrics...)
	ts := n.birthTime()
	p.Timestamp = &ts
	return n.publish(ctx, topic.NBIRTH, "", p)
}

// birthTime returns the timestamp of an NBIRTH: now, or the next millisecond
// when the last message went out in this one. A host tells a message of the
// ending session from one of the new session by timestamp only, so the
// message before an NBIRTH must be older than it, not of its millisecond
// (go-sparkplugb#24). The wait is a millisecond at most.
//
// A clock that went back is not waited for: the NBIRTH is stamped earlier
// than the message before it, and a host may take that message for one of
// the new session. Waiting would hold every publish of the node until the
// clock caught up; stamping the NBIRTH ahead of the clock would make a host
// drop the reordered messages of the new session as older than it.
// Called with seqMu held.
func (n *Node) birthTime() uint64 {
	for {
		ts := uint64(n.now().UnixMilli())
		if ts != n.lastTS {
			return ts
		}
		time.Sleep(time.Until(time.UnixMilli(int64(ts) + 1)))
	}
}

// PublishDeviceBirth publishes the DBIRTH of a device. It sets the timestamp
// of a metric that has none, and keeps copies of the metrics for Rebirth, as
// PublishBirth does. A device ID that cannot be the device segment of a
// topic, one that is empty, not valid UTF-8, or contains '/', '+' or '#',
// returns topic.ErrInvalidID, and nothing is published; so it does for
// PublishDeviceData and PublishDeviceDeath.
func (n *Node) PublishDeviceBirth(ctx context.Context, deviceID string, metrics []*pb.Payload_Metric) error {
	if err := checkDeviceID(deviceID); err != nil {
		return err
	}
	if err := n.lockSeq(ctx); err != nil {
		return err
	}
	defer n.unlockSeq(ctx)
	return n.publishDeviceBirth(ctx, deviceID, metrics)
}

// checkDeviceID returns topic.ErrInvalidID for a device ID that cannot be
// the device segment of a topic, as New does for the group and edge node
// IDs.
func checkDeviceID(deviceID string) error {
	if !validID(deviceID) {
		return fmt.Errorf("sparkplugb: device ID %q: %w", deviceID, topic.ErrInvalidID)
	}
	return nil
}

func (n *Node) publishDeviceBirth(ctx context.Context, deviceID string, metrics []*pb.Payload_Metric) error {
	n.mu.Lock()
	if n.closed || !n.born {
		err := n.noBirth()
		n.mu.Unlock()
		return err
	}
	if err := aliasConflict(n.owners, deviceID, metrics); err != nil {
		n.mu.Unlock()
		return err
	}
	if err := n.templates.Check(metrics, true); err != nil {
		n.mu.Unlock()
		return err
	}

	if _, exists := n.devices[deviceID]; !exists {
		n.devices[deviceID] = &Device{ID: deviceID}
		n.order = append(n.order, deviceID)
	}
	payload.StampMetrics(metrics)
	n.devices[deviceID].Metrics = cloneSlice(metrics)
	n.devices[deviceID].Online = true

	// Register aliases from device birth metrics
	for _, m := range metrics {
		if m.Alias != nil {
			n.aliases[m.GetAlias()] = m.GetName()
			n.owners[m.GetAlias()] = deviceID
		}
	}

	n.seq = (n.seq + 1) % 256
	seq := n.seq
	n.mu.Unlock()

	p := payload.NewPayload(seq, metrics...)
	return n.publish(ctx, topic.DBIRTH, deviceID, p)
}

// aliasConflict returns ErrDuplicateID when metrics use an alias twice, or one
// that owners gives to another part of the edge node: Sparkplug requires an
// alias to be unique across the edge node. A device repeating its own birth
// keeps its aliases.
func aliasConflict(owners map[uint64]string, owner string, metrics []*pb.Payload_Metric) error {
	seen := make(map[uint64]struct{}, len(metrics))
	for _, m := range metrics {
		if m.Alias == nil {
			continue
		}
		alias := m.GetAlias()
		if _, dup := seen[alias]; dup {
			return fmt.Errorf("sparkplugb: alias %d used twice in a birth: %w", alias, ErrDuplicateID)
		}
		seen[alias] = struct{}{}
		if prev, taken := owners[alias]; taken && prev != owner {
			return fmt.Errorf("sparkplugb: alias %d of device %q is already in use: %w", alias, owner, ErrDuplicateID)
		}
	}
	return nil
}

func (n *Node) PublishNodeData(ctx context.Context, metrics []*pb.Payload_Metric) error {
	if err := n.lockSeq(ctx); err != nil {
		return err
	}
	defer n.unlockSeq(ctx)
	return n.publishNodeData(ctx, metrics)
}

func (n *Node) publishNodeData(ctx context.Context, metrics []*pb.Payload_Metric) error {
	n.mu.Lock()
	if n.closed || !n.born {
		err := n.noBirth()
		n.mu.Unlock()
		return err
	}
	if err := n.templates.Check(metrics, false); err != nil {
		n.mu.Unlock()
		return err
	}
	n.birthMetrics = n.withCurrent(n.birthMetrics, metrics)
	n.seq = (n.seq + 1) % 256
	seq := n.seq
	n.mu.Unlock()

	payload.StampMetrics(metrics)
	p := payload.NewPayload(seq, metrics...)
	return n.publish(ctx, topic.NDATA, "", p)
}

// PublishDeviceData publishes the DDATA of a device. A device ID that
// PublishDeviceBirth refuses returns topic.ErrInvalidID, and nothing is
// published.
func (n *Node) PublishDeviceData(ctx context.Context, deviceID string, metrics []*pb.Payload_Metric) error {
	if err := checkDeviceID(deviceID); err != nil {
		return err
	}
	if err := n.lockSeq(ctx); err != nil {
		return err
	}
	defer n.unlockSeq(ctx)
	return n.publishDeviceData(ctx, deviceID, metrics)
}

func (n *Node) publishDeviceData(ctx context.Context, deviceID string, metrics []*pb.Payload_Metric) error {
	n.mu.Lock()
	if n.closed || !n.born {
		err := n.noBirth()
		n.mu.Unlock()
		return err
	}
	if err := n.templates.Check(metrics, false); err != nil {
		n.mu.Unlock()
		return err
	}
	if dev, ok := n.devices[deviceID]; ok {
		dev.Metrics = n.withCurrent(dev.Metrics, metrics)
	}
	n.seq = (n.seq + 1) % 256
	seq := n.seq
	n.mu.Unlock()

	payload.StampMetrics(metrics)
	p := payload.NewPayload(seq, metrics...)
	return n.publish(ctx, topic.DDATA, deviceID, p)
}

// PublishDeviceDeath publishes the DDEATH of a device. A device ID that
// PublishDeviceBirth refuses returns topic.ErrInvalidID, and nothing is
// published.
func (n *Node) PublishDeviceDeath(ctx context.Context, deviceID string) error {
	if err := checkDeviceID(deviceID); err != nil {
		return err
	}
	if err := n.lockSeq(ctx); err != nil {
		return err
	}
	defer n.unlockSeq(ctx)
	return n.publishDeviceDeath(ctx, deviceID)
}

func (n *Node) publishDeviceDeath(ctx context.Context, deviceID string) error {
	n.mu.Lock()
	if n.closed || !n.born {
		err := n.noBirth()
		n.mu.Unlock()
		return err
	}
	if dev, ok := n.devices[deviceID]; ok {
		dev.Online = false
	}
	n.seq = (n.seq + 1) % 256
	seq := n.seq
	n.mu.Unlock()

	p := payload.NewPayload(seq)
	return n.publish(ctx, topic.DDEATH, deviceID, p)
}

// Rebirth re-publishes the full birth sequence: NBIRTH followed by DBIRTH
// for each online device, in the order the devices were first born. It
// resets the sequence counter per the spec. Messages published meanwhile wait
// for it, and follow the births with the seq of the new session. The NBIRTH
// is stamped in a later millisecond than the message before it, unless the
// clock went back.
//
// Rebirth repeats the births of the current connection only: it returns
// ErrNoBirth, and publishes nothing, until the program has published the
// NBIRTH of the connection with PublishBirth, and a device is online when
// its DBIRTH was published on this connection and no DDEATH since. A
// rebirth that an NCMD asks for before the program's NBIRTH is not made.
func (n *Node) Rebirth(ctx context.Context) error {
	return n.rebirth(ctx, 0)
}

// rebirth is Rebirth, on connection gen only unless gen is 0.
func (n *Node) rebirth(ctx context.Context, gen uint64) error {
	if err := n.lockSeq(ctx); err != nil {
		return err
	}
	defer n.unlockSeq(ctx)
	n.mu.Lock()
	if n.closed || n.state != Online {
		err := n.notConnected()
		n.mu.Unlock()
		return err
	}
	if gen != 0 && n.gen != gen {
		n.mu.Unlock()
		return errConnectionEnded
	}
	if !n.born {
		n.mu.Unlock()
		return ErrNoBirth
	}
	birthMetrics := n.birthMetrics
	type birth struct {
		id      string
		metrics []*pb.Payload_Metric
	}
	var births []birth
	for _, id := range n.order {
		if dev := n.devices[id]; dev.Online {
			births = append(births, birth{id, dev.Metrics})
		}
	}
	n.mu.Unlock()

	if err := n.publishBirth(ctx, birthMetrics); err != nil {
		return fmt.Errorf("sparkplugb: rebirth NBIRTH: %w", err)
	}

	for _, b := range births {
		if err := n.publishDeviceBirth(ctx, b.id, b.metrics); err != nil {
			return fmt.Errorf("sparkplugb: rebirth DBIRTH %s: %w", b.id, err)
		}
	}
	return nil
}

// Disconnect ends the session and the connection: the node publishes its
// NDEATH, when it published an NBIRTH on this connection, and disconnects the
// transport. A transport that implements mqtt.WillDisconnecter disconnects
// with the reason code "Disconnect with Will Message" (MQTT 5.0), as
// Sparkplug requires, so that the broker publishes the will as well; any
// other transport discards it. It also ends a walk to another server in
// progress. The state is
// Disconnected from the moment the session ends, before the NDEATH and the
// transport's Disconnect: no publish is accepted from then on. Disconnect
// returns, and OnState is called with Disconnected, once the node has let go
// of the transport; a Connect meanwhile, on another goroutine, waits for that
// (see WaitDisconnected).
func (n *Node) Disconnect(ctx context.Context) error {
	n.mu.Lock()
	if n.walkStop != nil {
		n.walkStop()
	}
	n.mu.Unlock()
	_, err := n.disconnect(ctx, 0)
	return err
}

// disconnect is Disconnect, of connection gen only unless gen is 0, without
// ending a walk. It reports whether it ended the connection: false when the
// node was not connected, or gen was not current.
//
// The connection is retired in this order: the session ends and the state
// becomes Disconnected (no new publish), the NDEATH goes to the transport,
// the transport disconnects, and only then is the transport free for the
// next connection (gens) and the callbacks called (Metrics.OnPublish of the
// NDEATH, OnState), so that a Connect from them starts on a free transport.
func (n *Node) disconnect(ctx context.Context, gen uint64) (bool, error) {
	// The session ends first, and a message on its way goes out before the
	// NDEATH: a rebirth requested now must not follow it. No publish starts
	// while the ones on their way are waited for (ending), within ctx and
	// MaxTransportWait.
	n.mu.Lock()
	if n.state == Closed || n.state == Disconnected || gen != 0 && n.gen != gen {
		n.mu.Unlock()
		return false, nil
	}
	n.ending++
	n.mu.Unlock()
	n.waitPublishes(ctx)
	n.mu.Lock()
	n.ending--
	if n.state == Closed || n.state == Disconnected || gen != 0 && n.gen != gen {
		n.mu.Unlock()
		return false, nil
	}
	var ndeath []byte
	if n.born {
		if b, err := payload.Encode(n.buildNDEATH()); err == nil {
			ndeath = b
		}
	}
	n.endSession()
	n.setState(Disconnected)
	w, wctx := n.gens.Begin(ctx, n.gen)
	n.mu.Unlock()

	var pub *publication
	var err error
	func() {
		ctx := wctx
		defer w.End()
		if ndeath != nil {
			t := topic.Topic{
				GroupID:    n.cfg.GroupID,
				Type:       topic.NDEATH,
				EdgeNodeID: n.cfg.EdgeNodeID,
			}.String()
			start := time.Now()
			err := n.transport.Publish(ctx, t, 1, false, ndeath)
			pub = &publication{topic.NDEATH, time.Since(start), err}
		}
		err = n.endConnection(ctx)
	}()
	if pub != nil {
		n.reportPublish(ctx, *pub)
	}
	n.notify(ctx) // once the connection has ended, as in abortConnect
	return true, err
}

// Close disconnects the node, as Disconnect does, and closes it: Connect
// then returns ErrClosed, and a Connect in progress, a walk to another server
// included, ends with ErrClosed and leaves no connection up. The other
// operations return an error that matches ErrClosed, and ErrNotConnected or
// ErrNoBirth; Disconnect returns nil.
//
// A publish on its way to the transport when Close is called ends with it:
// the context the transport has for it ends, and Close waits for the
// transport to return before it publishes the NDEATH. An error the
// transport then returns comes back wrapped, so that it matches ErrClosed
// as well as the transport's error.
//
// Close returns once the work of the node on the goroutines it started has
// ended: a rebirth an NCMD asked for, whose publishes end with Close, and a
// walk to another server, which publishes its NDEATH first. It does not wait
// for the application's code those goroutines run (Metrics.OnPublish,
// OnState, Metrics.OnConnect, a RetryPolicy, the Logger, a BdSeqStore call):
// a goroutine in such a call when Close is ready to return is left running
// and counted (DeliveryStats.CallbacksAbandoned, CallbacksLeftRunning;
// since v0.15.0), and once the call returns it changes nothing of the closed
// node and ends (since v0.11.0; before, Close waited for it). So Close
// called from such a callback, directly or through another goroutine, does
// not wait for itself. When ctx ends before the node's own work, Close
// stops waiting and returns an error that matches ctx's.
//
// Close calls no callback on its caller's goroutine. The delivery workers
// call what was queued before Close and what Close makes, each in order: one
// the command handlers, the transitions (OnState and
// Metrics.OnStateChange with Disconnected and Closed), the ordinary Metrics,
// Metrics.OnPublish of the NDEATH among them, and the Logger's entries, the
// other the security-relevant facts (OnCommand, OnHostState, the Metrics.OnConnect of a
// walk).
// Close waits for both, together for up to sparkplugb.MaxCloseDrain, within
// ctx; a callback called from one of them that calls Close is not waited
// for, and what the other one has queued is delivered (since v0.17.0;
// before, there was one worker for both). What is still queued then is
// dropped and counted (DeliveryStats), and a callback still running is left
// running and counted (DeliveryStats.CallbacksAbandoned), one of each worker
// at most. A callback called from a delivery worker of another runtime that
// calls Close is not told apart from one of this runtime's worker of the
// same kind: while that one delivers, Close does not wait for it either, and
// counts what that leaves. Once
// Close has returned, neither the node's goroutines nor the transport's
// call a callback, but one left running: a
// command the transport delivers after that is reported to no one, and
// counted (since v0.12.0; before, Close called
// those callbacks on its caller's goroutine and waited for them without
// bound, and dropped what was queued, and a late command's OnCommand was
// called on the transport's goroutine).
//
// Close is safe to call more than once and from several goroutines: the
// first call closes the node, the others return nil at once.
func (n *Node) Close(ctx context.Context) error {
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return nil
	}
	n.closed = true
	n.mu.Unlock()
	n.stop()

	// The application's code that closing makes (OnState with Disconnected
	// and Closed, Metrics.OnPublish of the NDEATH, the Logger) goes to the
	// delivery worker, not to the caller of Close: Close waits for it
	// within MaxCloseDrain.
	err := n.Disconnect(routine.Queued(ctx))
	n.mu.Lock()
	n.setState(Closed)
	n.mu.Unlock()
	drain, cancel := context.WithTimeout(ctx, sparkplugb.MaxCloseDrain)
	defer cancel()
	n.stateDrain.Kick()
	n.worker.Settle(drain)
	n.facts.Settle(drain)
	abandoned, werr := n.owned.Wait(ctx)
	if abandoned > 0 {
		n.cfg.Logger.Warnf("close: %d goroutines left running in application code", abandoned)
	}
	n.worker.Settle(drain)
	n.facts.Settle(drain)
	n.worker.Stop() // what it has not delivered is dropped, counted
	n.facts.Stop()
	n.transitionsDropped.Add(uint64(n.transitions.DiscardIdle()))
	if n.logq != nil {
		n.logq.Discard()
	}
	if err == nil && werr != nil {
		err = fmt.Errorf("sparkplugb: close: %w", werr)
	}
	return err
}

// notConnected returns the error of an operation that needs the node
// online. Called with n.mu held.
func (n *Node) notConnected() error {
	if n.closed {
		return errClosedNotConnected
	}
	return ErrNotConnected
}

// noBirth returns the error of an operation that needs the NBIRTH of the
// connection. Called with n.mu held.
func (n *Node) noBirth() error {
	if n.closed {
		return errClosedNoBirth
	}
	return ErrNoBirth
}

// State returns the state of the node. Disconnected means that the session
// has ended, or none was started: no publish is accepted. After Disconnect,
// Close or a walk to another server, the node is Disconnected from the moment the session ends, while it still
// publishes the NDEATH and disconnects the transport; WaitDisconnected
// returns once that is done. Connect waits for it on its own.
func (n *Node) State() State {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.state
}

// WaitDisconnected returns nil once the node is Disconnected or Closed and
// has let go of the transport: the NDEATH of the connection that ended
// handed to the transport, the transport's Disconnect returned, and no
// publish of that connection still with the transport. It returns ctx.Err()
// if ctx ends first, and waits for as long as the node is connecting or
// connected.
//
// Connect waits for the same before it opens a connection, so a Connect
// right after the node became Disconnected does not have the end of the
// previous connection end the new one. WaitDisconnected is for a program
// that wants to know when the transport is free without connecting: to use
// or replace the transport, or to tell that the NDEATH was handed over. It
// may return before OnState is called with Disconnected. A walk to another
// server may connect the node again afterwards, unless Disconnect or Close
// ended it.
func (n *Node) WaitDisconnected(ctx context.Context) error {
	for {
		ch := n.gens.Changed()
		n.mu.Lock()
		s := n.state
		n.mu.Unlock()
		if (s == Disconnected || s == Closed) && n.gens.Idle() {
			return nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (n *Node) BdSeq() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.bdSeq
}

func (n *Node) Seq() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.seq
}

// ResolveAlias returns the metric name for a given alias, if registered.
func (n *Node) ResolveAlias(alias uint64) (string, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	name, ok := n.aliases[alias]
	return name, ok
}

func (n *Node) makeConnLostHandler(connGen uint64) func(error) {
	return func(err error) {
		n.mu.Lock()
		if n.gen != connGen || n.state == Closed || n.state == Disconnected {
			n.mu.Unlock()
			return
		}
		n.endSession()
		n.setState(Disconnected)
		n.mu.Unlock()
		// The transport's goroutine: OnState is the delivery worker's.
		n.stateDrain.Kick()
		n.cfg.Logger.Warnf("transport lost: %v", err)
	}
}

// endSession forgets the births of the session that ended with the
// connection, by Disconnect or by its loss alike: the next connection needs
// the program's NBIRTH and DBIRTHs before Rebirth repeats them. Called with
// n.mu held.
func (n *Node) endSession() {
	n.born = false
	n.birthMetrics = nil
	for _, dev := range n.devices {
		dev.Online = false
	}
}

// setState changes the state and queues the transition for notify, which
// the caller runs once it holds none of the node's locks. Called with n.mu
// held.
func (n *Node) setState(s State) {
	old := n.state
	n.state = s
	if (s == Disconnected || s == Closed) && n.connEnd != nil {
		n.connEnd() // the decisions on the commands of the connection end
	}
	if old != s {
		n.worker.Keep(s != Disconnected && s != Closed)
		n.facts.Keep(s != Disconnected && s != Closed)
		if n.transitions.PushNewest(transition{old, s}, sparkplugb.MaxQueuedTransitions) {
			n.transitionsDropped.Add(1)
		}
		n.gens.Kick() // WaitDisconnected
	}
}

// deliverTransitions delivers the queued state transitions to
// Metrics.OnStateChange and OnState, in order, and logs each one after
// them: a Logger that ends its goroutine with runtime.Goexit loses only its
// entry (notify). Called with none of the node's locks held, which the
// Logger, application code too, needs as well.
func (n *Node) deliverTransitions() {
	n.transitions.Deliver(func(tr transition) {
		callback.Run(n.cfg.Logger, "Metrics.OnStateChange", func() { n.cfg.Metrics.OnStateChange(tr.old, tr.new) })
		if n.cfg.OnState != nil {
			callback.Run(n.cfg.Logger, "Config.OnState", func() { n.cfg.OnState(tr.old, tr.new) })
		}
		n.cfg.Logger.Infof("state: %s -> %s", tr.old, tr.new)
	})
}

func (n *Node) buildNDEATH() *pb.Payload { return ndeath(n.bdSeq) }

// ndeath returns an NDEATH payload with bdSeq.
func ndeath(bdSeq uint64) *pb.Payload {
	ts := uint64(time.Now().UnixMilli())
	return &pb.Payload{
		Timestamp: &ts,
		Metrics:   []*pb.Payload_Metric{payload.BdSeqMetric(bdSeq)},
	}
}

func (n *Node) publish(ctx context.Context, mt topic.MessageType, deviceID string, p *pb.Payload) error {
	t := topic.Topic{
		GroupID:    n.cfg.GroupID,
		Type:       mt,
		EdgeNodeID: n.cfg.EdgeNodeID,
		DeviceID:   deviceID,
	}.String()

	b, err := payload.Encode(p)
	if err != nil {
		n.unpublished(mt, p)
		return fmt.Errorf("sparkplugb: encode %s: %w", mt, err)
	}

	n.mu.Lock()
	if n.closed || n.state != Online || n.ending > 0 {
		err = n.notConnected()
	} else {
		// A publish of this connection: the next one, and a Disconnect of
		// this one, wait for it.
		n.gens.Add()
		n.inflight++
	}
	n.mu.Unlock()
	if err != nil {
		n.unpublished(mt, p)
		return err
	}
	if err := ctx.Err(); err != nil {
		n.published1()
		n.unpublished(mt, p)
		return fmt.Errorf("sparkplugb: publish %s: %w", mt, err)
	}
	n.lastTS = p.GetTimestamp() // under seqMu, as every caller holds it

	// The transport's context also ends with Close, which waits for this
	// publish to return (inflight) before it disconnects, within
	// MaxTransportWait.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(n.life, cancel)()
	start := time.Now()
	// An error of the transport does not tell whether the message went out:
	// its seq stays taken, and a host that missed it asks for a rebirth.
	err = n.handOver(ctx, t, b)
	if err != nil && n.life.Err() != nil {
		err = fmt.Errorf("%w: %w", ErrClosed, err)
	}
	n.published = append(n.published, publication{mt, time.Since(start), err})
	return err
}

// handOver hands a message of the session to the transport, and ends the
// publish that publish recorded (gens.Add, inflight) when the transport
// returns. A function of its own: a defer more in publish would cost it an
// allocation. On a goroutine of the node's own (a rebirth), the transport's
// call is accounted as the application's code: Close does not wait for a
// transport that does not return.
func (n *Node) handOver(ctx context.Context, t string, b []byte) (err error) {
	defer n.published1()
	if routine.Owned(ctx) {
		routine.App(ctx, func() { err = n.transport.Publish(ctx, t, 0, false, b) })
		return err
	}
	return n.transport.Publish(ctx, t, 0, false, b)
}

// published1 ends a publish that publish recorded.
func (n *Node) published1() {
	n.gens.Done()
	n.mu.Lock()
	n.inflight--
	if n.inflight == 0 && n.inflightIdle != nil {
		close(n.inflightIdle)
		n.inflightIdle = nil
	}
	n.mu.Unlock()
}

// lockSeq takes seqMu, within ctx and until Close: a publish that holds it
// may be in a transport that does not return.
func (n *Node) lockSeq(ctx context.Context) error {
	switch err := n.seqMu.Lock(ctx, n.life.Done()); {
	case err == nil:
		return nil
	case errors.Is(err, lock.ErrStopped):
		return errClosedNotConnected
	default:
		return fmt.Errorf("sparkplugb: publish: %w", err)
	}
}

// waitPublishes waits for the publishes handed to the transport, which
// ending > 0 keeps from starting anew, within ctx and MaxTransportWait.
// Given up, the session ends without them, counted: the transport does not
// return. Called with none of the node's locks held; ending was raised by
// the caller.
func (n *Node) waitPublishes(ctx context.Context) {
	n.mu.Lock()
	if n.inflight == 0 {
		n.mu.Unlock()
		return
	}
	if n.inflightIdle == nil {
		n.inflightIdle = make(chan struct{})
	}
	idle := n.inflightIdle
	n.mu.Unlock()
	t := time.NewTimer(sparkplugb.MaxTransportWait)
	defer t.Stop()
	select {
	case <-idle:
		return
	case <-ctx.Done():
	case <-t.C:
	}
	n.transportWaits.Add(1)
	n.cfg.Logger.Warnf("disconnect: a publish has not returned from the transport: ending the session without it")
}

// unlockSeq releases seqMu, then reports the messages handed to the
// transport under it to Metrics.OnPublish, in order, with none of the
// node's locks held.
func (n *Node) unlockSeq(ctx context.Context) {
	published := n.published
	n.published = nil
	n.seqMu.Unlock()
	for _, p := range published {
		n.reportPublish(ctx, p)
	}
}

// reportPublish calls Metrics.OnPublish with p: on the caller's goroutine,
// or through the delivery worker when ctx is of a goroutine of the node's
// own (routine.Owned), a rebirth, or of Close (routine.Queued), which then
// goes on at once. Called with none of the node's locks held.
func (n *Node) reportPublish(ctx context.Context, p publication) {
	if routine.Queues(ctx) {
		if !n.nopMetrics {
			n.observe("Metrics.OnPublish", func() { n.cfg.Metrics.OnPublish(p.mt.String(), p.d, p.err) })
		}
		return
	}
	callback.Run(n.cfg.Logger, "Metrics.OnPublish", func() { n.cfg.Metrics.OnPublish(p.mt.String(), p.d, p.err) })
}

// unpublished gives back the seq of p, a message after the NBIRTH that was
// not handed to the transport, so that the next message takes it and the
// session has no gap. Called with seqMu held, as by every caller of publish:
// no other message took a seq since.
func (n *Node) unpublished(mt topic.MessageType, p *pb.Payload) {
	if mt == topic.NBIRTH || p.Seq == nil {
		return
	}
	n.mu.Lock()
	if n.seq == p.GetSeq() {
		n.seq = (n.seq + 255) % 256
	}
	n.mu.Unlock()
}

func (n *Node) makeHandler(connGen uint64) mqtt.IdentityHandler {
	return func(topicStr string, data []byte, resolve mqtt.ResolveFunc) {
		n.mu.Lock()
		if n.gen != connGen {
			n.mu.Unlock()
			return
		}
		n.mu.Unlock()
		n.handleMessage(connGen, topicStr, data, resolve)
	}
}

func (n *Node) makeStateHandler(connGen uint64) mqtt.IdentityHandler {
	return func(_ string, data []byte, resolve mqtt.ResolveFunc) {
		n.mu.Lock()
		if n.gen != connGen {
			n.mu.Unlock()
			return
		}
		n.mu.Unlock()
		n.handleState(connGen, data, resolve)
	}
}

func (n *Node) handleMessage(connGen uint64, topicStr string, data []byte, resolve mqtt.ResolveFunc) {
	t, err := topic.Parse(topicStr)
	if err != nil {
		n.cfg.Logger.Warnf("ignoring unparseable topic %q: %v", topicStr, err)
		return
	}
	if t.Type == topic.NCMD || t.Type == topic.DCMD {
		n.handleCommand(connGen, t, data, resolve)
	}
}

const rebirthMetricName = "Node Control/Rebirth"

// withCurrent returns the birth metrics with the values of the data metrics
// that name them, by name or by alias, so that a rebirth publishes current
// values as Sparkplug requires. The birth keeps its names, aliases and
// datatypes; neither slice is modified. A template instance in data may have
// a subset of its members: the birth keeps the others, since an instance in a
// birth must have all of them. Called with n.mu held.
func (n *Node) withCurrent(birth, data []*pb.Payload_Metric) []*pb.Payload_Metric {
	out := make([]*pb.Payload_Metric, len(birth))
	copy(out, birth)
	for _, d := range data {
		name := d.GetName()
		if name == "" && d.Alias != nil {
			name = n.aliases[d.GetAlias()]
		}
		for i, b := range out {
			if name == "" || b.GetName() != name {
				continue
			}
			c := proto.Clone(d).(*pb.Payload_Metric)
			c.Name, c.Alias, c.Datatype = b.Name, b.Alias, b.Datatype
			if bt, dt := b.GetTemplateValue(), c.GetTemplateValue(); bt != nil && dt != nil {
				c.Value = &pb.Payload_Metric_TemplateValue{TemplateValue: mergeTemplate(bt, dt)}
			}
			out[i] = c
		}
	}
	return out
}

// mergeTemplate returns the birth instance b with the members and parameters
// that data instance d has, by name; a member without a datatype takes the
// one of b. Members that are templates are merged the same way. b and d are
// not modified.
func mergeTemplate(b, d *pb.Payload_Template) *pb.Payload_Template {
	out := proto.Clone(b).(*pb.Payload_Template)
	for _, dm := range d.GetMetrics() {
		for i, bm := range out.Metrics {
			if dm.GetName() == "" || bm.GetName() != dm.GetName() {
				continue
			}
			c := proto.Clone(dm).(*pb.Payload_Metric)
			if c.Datatype == nil {
				c.Datatype = bm.Datatype
			}
			if bt, dt := bm.GetTemplateValue(), c.GetTemplateValue(); bt != nil && dt != nil {
				c.Value = &pb.Payload_Metric_TemplateValue{TemplateValue: mergeTemplate(bt, dt)}
			}
			out.Metrics[i] = c
		}
	}
	for _, dp := range d.GetParameters() {
		for i, bp := range out.Parameters {
			if bp.GetName() == dp.GetName() {
				out.Parameters[i] = proto.Clone(dp).(*pb.Payload_Template_Parameter)
			}
		}
	}
	return out
}

// validID reports whether id can be an ID segment of a Sparkplug topic: not
// empty, valid UTF-8, and without '/', '+' or '#'.
func validID(id string) bool {
	_, err := topic.Parse(topic.ForState(id))
	return err == nil
}

// cloneSlice returns deep copies of metrics.
func cloneSlice(metrics []*pb.Payload_Metric) []*pb.Payload_Metric {
	out := make([]*pb.Payload_Metric, len(metrics))
	for i, m := range metrics {
		out[i] = proto.Clone(m).(*pb.Payload_Metric)
	}
	return out
}

func hasMetric(metrics []*pb.Payload_Metric, name string) bool {
	for _, m := range metrics {
		if m.GetName() == name {
			return true
		}
	}
	return false
}

// isRebirthMetric reports whether m is "Node Control/Rebirth": by name, or,
// without a name, by the alias that the node's NBIRTH gave it. Called with
// n.mu held.
func (n *Node) isRebirthMetric(m *pb.Payload_Metric) bool {
	if m.Name != nil {
		return m.GetName() == rebirthMetricName
	}
	if m.Alias == nil {
		return false
	}
	owner, ok := n.owners[m.GetAlias()]
	return ok && owner == "" && n.aliases[m.GetAlias()] == rebirthMetricName
}

// startRebirth runs Rebirth on a goroutine of its own, unless one is
// pending: requests that arrive meanwhile are served by it. Close ends its
// publishes and waits for it; none starts once Close was called. It reports
// whether a rebirth was started or one pending serves the request.
func (n *Node) startRebirth(gen uint64) bool {
	n.rebirthMu.Lock()
	defer n.rebirthMu.Unlock()
	if n.rebirthPending {
		return true
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return false
	}
	n.rebirthPending = true
	n.owned.Go(func(r *routine.Run) {
		// Deferred: a Metrics.OnPublish that calls runtime.Goexit during the
		// rebirth must not leave it pending, which would refuse every later
		// request.
		defer func() {
			n.rebirthMu.Lock()
			n.rebirthPending = false
			n.rebirthMu.Unlock()
		}()
		// The run marks the application's code it calls (Metrics.OnPublish,
		// the Logger): Close does not wait for that.
		ctx, cancel := context.WithTimeout(r.Context(n.life), 10*time.Second)
		defer cancel()
		switch err := n.rebirth(ctx, gen); {
		case errors.Is(err, ErrClosed) || n.life.Err() != nil:
			// Close was called: the session ends, and its rebirth with it.
		case errors.Is(err, errConnectionEnded):
			// The connection of the request ended: the next one needs the
			// program's NBIRTH.
			r.App(func() { n.cfg.Logger.Infof("rebirth requested on a connection that ended: not made") })
		case errors.Is(err, ErrNoBirth):
			// The program's NBIRTH of this connection is still to come, and
			// it is the birth the request asks for.
			r.App(func() { n.cfg.Logger.Infof("rebirth requested before the birth of the session: not made") })
		case err != nil:
			r.App(func() { n.cfg.Logger.Errorf("auto-rebirth failed: %v", err) })
		}
	})
	return true
}

func (n *Node) brokerURL() string {
	if len(n.cfg.ServerURLs) > 0 {
		return n.cfg.ServerURLs[n.serverIdx%len(n.cfg.ServerURLs)]
	}
	return n.cfg.BrokerURL
}

// walkServers is the walk that an offline STATE on connection gen started:
// it ends that connection and connects to the next server. ctx ends with
// Close and Disconnect (walkStop), which end the walk; stop releases it.
func (n *Node) walkServers(ctx context.Context, r *routine.Run, stop context.CancelFunc, gen uint64) {
	ctx = r.Context(ctx) // the application's code the walk calls is marked (routine)
	n.mu.Lock()
	n.walkErr = nil
	n.mu.Unlock()
	defer func() {
		n.mu.Lock()
		n.walking = false
		n.walkStop = nil
		n.mu.Unlock()
		stop()
	}()

	// An intentional disconnect: NDEATH first, then DISCONNECT. Not ended by
	// Close, which waits for it: a DISCONNECT without the NDEATH before it
	// would make the broker discard the will, and no host would learn that
	// the session ended. Of connection gen only: one that Disconnect ended,
	// and the program connected again meanwhile, is not the walk's.
	dctx, cancel := context.WithTimeout(r.Context(context.Background()), 10*time.Second)
	_, _ = n.disconnect(dctx, gen)
	cancel()

	for attempt := 0; ; attempt++ {
		n.mu.Lock()
		// Closed, ended by Disconnect, or connected again by the
		// StateHandler on Disconnected: the node has one connection at a
		// time, and the walk ends.
		if n.closed || ctx.Err() != nil || n.state != Disconnected {
			n.mu.Unlock()
			return
		}
		if len(n.cfg.ServerURLs) > 0 {
			n.serverIdx = (n.serverIdx + 1) % len(n.cfg.ServerURLs)
		}
		url := n.brokerURL()
		n.mu.Unlock()

		r.App(func() { n.cfg.Logger.Infof("walking to server %s (attempt %d)", url, attempt) })

		start := time.Now()
		cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		err := n.walkConnect(cctx)
		cancel()
		if errors.Is(err, ErrAlreadyConnected) {
			return // the StateHandler connected meanwhile
		}
		d := time.Since(start)
		if !n.nopMetrics {
			n.facts.PushSized("Metrics.OnConnect", deliver.FactSize(url), func() { n.cfg.Metrics.OnConnect(url, d, err) })
		}
		if err == nil || errors.Is(err, ErrClosed) || ctx.Err() != nil {
			return
		}
		r.App(func() { n.cfg.Logger.Warnf("walk connect failed: %v", err) })

		// A RetryPolicy that gives no answer (it does not return within the
		// DecisionTimeout, panics, calls runtime.Goexit, or is not asked)
		// ends the walk; the default policy decides only when none is
		// configured (retry.go).
		retry, wait, stop := n.shouldRetry(ctx, attempt, err)
		if errors.Is(stop, errWalkEnded) {
			return // ended by Close or Disconnect: no more application code
		}
		if !retry {
			if stop != nil {
				n.mu.Lock()
				n.walkErr = fmt.Errorf("sparkplugb: walk stopped after attempt %d: %w: %w", attempt, stop, err)
				n.mu.Unlock()
			}
			r.App(func() { n.cfg.Logger.Errorf("walk giving up after %d attempts", attempt+1) })
			return
		}
		r.App(func() { n.cfg.Logger.Infof("retrying in %v", wait) })
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return
		}
	}
}

// walkConnect is the Connect of a walk. A callback that ends the walk's
// goroutine with runtime.Goexit during it (OnState, Metrics.OnStateChange)
// would leave the node between Disconnected and Online, with a connection
// up or not, and no goroutine to go on: the node ends that connection, and
// is Disconnected.
func (n *Node) walkConnect(ctx context.Context) (err error) {
	n.mu.Lock()
	gen := n.gen + 1 // the connection this Connect starts, if it starts one
	n.mu.Unlock()
	callback.Exits(func() { err = n.Connect(ctx) }, func() { n.abandonConnect(ctx, gen) })
	return err
}

// abandonConnect ends the Connect of connection gen that a callback ended
// with runtime.Goexit, unless a later Connect has the node.
func (n *Node) abandonConnect(ctx context.Context, gen uint64) {
	n.mu.Lock()
	pending := n.gen == gen && (n.state == Connecting || n.state == Subscribing || n.state == WaitingForPrimaryHost)
	var w *generation.Work
	var wctx context.Context
	if pending {
		n.setState(Disconnected)
		w, wctx = n.gens.Begin(context.WithoutCancel(ctx), gen)
	}
	n.mu.Unlock()
	if pending {
		func() {
			defer w.End()
			_ = n.endConnection(wctx)
		}()
	}
	n.notify(ctx)
}
