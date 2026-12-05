// SPDX-License-Identifier: MIT

// Package fake is an mqtt.Transport for the tests of the runtimes of this
// module. It numbers its connections from 1, records what each one
// publishes, keeps the handlers and the OnConnectionLost of each, and holds
// or fails a Connect, Subscribe, Publish or Disconnect on demand, so that a
// test can put the work of two connections in the order it wants, in a
// testing/synctest bubble or out of one.
package fake

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/mqtt"
)

// ErrNotConnected is the error of a Publish or Subscribe while no
// connection is up; ErrPublish that of a Publish that FailPublish fails.
var (
	ErrNotConnected = errors.New("fake: not connected")
	ErrPublish      = errors.New("fake: publish failed")
)

// Pub is a message the transport published, on connection Conn.
type Pub struct {
	Conn     int
	Topic    string
	QoS      byte
	Retained bool
	Payload  []byte
}

// Gate holds the calls that reach it until Open. Arrived is closed when the
// first call reaches it.
type Gate struct {
	Arrived chan struct{}
	open    chan struct{}
	arrive  sync.Once
	opened  sync.Once
}

func newGate() *Gate {
	return &Gate{Arrived: make(chan struct{}), open: make(chan struct{})}
}

// Open lets the held calls and every later one through. Calling it again does
// nothing.
func (g *Gate) Open() { g.opened.Do(func() { close(g.open) }) }

// pass waits until the gate is open, or ctx ends.
func (g *Gate) pass(ctx context.Context) {
	g.arrive.Do(func() { close(g.Arrived) })
	select {
	case <-g.open:
	case <-ctx.Done():
	}
}

type hold struct {
	op    string
	match func(topic string, payload []byte) bool
	g     *Gate
}

// Transport is the fake transport. Its zero value is ready to use.
type Transport struct {
	mu          sync.Mutex
	conn        int // the connection up, 0 when none
	opts        []mqtt.ConnectOpts
	handlers    []map[string]mqtt.IdentityHandler
	pubs        []Pub
	disconnects int
	reasons     []byte // the reason code of each DISCONNECT, in order
	holds       []hold
	failPub     func(topic string, payload []byte) bool
	settles     []func()

	// AfterSubscribe, if set, is called at the end of each Subscribe that
	// succeeds, before it returns: a connection lost right after the
	// SUBACK.
	AfterSubscribe func(topic string)

	// Resolve, if set, resolves the publisher of each message delivered to
	// a subscription made with SubscribeIdentity, when the runtime asks.
	// Unset, the runtime gets a nil mqtt.ResolveFunc, as from a transport
	// that cannot tell.
	Resolve func(topic string) sparkplugb.PublisherIdentity

	// NoSettle, if set, makes Deliver and Lose return once the handler
	// returned, without waiting for the runtimes on t (AddSettle): for a
	// callback that blocks.
	NoSettle bool

	// WillErr is what DisconnectWithWill returns. One that matches
	// errors.ErrUnsupported leaves the connection as it was, as a
	// connection that cannot ask for the will; any other ends it as with
	// nil.
	WillErr error
}

var (
	_ mqtt.Transport          = (*Transport)(nil)
	_ mqtt.IdentitySubscriber = (*Transport)(nil)
	_ mqtt.WillDisconnecter   = (*Transport)(nil)
)

// The reason codes of a DISCONNECT that Reasons reports (MQTT 5.0, 3.14.2.1).
const (
	ReasonNormal   byte = 0x00
	ReasonWithWill byte = 0x04
)

func (t *Transport) gate(op, topic string, payload []byte) *Gate {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, h := range t.holds {
		if h.op == op && (h.match == nil || h.match(topic, payload)) {
			return h.g
		}
	}
	return nil
}

func (t *Transport) add(op string, match func(string, []byte) bool) *Gate {
	g := newGate()
	t.mu.Lock()
	t.holds = append(t.holds, hold{op, match, g})
	t.mu.Unlock()
	return g
}

// HoldConnect holds every later Connect until the gate opens or its ctx ends.
func (t *Transport) HoldConnect() *Gate { return t.add("connect", nil) }

// HoldSubscribe holds every later Subscribe to topic until the gate opens or
// its ctx ends.
func (t *Transport) HoldSubscribe(topic string) *Gate {
	return t.add("subscribe", func(s string, _ []byte) bool { return s == topic })
}

// HoldPublish holds every later Publish that match accepts until the gate
// opens or its ctx ends.
func (t *Transport) HoldPublish(match func(topic string, payload []byte) bool) *Gate {
	return t.add("publish", match)
}

// HoldDisconnect holds every later Disconnect until the gate opens, whatever
// its ctx: a transport slow to close its connection.
func (t *Transport) HoldDisconnect() *Gate { return t.add("disconnect", nil) }

// StallPublish holds every later Publish that match accepts until the gate
// opens, whatever its ctx: a transport that does not return when its
// context ends.
func (t *Transport) StallPublish(match func(topic string, payload []byte) bool) *Gate {
	return t.add("stall", match)
}

// FailPublish makes every later Publish that match accepts fail with
// ErrPublish, without publishing.
func (t *Transport) FailPublish(match func(topic string, payload []byte) bool) {
	t.mu.Lock()
	t.failPub = match
	t.mu.Unlock()
}

// Topic returns a match for HoldPublish and FailPublish: the topics that
// contain part.
func Topic(part string) func(string, []byte) bool {
	return func(topic string, _ []byte) bool { return strings.Contains(topic, part) }
}

func (t *Transport) Connect(ctx context.Context, opts mqtt.ConnectOpts) error {
	if g := t.gate("connect", "", nil); g != nil {
		g.pass(ctx)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.opts = append(t.opts, opts)
	t.handlers = append(t.handlers, make(map[string]mqtt.IdentityHandler))
	t.conn = len(t.opts)
	return nil
}

// Subscribe subscribes h; its messages are delivered without a resolver.
func (t *Transport) Subscribe(ctx context.Context, topic string, qos byte, h mqtt.MessageHandler) error {
	return t.SubscribeIdentity(ctx, topic, qos, func(topic string, payload []byte, _ mqtt.ResolveFunc) { h(topic, payload) })
}

// SubscribeIdentity subscribes h; its messages are delivered with a
// resolver when Resolve is set.
func (t *Transport) SubscribeIdentity(ctx context.Context, topic string, _ byte, h mqtt.IdentityHandler) error {
	if g := t.gate("subscribe", topic, nil); g != nil {
		g.pass(ctx)
	}
	t.mu.Lock()
	if t.conn == 0 {
		t.mu.Unlock()
		return ErrNotConnected
	}
	t.handlers[t.conn-1][topic] = h
	after := t.AfterSubscribe
	t.mu.Unlock()
	if after != nil {
		after(topic)
	}
	return nil
}

func (t *Transport) Publish(ctx context.Context, topic string, qos byte, retained bool, payload []byte) error {
	if g := t.gate("publish", topic, payload); g != nil {
		g.pass(ctx)
	}
	if g := t.gate("stall", topic, payload); g != nil {
		g.pass(context.Background())
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.conn == 0 {
		return ErrNotConnected
	}
	if t.failPub != nil && t.failPub(topic, payload) {
		return ErrPublish
	}
	t.pubs = append(t.pubs, Pub{t.conn, topic, qos, retained, payload})
	return nil
}

// Disconnect ends the connection up, without calling its OnConnectionLost:
// the runtimes ignore it for a connection they end.
func (t *Transport) Disconnect(context.Context) error {
	t.end(ReasonNormal)
	return nil
}

// DisconnectWithWill ends the connection up as Disconnect does, with the
// reason code that asks for the will, and returns WillErr; a WillErr that
// matches errors.ErrUnsupported ends nothing.
func (t *Transport) DisconnectWithWill(context.Context) error {
	t.mu.Lock()
	err := t.WillErr
	t.mu.Unlock()
	if errors.Is(err, errors.ErrUnsupported) {
		return err
	}
	t.end(ReasonWithWill)
	return err
}

func (t *Transport) end(reason byte) {
	t.mu.Lock()
	t.disconnects++
	t.reasons = append(t.reasons, reason)
	t.mu.Unlock()
	if g := t.gate("disconnect", "", nil); g != nil {
		g.pass(context.Background()) // whatever the caller's ctx
	}
	t.mu.Lock()
	t.conn = 0
	t.mu.Unlock()
}

// AddSettle adds f, which waits until what a runtime on t queued for the
// application's code was delivered (its delivery worker): Deliver and Lose
// call it once the handler returned, as the transport's goroutine of a
// runtime that called the application's code itself would have.
func (t *Transport) AddSettle(f func()) {
	t.mu.Lock()
	t.settles = append(t.settles, f)
	t.mu.Unlock()
}

func (t *Transport) settle() {
	t.mu.Lock()
	fs := slices.Clone(t.settles)
	if t.NoSettle {
		fs = nil
	}
	t.mu.Unlock()
	for _, f := range fs {
		f()
	}
}

// Lose ends connection conn as a broker that drops it would: it is no longer
// up, if it was, and its OnConnectionLost is called, also when a later
// connection replaced it (a late report).
func (t *Transport) Lose(conn int) {
	t.mu.Lock()
	if t.conn == conn {
		t.conn = 0
	}
	lost := t.opts[conn-1].OnConnectionLost
	t.mu.Unlock()
	if lost != nil {
		lost(mqtt.ErrConnectionLost)
	}
	t.settle()
}

// Deliver hands a message to the handler connection conn has for topic, by
// the topic filter it subscribed with ('+' and '#' match), also when a later
// connection replaced it (a late delivery). It reports whether a handler
// was called.
func (t *Transport) Deliver(conn int, topic string, payload []byte) bool {
	t.mu.Lock()
	var h mqtt.IdentityHandler
	for filter, fh := range t.handlers[conn-1] {
		if Match(filter, topic) {
			h = fh
			break
		}
	}
	resolve := t.Resolve
	t.mu.Unlock()
	if h == nil {
		return false
	}
	var r mqtt.ResolveFunc
	if resolve != nil {
		r = func() sparkplugb.PublisherIdentity { return resolve(topic) }
	}
	h(topic, payload, r)
	t.settle()
	return true
}

// Match reports whether the MQTT topic filter matches topic.
func Match(filter, topic string) bool {
	f, s := strings.Split(filter, "/"), strings.Split(topic, "/")
	for i, part := range f {
		if part == "#" {
			return true
		}
		if i >= len(s) || part != "+" && part != s[i] {
			return false
		}
	}
	return len(f) == len(s)
}

// Conn returns the connection up, 0 when none.
func (t *Transport) Conn() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.conn
}

// Conns returns the number of connections the transport opened.
func (t *Transport) Conns() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.opts)
}

// Disconnects returns the number of calls of Disconnect, from the moment
// they start.
func (t *Transport) Disconnects() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.disconnects
}

// Reasons returns the reason code of each call of Disconnect (ReasonNormal)
// and DisconnectWithWill (ReasonWithWill) that ended a connection, in the
// order they started.
func (t *Transport) Reasons() []byte {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]byte(nil), t.reasons...)
}

// Opts returns the ConnectOpts of connection conn.
func (t *Transport) Opts(conn int) mqtt.ConnectOpts {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.opts[conn-1]
}

// Published returns the messages published, in order, those that match
// filter only when it is not nil.
func (t *Transport) Published(filter func(Pub) bool) []Pub {
	t.mu.Lock()
	defer t.mu.Unlock()
	var out []Pub
	for _, p := range t.pubs {
		if filter == nil || filter(p) {
			out = append(out, p)
		}
	}
	return out
}

// On returns a filter for Published: the messages of connection conn whose
// topic contains part.
func On(conn int, part string) func(Pub) bool {
	return func(p Pub) bool { return p.Conn == conn && strings.Contains(p.Topic, part) }
}
