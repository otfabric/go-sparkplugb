// SPDX-License-Identifier: MIT

package mqtt5

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/eclipse/paho.golang/packets"
	"github.com/eclipse/paho.golang/paho"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/mqtt"
	"github.com/otfabric/go-sparkplugb/topic"
)

// Transport is an mqtt.Transport over MQTT 5.0, on the Eclipse Paho MQTT 5
// client (github.com/eclipse/paho.golang), one connection at a time. Its
// zero value is ready to use, with the timeouts of New. Set its fields
// before the first Connect and do not change them afterwards.
//
// It behaves as mqtt.PahoTransport does: Connect replaces the current
// connection and can be aborted by Disconnect; when Publish returns, its
// message is ahead of every later one or not sent; each connection reports
// its end once, through ConnectOpts.OnConnectionLost, with an error that
// wraps mqtt.ErrConnectionLost; the messages of a connection reach the
// handlers in order, on one goroutine.
type Transport struct {
	mu         sync.Mutex
	cur        *conn
	onLost     func(error)
	connecting chan struct{} // holds a token while a Connect runs: one at a time

	// TLSConfig, if set, is the TLS configuration of a connection to an
	// ssl://, tls:// or mqtts:// broker. A copy is used; one without a
	// ServerName gets the broker's host name. Its VerifyPeerCertificate,
	// VerifyConnection, GetClientCertificate and
	// EncryptedClientHelloRejectionVerify run on a goroutine of their own,
	// on copies of what the handshake gives them, and are waited for within
	// the Connect, its ctx and ConnectTimeout (since mqtt5/v0.3.0): one that
	// has not returned by then fails the handshake and goes on unwaited for,
	// counted (Stats); while MaxAbandonedTLSCallbacks of them run, the next
	// fails at once, not called. Before, they ran on the goroutine that
	// called Connect, which waited for them without bound.
	TLSConfig *tls.Config
	// ConnectTimeout bounds a Connect: the dial, the TLS handshake and the
	// CONNECT/CONNACK exchange. Zero or less means 10 seconds.
	ConnectTimeout time.Duration
	// PublishTimeout bounds a Publish and a Subscribe, and every write to
	// the connection. Zero or less means 5 seconds.
	PublishTimeout time.Duration

	// UserProperties are sent with every PUBLISH of this transport and with
	// its will. A subscriber receives them as TrustUnverifiedClaim: they are
	// the publisher's word.
	UserProperties []UserProperty

	// OnMessage, if set, is called with the Metadata of every message
	// received, and the Identity ResolveIdentity gave it, in the order the
	// messages arrived, on a goroutine of the transport: not on the one that
	// delivers them to the handlers, which neither waits for it nor for
	// ResolveIdentity. The messages wait for it in one queue of the
	// transport, across its connections, bounded by MaxQueuedObservations
	// and MaxQueuedObservationBytes; one that does not fit, or whose
	// connection ended first, is not observed, and is counted (Stats): the
	// messages of a connection that ends are dropped when it ends. A call
	// that does not return within ObservationTimeout is left running,
	// counted (Stats.ObservationsAbandoned, ObservationsRunning), and the
	// next message is handed to OnMessage on another goroutine, so it may
	// run beside the call left running; while MaxAbandonedObservations of
	// them run, the messages are not observed, and counted (since
	// mqtt5/v0.6.0). A panic, or a runtime.Goexit, is logged and changes
	// nothing else. Unset, the transport builds no Metadata.
	OnMessage func(Message)
	// ObservationTimeout bounds each call of OnMessage, with
	// ResolveIdentity for its message (since mqtt5/v0.6.0). Zero means 5
	// seconds; a negative value, or one above MaxObservationTimeout (1
	// minute), makes Connect fail with sparkplugb.ErrInvalidConfig.
	ObservationTimeout time.Duration
	// ResolveIdentity, if set, is the application's resolution of the
	// publisher of each message, from its Metadata (IdentityResolver). It is
	// called at most once per message, when OnMessage is set, on OnMessage's
	// goroutine, or when a runtime asks for the publisher (mqtt.ResolveFunc),
	// on the runtime's goroutine; never on the goroutine that delivers the
	// messages to the handlers. A failure, a panic, a runtime.Goexit
	// (sparkplugb.ErrCallbackExited) or an unsupported Trust gives the zero
	// Identity and an IdentityErr. For a runtime it is not called for a
	// message with more than MaxPublisherMetadataBytes of Metadata, whose
	// publisher has failed (since mqtt5/v0.7.0).
	ResolveIdentity IdentityResolver
	// BrokerContract, if set, names the User Properties the broker attests
	// (TrustBrokerAttested). Unset, every User Property is an unverified
	// claim.
	BrokerContract *BrokerContract

	// Logger, if set, receives the panics of OnMessage and ResolveIdentity,
	// on their goroutine, and why a connection ended. Nil logs nothing. It
	// is never called on the goroutine that delivers the messages to the
	// handlers, nor on the one that reports the end of a connection: why a
	// connection ended is written after OnConnectionLost was called, on a
	// goroutine of the transport, and at most MaxQueuedLogEntries of these
	// entries wait for it, the rest dropped and counted
	// (Stats.LogEntriesDropped; since mqtt5/v0.4.0). Such an entry on which
	// the Logger panics or calls runtime.Goexit is lost, and counted there
	// too (since mqtt5/v0.5.0).
	Logger sparkplugb.Logger

	dropped atomic.Uint64 // Stats.ObservationsDropped
	obs     observer      // the messages that wait for OnMessage; Stats.Observations*
	tlsb    tlsCallbacks  // Stats.TLSCallbacks*
	logs    logLane       // the entries for Logger; Stats.LogEntriesDropped
}

var (
	_ mqtt.Transport          = (*Transport)(nil)
	_ mqtt.WillDisconnecter   = (*Transport)(nil)
	_ mqtt.IdentitySubscriber = (*Transport)(nil)
)

const (
	defaultConnectTimeout = 10 * time.Second
	defaultPublishTimeout = 5 * time.Second
	// keepAlive is the MQTT keep alive, as PahoTransport's client has it.
	keepAlive = 30
)

var (
	// ErrCleanSessionRequired is returned by Connect when
	// ConnectOpts.CleanSession is false. Sparkplug B 3.0.0 asks for a clean
	// start and a Session Expiry Interval of 0 with MQTT 5, which is what
	// the transport sends; it keeps no session across connections.
	ErrCleanSessionRequired = errors.New("sparkplugb: mqtt5: CleanSession must be true")

	errNotConnected   = errors.New("sparkplugb: not connected")
	errConnectTimeout = errors.New("sparkplugb: connect timeout")
	errPublishTimeout = errors.New("sparkplugb: publish timeout")
	errSubTimeout     = errors.New("sparkplugb: subscribe timeout")
)

// New returns a transport with a ConnectTimeout of 10 seconds and a
// PublishTimeout of 5 seconds.
func New() *Transport {
	return &Transport{ConnectTimeout: defaultConnectTimeout, PublishTimeout: defaultPublishTimeout}
}

func (t *Transport) connectTimeout() time.Duration {
	if t.ConnectTimeout > 0 {
		return t.ConnectTimeout
	}
	return defaultConnectTimeout
}

func (t *Transport) publishTimeout() time.Duration {
	if t.PublishTimeout > 0 {
		return t.PublishTimeout
	}
	return defaultPublishTimeout
}

func (t *Transport) logger() sparkplugb.Logger {
	if t.Logger != nil {
		return t.Logger
	}
	return sparkplugb.NopLogger()
}

func pahoProps(ps []UserProperty) paho.UserProperties {
	out := make(paho.UserProperties, len(ps))
	for i, p := range ps {
		out[i] = paho.UserProperty{Key: p.Key, Value: p.Value}
	}
	return out
}

// Connect opens a connection to opts.BrokerURL with MQTT 5.0, in place of the
// current one, which it ends first as Disconnect does but without calling the
// OnConnectionLost of that connection. It returns once the broker accepted
// the connection, ctx ended or ConnectTimeout passed; an attempt that ends
// does not connect later. A Disconnect meanwhile aborts it, and Connect
// returns an error wrapping mqtt.ErrConnectionLost. A second Connect waits
// for the first, or for its own ctx.
//
// The CONNECT has Clean Start set and no Session Expiry Interval (0), as
// Sparkplug B 3.0.0 asks of MQTT 5 clients; opts.CleanSession must be true.
func (t *Transport) Connect(ctx context.Context, opts mqtt.ConnectOpts) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("sparkplugb: connect: %w", err)
	}
	if !opts.CleanSession {
		return fmt.Errorf("sparkplugb: connect: %w", ErrCleanSessionRequired)
	}
	if err := t.checkConfig(); err != nil {
		return fmt.Errorf("sparkplugb: connect: %w", err)
	}
	b, err := parseBroker(opts.BrokerURL)
	if err != nil {
		return fmt.Errorf("sparkplugb: connect: %w", err)
	}

	t.mu.Lock()
	if t.connecting == nil {
		t.connecting = make(chan struct{}, 1)
	}
	connecting := t.connecting
	t.mu.Unlock()
	select {
	case connecting <- struct{}{}:
		defer func() { <-connecting }()
	case <-ctx.Done():
		return fmt.Errorf("sparkplugb: connect: %w", ctx.Err())
	}

	// One connection at a time: the current one ends, with a DISCONNECT,
	// before the next is opened. Its OnConnectionLost is not called: the
	// caller replaced it.
	t.mu.Lock()
	prev := t.cur
	c := newConn()
	t.cur, t.onLost = c, nil
	t.mu.Unlock()
	// The messages of c that wait for OnMessage are dropped when c ends.
	context.AfterFunc(c.ctx, func() { t.dropEnded(c) })
	if prev != nil {
		prev.end()
	}

	cctx, cancel := context.WithTimeoutCause(ctx, t.connectTimeout(), errConnectTimeout)
	defer cancel()
	// Disconnect, or the end of the transport's interest, aborts the attempt.
	stop := context.AfterFunc(c.ctx, cancel)
	defer stop()

	fail := func(err error) error {
		aborted := c.ctx.Err() != nil // Disconnect ended the attempt
		t.release(c)
		c.end()
		switch {
		case ctx.Err() != nil:
			return fmt.Errorf("sparkplugb: connect: %w", ctx.Err())
		case context.Cause(cctx) == errConnectTimeout:
			return errConnectTimeout
		case aborted:
			return fmt.Errorf("sparkplugb: connect: %w", mqtt.ErrConnectionLost)
		}
		return fmt.Errorf("sparkplugb: connect: %w", err)
	}

	raw, err := dial(cctx, b, t.tlsConfig(cctx))
	if err != nil {
		return fail(err)
	}
	nc := newNetConn(raw, t.publishTimeout())
	testHookDialed()
	if !c.setNet(nc) {
		_ = nc.Close()
		return fail(mqtt.ErrConnectionLost)
	}

	client := paho.NewClient(paho.ClientConfig{
		ClientID:          opts.ClientID,
		Conn:              c.wire,
		Session:           c.sess,
		OnPublishReceived: []func(paho.PublishReceived) (bool, error){t.receiver(c)},
		PacketTimeout:     t.publishTimeout(),
		// The end of a connection is observed through Done: paho calls
		// these after it, on goroutines of its own.
		OnClientError:      func(error) {},
		OnServerDisconnect: func(*paho.Disconnect) {},
	})
	cp := &paho.Connect{
		ClientID:   opts.ClientID,
		CleanStart: true,
		KeepAlive:  keepAlive,
	}
	if opts.Username != "" {
		cp.UsernameFlag, cp.Username = true, opts.Username
		cp.PasswordFlag, cp.Password = true, []byte(opts.Password)
	}
	if opts.WillTopic != "" {
		cp.WillMessage = &paho.WillMessage{
			Topic:   opts.WillTopic,
			Payload: opts.WillPayload,
			QoS:     opts.WillQoS,
			Retain:  opts.WillRetained,
		}
		if len(t.UserProperties) > 0 {
			cp.WillProperties = &paho.WillProperties{User: pahoProps(t.UserProperties)}
		}
	}
	if _, err := client.Connect(cctx, cp); err != nil {
		return fail(err)
	}
	testHookConnected()
	// up is false when Disconnect ended the attempt as it succeeded.
	up := c.setClient(client)
	t.mu.Lock()
	current := up && t.cur == c
	if current {
		t.onLost = opts.OnConnectionLost
	}
	t.mu.Unlock()
	if !current {
		if !up {
			// end ran before the client was set, and left it to us.
			shut(nc, c.wire, packets.DisconnectNormalDisconnection)
		}
		go t.wait(c, client)
		return fail(mqtt.ErrConnectionLost)
	}
	go t.watch(c, client)
	return nil
}

// release detaches c if it is still the current connection and returns the
// connection-lost callback to fire, so that each connection reports its end
// once. c's context ends either way.
func (t *Transport) release(c *conn) func(error) {
	defer c.cancel()
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.cur != c {
		return nil
	}
	lost := t.onLost
	t.cur, t.onLost = nil, nil
	return lost
}

// watch reports the end of a connection that the transport did not end:
// OnConnectionLost first, then the entry for the Logger, which it queues
// and does not wait for (since mqtt5/v0.4.0).
func (t *Transport) watch(c *conn, client *paho.Client) {
	t.wait(c, client)
	if lost := t.release(c); lost != nil {
		err := lostError(c.cause())
		lost(err)
		t.infof("mqtt5: connection lost: %v", err)
	}
	c.end()
}

// lostError is the error OnConnectionLost receives for a connection that
// ended for cause, which may be unknown (nil).
func lostError(cause error) error {
	if cause == nil {
		return mqtt.ErrConnectionLost
	}
	return fmt.Errorf("%w: %w", mqtt.ErrConnectionLost, cause)
}

// Test hooks: a Disconnect between the dial and the end of Connect.
var (
	testHookDialed    = func() {}
	testHookConnected = func() {}
)

// wait waits for paho to shut a connection down, then closes its session
// state, which paho closes only when it created it.
func (t *Transport) wait(c *conn, client *paho.Client) {
	<-client.Done()
	_ = c.sess.Close()
}

// current returns the connection and its client, or a nil client when the
// transport is not connected.
func (t *Transport) current() (*conn, *paho.Client) {
	t.mu.Lock()
	c := t.cur
	t.mu.Unlock()
	if c == nil {
		return nil, nil
	}
	return c, c.connected()
}

// opErr is the error of a Publish or Subscribe that failed with err.
func opErr(what string, c *conn, ctx, octx context.Context, timeout, err error) error {
	switch {
	case c.lost():
		return fmt.Errorf("sparkplugb: %s: %w", what, mqtt.ErrConnectionLost)
	case ctx.Err() != nil:
		return fmt.Errorf("sparkplugb: %s: %w", what, ctx.Err())
	case context.Cause(octx) == timeout:
		return timeout
	}
	return fmt.Errorf("sparkplugb: %s: %w", what, err)
}

// Publish sends a message, with the transport's UserProperties, and for QoS
// 1 and 2 waits for its acknowledgement. Paho writes the message to the
// connection on the calling goroutine, so when Publish returns the message
// is ahead of every later one or was not sent. A publish whose ctx has ended
// does not start.
func (t *Transport) Publish(ctx context.Context, topic string, qos byte, retained bool, payload []byte) error {
	c, client := t.current()
	if client == nil {
		return errNotConnected
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("sparkplugb: publish: %w", err)
	}
	pctx, cancel := context.WithTimeoutCause(ctx, t.publishTimeout(), errPublishTimeout)
	defer cancel()
	stop := context.AfterFunc(c.ctx, cancel)
	defer stop()

	p := &paho.Publish{QoS: qos, Retain: retained, Topic: topic, Payload: payload}
	if len(t.UserProperties) > 0 {
		p.Properties = &paho.PublishProperties{User: pahoProps(t.UserProperties)}
	}
	if _, err := client.Publish(pctx, p); err != nil {
		return opErr("publish", c, ctx, pctx, errPublishTimeout, err)
	}
	return nil
}

// Subscribe subscribes to the topic filter and waits for the SUBACK. The
// handler receives the messages of the connection whose topic the filter
// matches, from the moment Subscribe is called; a failed Subscribe removes
// it. A message that matches the filters of several Subscribe calls goes to
// each handler, with a payload of its own.
func (t *Transport) Subscribe(ctx context.Context, topic string, qos byte, handler mqtt.MessageHandler) error {
	return t.SubscribeIdentity(ctx, topic, qos, func(topic string, payload []byte, _ mqtt.ResolveFunc) { handler(topic, payload) })
}

// SubscribeIdentity is Subscribe for a handler that may ask who published
// each message (mqtt.IdentitySubscriber): the edge, host and app runtimes
// subscribe with it. When ResolveIdentity is set, each message comes with an
// mqtt.ResolveFunc that resolves its publisher once, the first time it or
// OnMessage asks, and gives the same answer to both: a
// sparkplugb.PublisherIdentity that is IdentityResolved, with the Identity
// and the ClaimSource its Trust rests on, or IdentityFailed, with the
// resolver's error, a panic (ErrResolverPanicked), a runtime.Goexit
// (sparkplugb.ErrCallbackExited) or ErrUnsupportedTrust. The ResolveFunc
// may be called on any goroutine, also once the handler returned; a call
// while the other one resolves waits for its answer. Without ResolveIdentity the ResolveFunc is nil, and the runtimes see the
// publisher IdentityUnresolved.
func (t *Transport) SubscribeIdentity(ctx context.Context, topic string, qos byte, handler mqtt.IdentityHandler) error {
	c, client := t.current()
	if client == nil {
		return errNotConnected
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("sparkplugb: subscribe: %w", err)
	}
	sctx, cancel := context.WithTimeoutCause(ctx, t.publishTimeout(), errSubTimeout)
	defer cancel()
	stop := context.AfterFunc(c.ctx, cancel)
	defer stop()

	id := c.addSub(topic, handler)
	_, err := client.Subscribe(sctx, &paho.Subscribe{
		Subscriptions: []paho.SubscribeOptions{{Topic: topic, QoS: qos}},
	})
	if err != nil {
		c.removeSub(id)
		return opErr("subscribe", c, ctx, sctx, errSubTimeout, err)
	}
	return nil
}

// Disconnect ends the current connection with a DISCONNECT (reason code
// 0x00, which makes the broker discard the will) and calls its
// OnConnectionLost; it aborts a Connect in progress. No message is
// delivered to a handler once it has returned, except one whose delivery
// had already started.
func (t *Transport) Disconnect(ctx context.Context) error {
	return t.disconnect(packets.DisconnectNormalDisconnection)
}

// DisconnectWithWill is Disconnect with reason code 0x04, "Disconnect with
// Will Message" (MQTT 5.0, 3.14.2.1): the broker publishes the will of the
// connection, after its Will Delay Interval (MQTT 5.0, 3.1.3.2.2; this
// transport sets none). Sparkplug B 3.0.0 requires it of an edge node that
// sends a DISCONNECT over MQTT 5.0 (6.4.25), and the edge node uses it
// (mqtt.WillDisconnecter). It never returns errors.ErrUnsupported: a
// connection without a will may send the reason code too. A nil error means
// the DISCONNECT was written, or that there was no connection to end, not
// that the broker published the will.
func (t *Transport) DisconnectWithWill(ctx context.Context) error {
	return t.disconnect(packets.DisconnectDisconnectWithWillMessage)
}

// disconnect ends the current connection with a DISCONNECT with reason code
// reason; one that is still connecting is aborted.
func (t *Transport) disconnect(reason byte) error {
	t.mu.Lock()
	c := t.cur
	t.mu.Unlock()
	if c == nil {
		return nil
	}
	lost := t.release(c)
	c.endWith(reason)
	if lost != nil {
		lost(mqtt.ErrConnectionLost)
	}
	return nil
}

// receiver returns paho's callback for the messages of c: it queues each
// for OnMessage, when set, and hands it to the handlers whose filters match
// its topic. It calls none of the application's callbacks: paho delivers
// every message of the connection on this goroutine, and reads none of the
// connection while it waits.
func (t *Transport) receiver(c *conn) func(paho.PublishReceived) (bool, error) {
	return func(pr paho.PublishReceived) (bool, error) {
		select {
		case <-c.ctx.Done(): // the transport let go of the connection
			return false, nil
		default:
		}
		p := pr.Packet
		hs := c.handlers(p.Topic)
		in := newInbound(t, p)
		if t.OnMessage != nil {
			t.enqueue(c, in)
		}
		var resolve mqtt.ResolveFunc
		switch {
		case t.ResolveIdentity == nil:
		case in.metaSize > MaxPublisherMetadataBytes:
			resolve = publisherTooLarge // keeps nothing of the message
		default:
			resolve = in.publisher
		}
		for i, h := range hs {
			payload := p.Payload
			if i > 0 {
				payload = bytes.Clone(payload)
			}
			h(p.Topic, payload, resolve)
		}
		return len(hs) > 0, nil
	}
}

// metadata builds the Metadata of a received PUBLISH.
func (t *Transport) metadata(p *paho.Publish) Metadata {
	m := Metadata{Topic: p.Topic, QoS: p.QoS, Retain: p.Retain, Duplicate: p.Duplicate()}
	if pp := p.Properties; pp != nil {
		m.ContentType = pp.ContentType
		m.ResponseTopic = pp.ResponseTopic
		m.CorrelationData = pp.CorrelationData
		m.PayloadFormat = pp.PayloadFormat
		m.MessageExpiry = pp.MessageExpiry
		m.SubscriptionIdentifier = pp.SubscriptionIdentifier
		if len(pp.User) > 0 {
			m.UserProperties = make([]UserProperty, len(pp.User))
			for i, u := range pp.User {
				m.UserProperties[i] = UserProperty{Key: u.Key, Value: u.Value}
			}
		}
	}
	if sp, err := topic.Parse(p.Topic); err == nil {
		m.Sparkplug = &sp
	}
	m.Claims = classify(m.Sparkplug, m.UserProperties, t.BrokerContract)
	return m
}

// inbound is a received message whose Metadata and Identity are made once,
// when first asked for, by OnMessage or by a runtime (ResolveFunc), on
// whichever goroutine asks first; a second one waits for the first answer.
//
// It keeps the message without its payload: a runtime may hold its
// ResolveFunc for as long as the consumer of its reports blocks.
type inbound struct {
	t        *Transport
	p        *paho.Publish // without the payload; nil once meta is made
	size     int           // what it holds of the queue for OnMessage
	metaSize int           // about what its Metadata holds

	mu       sync.Mutex
	meta     *Metadata
	resolved bool
	id       Identity
	err      error
}

func newInbound(t *Transport, p *paho.Publish) *inbound {
	head := *p
	head.Payload = nil
	in := &inbound{t: t, p: &head, metaSize: len(p.Topic)}
	if pp := p.Properties; pp != nil {
		in.metaSize += len(pp.ContentType) + len(pp.ResponseTopic) + len(pp.CorrelationData)
		for _, u := range pp.User {
			in.metaSize += userPropertySize + len(u.Key) + len(u.Value)
		}
	}
	in.size = in.metaSize + len(p.Payload)
	return in
}

// MaxPublisherMetadataBytes is about how many bytes of Metadata (the topic,
// the properties and User Properties) a message may have for a runtime to
// ask ResolveIdentity for its publisher. The runtime may keep the Metadata
// of many messages until it asks, and does not see how large it is. The
// publisher of a message with more is sparkplugb.IdentityFailed, with
// ErrMetadataTooLarge, without asking; OnMessage gets such a message, and
// its Identity, all the same (since mqtt5/v0.7.0).
const MaxPublisherMetadataBytes = 16 << 10

// userPropertySize is about what a User Property holds besides its strings:
// its entries in the packet, in Metadata.UserProperties and in Claims.
const userPropertySize = 128

// ErrMetadataTooLarge is the error of the publisher of a message with more
// Metadata than MaxPublisherMetadataBytes (since mqtt5/v0.7.0).
var ErrMetadataTooLarge = errors.New("sparkplugb: mqtt5: the message has too much metadata to resolve its publisher")

// publisherTooLarge is the mqtt.ResolveFunc of such a message.
func publisherTooLarge() sparkplugb.PublisherIdentity {
	return sparkplugb.PublisherIdentity{Result: sparkplugb.IdentityFailed, Err: ErrMetadataTooLarge}
}

func (in *inbound) metadata() Metadata {
	in.mu.Lock()
	defer in.mu.Unlock()
	return in.metadataLocked()
}

func (in *inbound) metadataLocked() Metadata {
	if in.meta == nil {
		m := in.t.metadata(in.p)
		in.meta, in.p = &m, nil
	}
	return *in.meta
}

// identity resolves the publisher once (ResolveIdentity is set). A resolver
// that calls runtime.Goexit leaves the identity failed with
// sparkplugb.ErrCallbackExited, and is not asked again.
func (in *inbound) identity() (Identity, error) {
	in.mu.Lock()
	defer in.mu.Unlock()
	if !in.resolved {
		in.resolved = true
		in.err = errResolverExited // until the resolver returns
		in.id, in.err = in.t.resolve(in.metadataLocked())
	}
	return in.id, in.err
}

// publisher is the mqtt.ResolveFunc of the message.
func (in *inbound) publisher() sparkplugb.PublisherIdentity {
	id, err := in.identity()
	if err != nil {
		return sparkplugb.PublisherIdentity{Result: sparkplugb.IdentityFailed, Err: err}
	}
	return sparkplugb.PublisherIdentity{Result: sparkplugb.IdentityResolved, Identity: id, Source: sourceOf(id.Trust)}
}

// sourceOf is the kind of claim a Trust rests on: the topic for
// TrustClaimed, a User Property for TrustUnverifiedClaim and
// TrustBrokerAttested, none otherwise.
func sourceOf(t Trust) ClaimSource {
	switch t {
	case TrustClaimed:
		return SourceTopic
	case TrustUnverifiedClaim, TrustBrokerAttested:
		return SourceUserProperty
	}
	return 0
}

// resolve calls ResolveIdentity and checks the Trust it returns against the
// claims of the message. A panic is an error; a runtime.Goexit goes on to
// the caller.
func (t *Transport) resolve(m Metadata) (id Identity, err error) {
	defer func() {
		if r := recover(); r != nil {
			id, err = Identity{}, fmt.Errorf("%w: %v", ErrResolverPanicked, r)
			t.logger().Errorf("mqtt5: %v", err)
		}
	}()
	id, err = t.ResolveIdentity(m)
	if err != nil {
		return Identity{}, err
	}
	if id.Trust > TrustVerified || !m.supports(id.Trust) {
		return Identity{}, fmt.Errorf("%w: %s", ErrUnsupportedTrust, id.Trust)
	}
	return id, nil
}
