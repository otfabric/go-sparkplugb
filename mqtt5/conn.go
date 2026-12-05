// SPDX-License-Identifier: MIT

package mqtt5

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/url"
	"sync"
	"time"

	"github.com/eclipse/paho.golang/packets"
	"github.com/eclipse/paho.golang/paho"
	"github.com/eclipse/paho.golang/paho/session"
	"github.com/eclipse/paho.golang/paho/session/state"

	"github.com/otfabric/go-sparkplugb/mqtt"
)

// broker is a parsed broker URL.
type broker struct {
	addr   string
	tls    bool
	server string // host name, for the TLS ServerName
}

// parseBroker accepts tcp:// and mqtt:// (TCP, port 1883 by default), and
// ssl://, tls:// and mqtts:// (TLS, port 8883 by default).
func parseBroker(raw string) (broker, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return broker{}, fmt.Errorf("sparkplugb: broker URL: %w", err)
	}
	var b broker
	port := "1883"
	switch u.Scheme {
	case "tcp", "mqtt":
	case "ssl", "tls", "mqtts":
		b.tls, port = true, "8883"
	default:
		return broker{}, fmt.Errorf("sparkplugb: broker URL %q: scheme %q not supported (tcp, mqtt, ssl, tls, mqtts)", raw, u.Scheme)
	}
	if u.Hostname() == "" {
		return broker{}, fmt.Errorf("sparkplugb: broker URL %q: no host", raw)
	}
	if u.Port() != "" {
		port = u.Port()
	}
	b.server = u.Hostname()
	b.addr = net.JoinHostPort(b.server, port)
	return b, nil
}

// dial opens the network connection to b, with TLS when its scheme asks for
// it. A TLS configuration without a ServerName gets the broker's host name.
func dial(ctx context.Context, b broker, cfg *tls.Config) (net.Conn, error) {
	if !b.tls {
		var d net.Dialer
		return d.DialContext(ctx, "tcp", b.addr)
	}
	if cfg == nil {
		cfg = &tls.Config{}
	} else {
		cfg = cfg.Clone()
	}
	if cfg.ServerName == "" {
		cfg.ServerName = b.server
	}
	d := tls.Dialer{Config: cfg}
	return d.DialContext(ctx, "tcp", b.addr)
}

// netConn bounds every write by a deadline, so that a connection that stops
// draining cannot hold a writer for ever, and records the first read error,
// which is why the connection ended.
type netConn struct {
	net.Conn
	writeTimeout time.Duration

	mu       sync.Mutex
	readErr  error
	readDone chan struct{} // closed with the first read error
}

func newNetConn(c net.Conn, writeTimeout time.Duration) *netConn {
	return &netConn{Conn: c, writeTimeout: writeTimeout, readDone: make(chan struct{})}
}

func (c *netConn) Write(b []byte) (int, error) {
	if err := c.SetWriteDeadline(time.Now().Add(c.writeTimeout)); err != nil {
		return 0, err
	}
	return c.Conn.Write(b)
}

func (c *netConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if err != nil {
		c.mu.Lock()
		if c.readErr == nil {
			c.readErr = err
			close(c.readDone)
		}
		c.mu.Unlock()
	}
	return n, err
}

func (c *netConn) err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.readErr
}

// sessionState is paho's in-memory session state, one per connection, which
// also records a DISCONNECT from the server: why the connection ended.
type sessionState struct {
	session.SessionManager

	mu         sync.Mutex
	disconnect *packets.Disconnect
}

func newSessionState() *sessionState {
	return &sessionState{SessionManager: state.NewInMemory()}
}

func (s *sessionState) ConnectionLost(dp *packets.Disconnect) error {
	if dp != nil {
		s.mu.Lock()
		if s.disconnect == nil {
			s.disconnect = dp
		}
		s.mu.Unlock()
	}
	return s.SessionManager.ConnectionLost(dp)
}

func (s *sessionState) serverDisconnect() *packets.Disconnect {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.disconnect
}

// subscription is a handler of the runtime for a topic filter.
type subscription struct {
	id      uint64
	filter  string
	handler mqtt.IdentityHandler
}

// conn is one connection of a Transport, from the start of its Connect to
// its end. ctx ends when the transport lets go of it: by Disconnect, by the
// next Connect, or when the connection is lost.
type conn struct {
	ctx    context.Context
	cancel context.CancelFunc
	sess   *sessionState

	mu     sync.Mutex
	nc     *netConn
	wire   net.Conn // nc, safe for concurrent writers: paho's and shut's
	client *paho.Client
	subs   []subscription
	nextID uint64
	ended  bool // end has run: whatever is set after it is shut by its setter

	obs observer // the messages that wait for OnMessage
}

func newConn() *conn {
	c := &conn{sess: newSessionState()}
	c.ctx, c.cancel = context.WithCancel(context.Background())
	return c
}

func (c *conn) connected() *paho.Client {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.client
}

// lost reports whether the connection has ended or is ending.
func (c *conn) lost() bool {
	if c.ctx.Err() != nil {
		return true
	}
	c.mu.Lock()
	nc := c.nc
	c.mu.Unlock()
	return nc != nil && nc.err() != nil
}

func (c *conn) addSub(filter string, h mqtt.IdentityHandler) uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nextID++
	c.subs = append(c.subs, subscription{id: c.nextID, filter: filter, handler: h})
	return c.nextID
}

func (c *conn) removeSub(id uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, s := range c.subs {
		if s.id == id {
			c.subs = append(c.subs[:i:i], c.subs[i+1:]...)
			return
		}
	}
}

// handlers returns the handlers whose filters match the topic name, in the
// order they subscribed.
func (c *conn) handlers(name string) []mqtt.IdentityHandler {
	c.mu.Lock()
	defer c.mu.Unlock()
	var hs []mqtt.IdentityHandler
	for _, s := range c.subs {
		if match(s.filter, name) {
			hs = append(hs, s.handler)
		}
	}
	return hs
}

// quiesce is how long end waits for the broker to close the connection
// after a DISCONNECT, as PahoTransport gives its client 250 ms.
const quiesce = 250 * time.Millisecond

// setNet records the network connection of an attempt. It returns false,
// and the caller closes nc, when the connection has ended meanwhile.
func (c *conn) setNet(nc *netConn) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ended {
		return false
	}
	c.nc, c.wire = nc, packets.NewThreadSafeConn(nc)
	return true
}

// setClient records the client of a connection that is up. It returns
// false, and the caller shuts the connection, when it has ended meanwhile.
func (c *conn) setClient(client *paho.Client) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ended {
		return false
	}
	c.client = client
	return true
}

// end ends the connection, once, with a DISCONNECT with reason code 0x00
// (endWith).
func (c *conn) end() { c.endWith(packets.DisconnectNormalDisconnection) }

// endWith ends the connection, once. A connection that is up is shut, with a
// DISCONNECT with reason code reason. An attempt in progress ends with ctx:
// its Connect closes what it opened, and shuts a connection that came up
// meanwhile (setNet, setClient) with reason code 0x00.
func (c *conn) endWith(reason byte) {
	c.cancel()
	c.mu.Lock()
	if c.ended {
		c.mu.Unlock()
		return
	}
	c.ended = true
	nc, wire, up := c.nc, c.wire, c.client != nil
	c.mu.Unlock()
	if up {
		shut(nc, wire, reason)
	}
}

// shut ends a connection that is up: with a DISCONNECT with reason code
// reason, then up to quiesce for the broker to close it, then closing it.
// Reason code 0x00 (Normal disconnection) makes the broker discard the will,
// 0x04 (Disconnect with Will Message) publish it (MQTT 5.0, 3.14.2.1).
// Paho's goroutines wind down on their own: shut does not wait for them, so
// it can run on the goroutine that delivers messages.
func shut(nc *netConn, wire net.Conn, reason byte) {
	d := &paho.Disconnect{ReasonCode: reason}
	if _, err := d.Packet().WriteTo(wire); err == nil {
		t := time.NewTimer(quiesce)
		select {
		case <-nc.readDone:
		case <-t.C:
		}
		t.Stop()
	}
	_ = nc.Close()
}

// cause is why a connection that the transport did not end has ended.
func (c *conn) cause() error {
	if d := c.sess.serverDisconnect(); d != nil {
		if r := d.Reason(); r != "" {
			return fmt.Errorf("server sent DISCONNECT with reason code 0x%02X (%s)", d.ReasonCode, r)
		}
		return fmt.Errorf("server sent DISCONNECT with reason code 0x%02X", d.ReasonCode)
	}
	c.mu.Lock()
	nc := c.nc
	c.mu.Unlock()
	if nc != nil {
		return nc.err()
	}
	return nil
}
