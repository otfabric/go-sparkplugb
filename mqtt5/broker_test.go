// SPDX-License-Identifier: MIT

package mqtt5

import (
	"crypto/tls"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/packets"
)

// fakeBroker is an MQTT 5 broker on loopback, enough for the transport and
// the runtimes: CONNECT, PUBLISH at QoS 0 and 1 (delivered at QoS 0, with
// the publisher's properties, as a broker forwards them), retained
// messages, SUBSCRIBE, the will, DISCONNECT and PINGREQ. Its knobs make it
// misbehave.
type fakeBroker struct {
	t  *testing.T
	ln net.Listener

	mu       sync.Mutex
	clients  map[*client]bool
	retained map[string]*packets.Publish
	connects []*packets.Connect
	discos   []byte // reason codes of the DISCONNECTs received
	pubs     []*packets.Publish

	// connack, when not 0, is the reason code of every CONNACK.
	connack byte
	// silentConnect: no CONNACK; silentAcks: no PUBACK or SUBACK.
	silentConnect, silentAcks bool
	// refuseSub is a filter whose SUBACK refuses it (0x87).
	refuseSub string
	// refusePub is a topic whose PUBACK refuses it (0x87).
	refusePub string
	// connected receives every client once its CONNACK is sent.
	connected chan *client
}

type client struct {
	b    *fakeBroker
	c    net.Conn
	wmu  sync.Mutex
	id   string
	will *packets.Publish
	subs []string
}

func startFakeBroker(t *testing.T) *fakeBroker {
	t.Helper()
	return startFakeBrokerTLS(t, nil)
}

// startFakeBrokerTLS starts the broker behind TLS with cfg, or on plain TCP
// when cfg is nil.
func startFakeBrokerTLS(t *testing.T, cfg *tls.Config) *fakeBroker {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if cfg != nil {
		ln = tls.NewListener(ln, cfg)
	}
	b := &fakeBroker{
		t: t, ln: ln,
		clients:   map[*client]bool{},
		retained:  map[string]*packets.Publish{},
		connected: make(chan *client, 64),
	}
	var wg sync.WaitGroup
	t.Cleanup(func() {
		_ = ln.Close()
		b.mu.Lock()
		for c := range b.clients {
			_ = c.c.Close()
		}
		b.mu.Unlock()
		wg.Wait()
	})
	wg.Go(func() {
		for {
			nc, err := ln.Accept()
			if err != nil {
				return
			}
			c := &client{b: b, c: nc}
			b.mu.Lock()
			b.clients[c] = true
			b.mu.Unlock()
			wg.Go(func() { c.serve() })
		}
	})
	return b
}

func (b *fakeBroker) url() string { return "tcp://" + b.ln.Addr().String() }

func (b *fakeBroker) set(f func(b *fakeBroker)) {
	b.mu.Lock()
	defer b.mu.Unlock()
	f(b)
}

func (c *client) write(cp *packets.ControlPacket) error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	_ = c.c.SetWriteDeadline(time.Now().Add(5 * time.Second))
	_, err := cp.WriteTo(c.c)
	return err
}

func (c *client) serve() {
	b := c.b
	graceful := false
	defer func() {
		_ = c.c.Close()
		b.mu.Lock()
		delete(b.clients, c)
		will := c.will
		b.mu.Unlock()
		if !graceful && will != nil {
			b.route(will)
		}
	}()
	for {
		cp, err := packets.ReadPacket(c.c)
		if err != nil {
			return
		}
		switch p := cp.Content.(type) {
		case *packets.Connect:
			b.mu.Lock()
			b.connects = append(b.connects, p)
			code, silent := b.connack, b.silentConnect
			b.mu.Unlock()
			c.id = p.ClientID
			if p.WillFlag {
				c.will = &packets.Publish{Topic: p.WillTopic, Payload: p.WillMessage, QoS: p.WillQOS, Retain: p.WillRetain, Properties: p.WillProperties}
			}
			if silent {
				continue
			}
			ack := packets.NewControlPacket(packets.CONNACK)
			ack.Content.(*packets.Connack).ReasonCode = code
			if c.write(ack) != nil || code != 0 {
				return
			}
			select {
			case b.connected <- c:
			default:
			}
		case *packets.Publish:
			b.mu.Lock()
			b.pubs = append(b.pubs, p)
			silent, refuse := b.silentAcks, b.refusePub
			b.mu.Unlock()
			if p.QoS > 0 && !silent {
				ack := packets.NewControlPacket(packets.PUBACK)
				ack.Content.(*packets.Puback).PacketID = p.PacketID
				if p.Topic == refuse {
					ack.Content.(*packets.Puback).ReasonCode = 0x87
				}
				_ = c.write(ack)
			}
			if p.Topic != refuse {
				b.route(p)
			}
		case *packets.Subscribe:
			b.mu.Lock()
			silent, refuse := b.silentAcks, b.refuseSub
			b.mu.Unlock()
			if silent {
				continue
			}
			ack := packets.NewControlPacket(packets.SUBACK)
			sa := ack.Content.(*packets.Suback)
			sa.PacketID = p.PacketID
			var granted []string
			for _, s := range p.Subscriptions {
				if s.Topic == refuse {
					sa.Reasons = append(sa.Reasons, 0x87)
					continue
				}
				sa.Reasons = append(sa.Reasons, 0)
				granted = append(granted, s.Topic)
			}
			b.mu.Lock()
			c.subs = append(c.subs, granted...)
			var keep []*packets.Publish
			for name, r := range b.retained {
				for _, f := range granted {
					if match(f, name) {
						keep = append(keep, r)
						break
					}
				}
			}
			b.mu.Unlock()
			_ = c.write(ack)
			for _, r := range keep {
				_ = c.deliver(r, true)
			}
		case *packets.Disconnect:
			b.mu.Lock()
			b.discos = append(b.discos, p.ReasonCode)
			b.mu.Unlock()
			graceful = p.ReasonCode != 0x04
			return
		case *packets.Pingreq:
			_ = c.write(packets.NewControlPacket(packets.PINGRESP))
		}
	}
}

// deliver sends p to the client at QoS 0, its properties as they are.
func (c *client) deliver(p *packets.Publish, retained bool) error {
	cp := packets.NewControlPacket(packets.PUBLISH)
	out := cp.Content.(*packets.Publish)
	out.Topic, out.Payload, out.Retain, out.Properties = p.Topic, p.Payload, retained, p.Properties
	if out.Properties == nil {
		out.Properties = &packets.Properties{}
	}
	return c.write(cp)
}

// route delivers p to every client with a matching subscription, once
// each, and keeps it when it is retained.
func (b *fakeBroker) route(p *packets.Publish) {
	b.mu.Lock()
	if p.Retain {
		if len(p.Payload) == 0 {
			delete(b.retained, p.Topic)
		} else {
			b.retained[p.Topic] = p
		}
	}
	var to []*client
	for c := range b.clients {
		if slices.ContainsFunc(c.subs, func(f string) bool { return match(f, p.Topic) }) {
			to = append(to, c)
		}
	}
	b.mu.Unlock()
	for _, c := range to {
		_ = c.deliver(p, false)
	}
}

// subscribed reports whether a client holds a subscription to filter.
func (b *fakeBroker) subscribed(filter string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	for c := range b.clients {
		if slices.Contains(c.subs, filter) {
			return true
		}
	}
	return false
}

// inject publishes as the broker would forward a message of another client.
func (b *fakeBroker) inject(topic string, payload []byte, props ...packets.User) {
	b.route(&packets.Publish{Topic: topic, Payload: payload, Properties: &packets.Properties{User: props}})
}

// waitClient returns the next client to connect.
func (b *fakeBroker) waitClient(t *testing.T) *client {
	t.Helper()
	select {
	case c := <-b.connected:
		return c
	case <-time.After(10 * time.Second):
		t.Fatal("no client connected")
		return nil
	}
}

// kick sends the client a DISCONNECT with the reason code and closes it.
func (c *client) kick(code byte) {
	cp := packets.NewControlPacket(packets.DISCONNECT)
	cp.Content.(*packets.Disconnect).ReasonCode = code
	_ = c.write(cp)
	_ = c.c.Close()
}

func (b *fakeBroker) disconnects() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.discos)
}

func (b *fakeBroker) published() []*packets.Publish {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.pubs)
}

func (b *fakeBroker) lastConnect(t *testing.T) *packets.Connect {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.connects) == 0 {
		t.Fatal("no CONNECT")
	}
	return b.connects[len(b.connects)-1]
}

// waitUntil polls cond for up to 10 seconds.
func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
