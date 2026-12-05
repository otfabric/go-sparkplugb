// SPDX-License-Identifier: MIT

package mqtt5

import (
	"fmt"
	"sync"

	sparkplugb "github.com/otfabric/go-sparkplugb"
)

const (
	// MaxQueuedObservations bounds the messages of a connection that wait
	// for OnMessage: beyond it, a message is not observed, and counted
	// (Stats.ObservationsDropped). Its handlers receive it either way.
	MaxQueuedObservations = 1024
	// MaxQueuedObservationBytes bounds the size of the messages of a
	// connection that wait for OnMessage, their topics, payloads and
	// properties: beyond it, a message is not observed, and counted. A
	// message is queued when none waits, whatever its size.
	MaxQueuedObservationBytes = 16 << 20
)

// Stats are counters of a Transport, across its connections.
type Stats struct {
	// ObservationsDropped counts the messages that OnMessage did not
	// receive: MaxQueuedObservations or MaxQueuedObservationBytes were
	// reached, or their connection ended before their turn.
	ObservationsDropped uint64
	// TLSCallbacksAbandoned counts the TLSConfig callbacks that did not
	// return within their Connect: their handshake failed, and they went on
	// unwaited for. TLSCallbacksRunning are those of them still running.
	// TLSCallbacksNotCalled counts the callbacks not called, their
	// handshake failed, while MaxAbandonedTLSCallbacks ran (since
	// mqtt5/v0.3.0).
	TLSCallbacksAbandoned uint64
	TLSCallbacksRunning   int
	TLSCallbacksNotCalled uint64
	// LogEntriesDropped counts the entries not written to the Logger:
	// MaxQueuedLogEntries of them waited (since mqtt5/v0.4.0).
	LogEntriesDropped uint64
}

// Stats returns the counters of t. It is safe to call at any time.
func (t *Transport) Stats() Stats {
	t.logs.mu.Lock()
	logsDropped := t.logs.dropped
	t.logs.mu.Unlock()
	t.tlsb.mu.Lock()
	defer t.tlsb.mu.Unlock()
	return Stats{
		ObservationsDropped:   t.dropped.Load(),
		TLSCallbacksAbandoned: t.tlsb.abandoned,
		TLSCallbacksRunning:   t.tlsb.running,
		TLSCallbacksNotCalled: t.tlsb.notCalled,
		LogEntriesDropped:     logsDropped,
	}
}

// observer is the queue of the messages of one connection that wait for
// OnMessage, and the goroutine that delivers them, in order. The goroutine
// runs while messages wait, and is started by the first one: paho's
// goroutine, which delivers the messages to the handlers, never waits for
// OnMessage, ResolveIdentity or the Logger.
type observer struct {
	mu      sync.Mutex
	queue   []*inbound
	bytes   int
	running bool
}

// enqueue queues in for OnMessage, or counts it as dropped when the queue of
// c is full. On paho's goroutine.
func (t *Transport) enqueue(c *conn, in *inbound) {
	o := &c.obs
	o.mu.Lock()
	if len(o.queue) >= MaxQueuedObservations || len(o.queue) > 0 && o.bytes+in.size > MaxQueuedObservationBytes {
		o.mu.Unlock()
		t.dropped.Add(1)
		return
	}
	o.queue = append(o.queue, in)
	o.bytes += in.size
	start := !o.running
	o.running = true
	o.mu.Unlock()
	if start {
		go t.observeAll(c)
	}
}

// next returns the next message of c's queue, or false, and stops the
// goroutine, when none waits.
func (o *observer) next() (*inbound, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if len(o.queue) == 0 {
		o.running = false
		o.queue = nil
		return nil, false
	}
	in := o.queue[0]
	o.queue[0] = nil
	o.queue = o.queue[1:]
	o.bytes -= in.size
	return in, true
}

// observeAll hands the queued messages of c to OnMessage, in order, until
// none waits. Once c has ended, they are dropped. A callback that ends the
// goroutine (runtime.Goexit) ends the observation of its message only: the
// next ones go on on a new goroutine.
func (t *Transport) observeAll(c *conn) {
	returned := false
	defer func() {
		if !returned {
			go t.observeAll(c)
		}
	}()
	for {
		in, ok := c.obs.next()
		if !ok {
			returned = true
			return
		}
		if c.ctx.Err() != nil {
			t.dropped.Add(1)
			continue
		}
		t.observe(in)
	}
}

// observe resolves the identity of a message and hands it to OnMessage. A
// panic is logged. A callback that calls runtime.Goexit is logged, and the
// message goes no further.
func (t *Transport) observe(in *inbound) {
	msg := Message{Metadata: in.metadata()}
	stage := "ResolveIdentity"
	returned := false
	defer func() {
		if returned {
			return
		}
		if r := recover(); r != nil {
			t.logger().Errorf("mqtt5: OnMessage panicked: %v", r)
			return
		}
		// runtime.Goexit, which a deferred function cannot stop: the
		// observing goroutine ends here, and observeAll goes on.
		t.logger().Errorf("mqtt5: %s called runtime.Goexit", stage)
	}()
	if t.ResolveIdentity != nil {
		msg.Identity, msg.IdentityErr = in.identity()
	}
	stage = "OnMessage"
	t.OnMessage(msg)
	returned = true
}

// errResolverExited is the IdentityErr of a message whose resolver called
// runtime.Goexit.
var errResolverExited = fmt.Errorf("sparkplugb: mqtt5: ResolveIdentity: %w", sparkplugb.ErrCallbackExited)
