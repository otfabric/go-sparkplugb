// SPDX-License-Identifier: MIT

package mqtt5

import (
	"fmt"
	"sync"
	"time"

	sparkplugb "github.com/otfabric/go-sparkplugb"
)

const (
	// MaxQueuedObservations bounds the messages of a Transport that wait
	// for OnMessage: beyond it, a message is not observed, and counted
	// (Stats.ObservationsDropped). Its handlers receive it either way.
	MaxQueuedObservations = 1024
	// MaxQueuedObservationBytes bounds the size of the messages of a
	// Transport that wait for OnMessage, their topics, payloads and
	// properties, with about 128 bytes for each User Property besides its
	// strings (since mqtt5/v0.7.0): beyond it, a message is not observed, and counted. A
	// message is queued when none waits, whatever its size.
	MaxQueuedObservationBytes = 16 << 20
	// MaxAbandonedObservations bounds the calls of OnMessage (with
	// ResolveIdentity) that did not return within ObservationTimeout and
	// still run, over all the connections of a Transport (since
	// mqtt5/v0.6.0). While that many run, a message is not observed, and
	// counted (Stats.ObservationsDropped). A call that does not return holds
	// a goroutine each, and no more: the messages that waited behind it go
	// on without it, or are dropped.
	MaxAbandonedObservations = 4
)

// defaultObservationTimeout is ObservationTimeout when it is zero.
const defaultObservationTimeout = 5 * time.Second

// MaxObservationTimeout is the largest ObservationTimeout a Transport may
// have: Connect refuses a larger one, and a negative one, with
// sparkplugb.ErrInvalidConfig (since mqtt5/v0.6.0).
const MaxObservationTimeout = time.Minute

// Stats are counters of a Transport, across its connections.
type Stats struct {
	// ObservationsDropped counts the messages that OnMessage did not
	// receive: MaxQueuedObservations or MaxQueuedObservationBytes were
	// reached, their connection ended before their turn, or
	// MaxAbandonedObservations calls ran (since mqtt5/v0.6.0).
	ObservationsDropped uint64
	// ObservationsAbandoned counts the calls of OnMessage, with
	// ResolveIdentity, that did not return within ObservationTimeout: the
	// next messages went on without them. ObservationsRunning are those of
	// them still running (since mqtt5/v0.6.0).
	ObservationsAbandoned uint64
	ObservationsRunning   int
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
	// MaxQueuedLogEntries of them waited (since mqtt5/v0.4.0), or the Logger
	// panicked or called runtime.Goexit on them (since mqtt5/v0.5.0).
	LogEntriesDropped uint64
}

// Stats returns the counters of t. It is safe to call at any time.
func (t *Transport) Stats() Stats {
	t.logs.mu.Lock()
	logsDropped := t.logs.dropped
	t.logs.mu.Unlock()
	t.obs.mu.Lock()
	obsAbandoned, obsRunning := t.obs.abandoned, t.obs.running
	t.obs.mu.Unlock()
	t.tlsb.mu.Lock()
	defer t.tlsb.mu.Unlock()
	return Stats{
		ObservationsDropped:   t.dropped.Load(),
		ObservationsAbandoned: obsAbandoned,
		ObservationsRunning:   obsRunning,
		TLSCallbacksAbandoned: t.tlsb.abandoned,
		TLSCallbacksRunning:   t.tlsb.running,
		TLSCallbacksNotCalled: t.tlsb.notCalled,
		LogEntriesDropped:     logsDropped,
	}
}

// observationTimeout is the bound of a call of OnMessage. Connect has
// checked ObservationTimeout; one changed afterwards is held within the
// bound all the same.
func (t *Transport) observationTimeout() time.Duration {
	switch d := t.ObservationTimeout; {
	case d <= 0:
		return defaultObservationTimeout
	case d > MaxObservationTimeout:
		return MaxObservationTimeout
	default:
		return d
	}
}

// checkConfig reports a field of t outside its range, with
// sparkplugb.ErrInvalidConfig.
func (t *Transport) checkConfig() error {
	if d := t.ObservationTimeout; d < 0 || d > MaxObservationTimeout {
		return fmt.Errorf("%w: mqtt5: ObservationTimeout %v is outside 0 to MaxObservationTimeout (%v)",
			sparkplugb.ErrInvalidConfig, d, MaxObservationTimeout)
	}
	return nil
}

// observer is the queue of the messages of a Transport that wait for
// OnMessage, over its connections, and the goroutine that delivers them, in
// order: the lane (since mqtt5/v0.6.0). The lane runs while messages wait,
// and is started by the first one: paho's goroutine, which delivers the
// messages to the handlers, never waits for OnMessage, ResolveIdentity or
// the Logger. A call that does not return within ObservationTimeout is
// abandoned, and counted until it returns: the lane goes on on a new
// goroutine, unless MaxAbandonedObservations calls run. The messages of a
// connection that ends are dropped when it ends.
type observer struct {
	mu        sync.Mutex
	queue     []observation
	bytes     int
	lane      bool   // a goroutine delivers the queue, or is in a call that has not overrun
	running   int    // calls abandoned that still run
	abandoned uint64 // calls abandoned in all
}

// observation is a message that waits for OnMessage, with its connection.
type observation struct {
	c  *conn
	in *inbound
}

// call is a call of OnMessage, with ResolveIdentity, by the lane.
type call struct {
	done      bool // returned, or ended its goroutine; under observer.mu
	abandoned bool // overran ObservationTimeout; under observer.mu
}

// enqueue queues in, a message of c, for OnMessage, or counts it as dropped
// when the queue is full or MaxAbandonedObservations calls run. On paho's
// goroutine.
func (t *Transport) enqueue(c *conn, in *inbound) {
	o := &t.obs
	o.mu.Lock()
	if o.running >= MaxAbandonedObservations ||
		len(o.queue) >= MaxQueuedObservations || len(o.queue) > 0 && o.bytes+in.size > MaxQueuedObservationBytes {
		o.mu.Unlock()
		t.dropped.Add(1)
		return
	}
	o.queue = append(o.queue, observation{c: c, in: in})
	o.bytes += in.size
	start := !o.lane
	o.lane = true
	o.mu.Unlock()
	if start {
		go t.observeAll()
	}
}

// next returns the next message of the queue, or false, and stops the lane,
// when none waits.
func (o *observer) next() (observation, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if len(o.queue) == 0 {
		o.lane = false
		o.queue = nil
		return observation{}, false
	}
	ob := o.queue[0]
	o.queue[0] = observation{}
	o.queue = o.queue[1:]
	o.bytes -= ob.in.size
	return ob, true
}

// dropEnded drops, and counts, the messages of c that wait for OnMessage:
// c has ended. It runs when c ends, not when the call in progress returns.
func (t *Transport) dropEnded(c *conn) {
	o := &t.obs
	o.mu.Lock()
	kept, n := o.queue[:0], 0
	for _, ob := range o.queue {
		if ob.c == c {
			o.bytes -= ob.in.size
			n++
			continue
		}
		kept = append(kept, ob)
	}
	clear(o.queue[len(kept):])
	o.queue = kept
	o.mu.Unlock()
	t.dropped.Add(uint64(n))
}

// observeAll hands the queued messages to OnMessage, in order, until none
// waits, or until a call is abandoned: the lane then goes on on another
// goroutine. A message whose connection has ended is dropped. A callback
// that ends the goroutine (runtime.Goexit) ends the observation of its
// message only: the next ones go on on a new goroutine.
func (t *Transport) observeAll() {
	for {
		ob, ok := t.obs.next()
		if !ok {
			return
		}
		if ob.c.ctx.Err() != nil {
			t.dropped.Add(1)
			continue
		}
		if !t.observeWithin(ob.in) {
			return
		}
	}
}

// observeWithin calls observe for in on the lane's goroutine, and reports
// whether the lane goes on on it: false when the call overran
// ObservationTimeout, and was abandoned meanwhile.
func (t *Transport) observeWithin(in *inbound) bool {
	cl := &call{}
	timer := time.AfterFunc(t.observationTimeout(), func() { t.abandon(cl) })
	returned := false
	defer func() {
		if returned {
			return
		}
		// runtime.Goexit, which a deferred function cannot stop: the lane
		// goes on on a new goroutine, unless it went on already.
		timer.Stop()
		if !t.obs.finish(cl) {
			go t.observeAll()
		}
	}()
	t.observe(in)
	returned = true
	timer.Stop()
	return !t.obs.finish(cl)
}

// finish records that the call cl has returned, and reports whether it was
// abandoned first.
func (o *observer) finish(cl *call) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	cl.done = true
	if cl.abandoned {
		o.running--
	}
	return cl.abandoned
}

// abandon gives up on the call cl, which overran ObservationTimeout: it is
// counted until it returns, and the lane goes on on a new goroutine. While
// MaxAbandonedObservations calls run, the messages that wait are dropped,
// and counted, and so are those that arrive until one of them returns.
func (t *Transport) abandon(cl *call) {
	o := &t.obs
	o.mu.Lock()
	if cl.done {
		o.mu.Unlock()
		return
	}
	cl.abandoned = true
	o.running++
	o.abandoned++
	var dropped int
	goOn := false
	switch {
	case o.running >= MaxAbandonedObservations:
		dropped = len(o.queue)
		clear(o.queue)
		o.queue, o.bytes, o.lane = nil, 0, false
	case len(o.queue) == 0:
		o.lane = false
	default:
		goOn = true // o.lane stays set: the new goroutine is the lane
	}
	o.mu.Unlock()
	t.dropped.Add(uint64(dropped))
	if goOn {
		go t.observeAll()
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
		// observing goroutine ends here, and the lane goes on.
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
