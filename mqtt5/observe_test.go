// SPDX-License-Identifier: MIT

package mqtt5

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"testing"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/mqtt"
)

// The handlers receive the messages while OnMessage or ResolveIdentity has
// not returned: the goroutine that delivers them waits for neither.
func TestHandlersDoNotWaitForTheObserver(t *testing.T) {
	for _, where := range []string{"OnMessage", "ResolveIdentity"} {
		t.Run(where, func(t *testing.T) {
			b := startFakeBroker(t)
			release := make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			defer unblock()
			var obs observed
			tr := &Transport{OnMessage: obs.add}
			if where == "OnMessage" {
				tr.OnMessage = func(m Message) {
					if m.Topic == "t/1" {
						<-release
					}
					obs.add(m)
				}
			} else {
				tr.ResolveIdentity = func(m Metadata) (Identity, error) {
					if m.Topic == "t/1" {
						<-release
					}
					return Identity{}, nil
				}
			}
			connect(t, tr, opts(b, "sub", nil))
			var got received
			subscribe(t, tr, "t/+", got.handler)
			b.inject("t/1", []byte("1"))
			b.inject("t/2", []byte("2"))
			waitUntil(t, "both messages at the handler", func() bool { return got.count() == 2 })
			unblock()
			if msgs := obs.wait(t, 2); msgs[0].Topic != "t/1" || msgs[1].Topic != "t/2" {
				t.Errorf("observed %s, %s: want them in order", msgs[0].Topic, msgs[1].Topic)
			}
		})
	}
}

// A runtime's ResolveFunc may be called on another goroutine, once the
// handler returned, while OnMessage resolves the same message: the
// resolver is asked once, and both get its answer.
func TestResolveFuncOffTheHandler(t *testing.T) {
	b := startFakeBroker(t)
	var mu sync.Mutex
	calls := 0
	var obs observed
	tr := &Transport{OnMessage: obs.add, ResolveIdentity: func(m Metadata) (Identity, error) {
		mu.Lock()
		calls++
		mu.Unlock()
		return Identity{Name: m.Topic, Trust: TrustClaimed}, nil
	}}
	connect(t, tr, opts(b, "sub", nil))
	const n = 50
	ids := make(chan sparkplugb.PublisherIdentity, n)
	var wg sync.WaitGroup
	if err := tr.SubscribeIdentity(context.Background(), "spBv1.0/#", 0, func(_ string, _ []byte, resolve mqtt.ResolveFunc) {
		wg.Go(func() { ids <- resolve() })
	}); err != nil {
		t.Fatal(err)
	}
	for i := range n {
		b.inject(fmt.Sprintf("spBv1.0/g/NDATA/e%d", i), nil)
	}
	msgs := obs.wait(t, n)
	wg.Wait()
	close(ids)
	seen := map[string]bool{}
	for id := range ids {
		seen[id.Identity.Name] = true
	}
	for _, m := range msgs {
		if !seen[m.Identity.Name] || m.Identity.Name != m.Topic {
			t.Errorf("OnMessage identity %q for %s", m.Identity.Name, m.Topic)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if calls != n || len(seen) != n {
		t.Errorf("resolver asked %d times, %d identities: want %d", calls, len(seen), n)
	}
}

// The messages that wait for OnMessage are bounded by count: the ones
// beyond are not observed, and counted; the handlers receive them all.
func TestObservationsBoundedByCount(t *testing.T) {
	b := startFakeBroker(t)
	release := make(chan struct{})
	var obs observed
	tr := &Transport{OnMessage: func(m Message) {
		if m.Topic == "t/first" {
			<-release
		}
		obs.add(m)
	}}
	connect(t, tr, opts(b, "sub", nil))
	var got received
	subscribe(t, tr, "t/+", got.handler)
	b.inject("t/first", nil)
	waitUntil(t, "the first message at the observer", func() bool { return got.count() == 1 && tr.observing() == 0 })
	const extra = 5
	for range MaxQueuedObservations + extra {
		b.inject("t/next", nil)
	}
	waitUntil(t, "every message at the handler", func() bool { return got.count() == 1+MaxQueuedObservations+extra })
	if d := tr.Stats().ObservationsDropped; d != extra {
		t.Errorf("dropped %d, want %d", d, extra)
	}
	close(release)
	obs.wait(t, 1+MaxQueuedObservations)
}

// The messages that wait for OnMessage are bounded by size too.
func TestObservationsBoundedBySize(t *testing.T) {
	b := startFakeBroker(t)
	release := make(chan struct{})
	var obs observed
	tr := &Transport{OnMessage: func(m Message) {
		if m.Topic == "t/first" {
			<-release
		}
		obs.add(m)
	}}
	connect(t, tr, opts(b, "sub", nil))
	var got received
	subscribe(t, tr, "t/+", got.handler)
	b.inject("t/first", nil)
	waitUntil(t, "the first message at the observer", func() bool { return got.count() == 1 && tr.observing() == 0 })
	const size = 1 << 20
	fit := MaxQueuedObservationBytes / (size + len("t/next"))
	for range fit + 2 {
		b.inject("t/next", make([]byte, size))
	}
	waitUntil(t, "every message at the handler", func() bool { return got.count() == 1+fit+2 })
	if d := tr.Stats().ObservationsDropped; d != 2 {
		t.Errorf("dropped %d, want 2", d)
	}
	close(release)
	obs.wait(t, 1+fit)
}

// The messages that still wait for OnMessage when their connection ends are
// not observed, and counted.
func TestObservationsEndWithTheConnection(t *testing.T) {
	b := startFakeBroker(t)
	release := make(chan struct{})
	var obs observed
	tr := &Transport{OnMessage: func(m Message) {
		if m.Topic == "t/first" {
			<-release
		}
		obs.add(m)
	}}
	connect(t, tr, opts(b, "sub", nil))
	var got received
	subscribe(t, tr, "t/+", got.handler)
	b.inject("t/first", nil)
	b.inject("t/next", nil)
	waitUntil(t, "both messages at the handler", func() bool { return got.count() == 2 })
	if err := tr.Disconnect(context.Background()); err != nil {
		t.Fatal(err)
	}
	close(release)
	waitUntil(t, "the drop", func() bool { return tr.Stats().ObservationsDropped == 1 })
	if msgs := obs.wait(t, 1); len(msgs) != 1 {
		t.Errorf("observed %d", len(msgs))
	}
}

// A resolver that calls runtime.Goexit, asked by a runtime off the handler,
// gives a failed identity that wraps sparkplugb.ErrCallbackExited, and the
// connection goes on.
func TestResolveFuncGoexit(t *testing.T) {
	b := startFakeBroker(t)
	var lost lostLog
	tr := &Transport{Logger: sparkplugb.NopLogger(), ResolveIdentity: func(Metadata) (Identity, error) {
		runtime.Goexit()
		return Identity{}, nil
	}}
	connect(t, tr, opts(b, "sub", &lost))
	ids := make(chan sparkplugb.PublisherIdentity, 2)
	if err := tr.SubscribeIdentity(context.Background(), "t", 0, func(_ string, _ []byte, resolve mqtt.ResolveFunc) {
		go func() {
			done := make(chan struct{})
			go func() { defer close(done); ids <- resolve() }() // ends in the resolver
			<-done
			ids <- resolve() // asked again: not resolved again
		}()
	}); err != nil {
		t.Fatal(err)
	}
	b.inject("t", nil)
	id := <-ids
	if id.Result != sparkplugb.IdentityFailed || !errors.Is(id.Err, sparkplugb.ErrCallbackExited) {
		t.Errorf("identity %+v: want failed with ErrCallbackExited", id)
	}
	if len(ids) != 0 {
		t.Error("the goroutine that exited sent an identity")
	}
	if errs := lost.get(); len(errs) != 0 {
		t.Errorf("lost: %v", errs)
	}
}
