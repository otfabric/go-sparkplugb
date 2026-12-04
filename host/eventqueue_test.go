// SPDX-License-Identifier: MIT

package host

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"

	sparkplugb "github.com/otfabric/go-sparkplugb"
)

// TestNodeEventQueueBound: while OnNodeEvent does not return, the facts
// found meanwhile wait up to MaxQueuedNodeEvents; those beyond are counted
// and not kept, and the rest are delivered in order once it returns.
func TestNodeEventQueueBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered, release := make(chan struct{}), make(chan struct{})
		var once sync.Once
		var mu sync.Mutex
		delivered := 0
		tr := newMockTransport()
		tr.unsettle() // OnNodeEvent blocks the delivery worker
		cfg := testConfig()
		cfg.OnNodeEvent = func(sparkplugb.NodeEvent) {
			mu.Lock()
			delivered++
			mu.Unlock()
			first := false
			once.Do(func() { first = true; close(entered) })
			if first {
				<-release
			}
		}
		a, err := New(tr, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer a.Close(context.Background())
		if err := a.Connect(context.Background()); err != nil {
			t.Fatal(err)
		}
		malformed := func() { tr.deliverToAll("spBv1.0/g1", nil) } // a fact: EventMalformed
		go malformed()                                             // its delivery blocks in OnNodeEvent
		<-entered
		const extra = 10
		for range MaxQueuedNodeEvents + extra {
			malformed()
		}
		if got := a.NodeEventsDropped(); got != extra {
			t.Errorf("NodeEventsDropped %d, want %d", got, extra)
		}
		close(release)
		synctest.Wait()
		mu.Lock()
		defer mu.Unlock()
		if delivered != 1+MaxQueuedNodeEvents {
			t.Errorf("%d facts delivered, want %d", delivered, 1+MaxQueuedNodeEvents)
		}
	})
}
