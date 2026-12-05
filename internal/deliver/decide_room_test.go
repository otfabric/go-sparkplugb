// SPDX-License-Identifier: MIT

package deliver

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/otfabric/go-sparkplugb/internal/routine"
)

// HasRoom tells whether the next decision is asked; OnRoom's function is
// called each time an abandoned decision returns, and only then.
func TestDecideRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g routine.Group
		d := NewDecider(&g, 1)
		var rooms atomic.Int32
		d.OnRoom(func() { rooms.Add(1) })
		if !d.HasRoom() {
			t.Fatal("no room before any decision")
		}
		if err := d.Decide(context.Background(), time.Second, func(context.Context) {}); err != nil {
			t.Fatal(err)
		}
		release := make(chan struct{})
		if err := d.Decide(context.Background(), time.Second, func(context.Context) { <-release }); err == nil {
			t.Fatal("the late decision returned nil")
		}
		if d.HasRoom() {
			t.Error("room while the budget is spent")
		}
		synctest.Wait()
		if n := rooms.Load(); n != 0 {
			t.Errorf("OnRoom called %d times before the abandoned decision returned", n)
		}
		close(release)
		synctest.Wait()
		if n := rooms.Load(); n != 1 || !d.HasRoom() {
			t.Errorf("OnRoom called %d times, room %v, once it returned", n, d.HasRoom())
		}
	})
}
