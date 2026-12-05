// SPDX-License-Identifier: MIT

package lock

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func TestLock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := New()
		ctx := context.Background()
		if err := m.Lock(ctx, nil); err != nil {
			t.Fatal(err)
		}
		if m.TryLock() {
			t.Fatal("TryLock took a held mutex")
		}
		cctx, cancel := context.WithCancel(ctx)
		cancel()
		if err := m.Lock(cctx, nil); !errors.Is(err, context.Canceled) {
			t.Errorf("Lock with an ended ctx: %v", err)
		}
		stop := make(chan struct{})
		close(stop)
		if err := m.Lock(ctx, stop); !errors.Is(err, ErrStopped) {
			t.Errorf("Lock after stop: %v", err)
		}
		if m.LockWithin(ctx, time.Second) {
			t.Error("LockWithin took a held mutex")
		}
		if m.LockWithin(cctx, time.Hour) {
			t.Error("LockWithin with an ended ctx took a held mutex")
		}
		got := make(chan error, 1)
		go func() { got <- m.Lock(ctx, nil) }()
		synctest.Wait()
		m.Unlock()
		if err := <-got; err != nil {
			t.Fatal(err)
		}
		go func() {
			time.Sleep(time.Second)
			m.Unlock()
		}()
		if !m.LockWithin(ctx, time.Hour) {
			t.Error("LockWithin did not take the mutex once released")
		}
		m.Unlock()
		if !m.LockWithin(ctx, time.Second) {
			t.Error("LockWithin did not take a free mutex")
		}
		m.Unlock()
	})
}

func TestUnlockOfUnlocked(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("no panic")
		}
	}()
	New().Unlock()
}
