// SPDX-License-Identifier: MIT

// Package lock has a mutex whose waiters can give up: the runtimes hold it
// across a call of the transport, which may not return when its context
// ends, so the others that need it wait within a context or a bound.
package lock

import (
	"context"
	"errors"
	"time"
)

// ErrStopped is returned by Lock when its stop channel was closed first.
var ErrStopped = errors.New("lock: stopped")

// Mutex is a mutual exclusion lock that a waiter can give up on. Make it
// with New; the zero value is not usable.
type Mutex struct{ ch chan struct{} }

// New returns an unlocked Mutex.
func New() Mutex { return Mutex{ch: make(chan struct{}, 1)} }

// TryLock takes m if it is free, and reports whether it did.
func (m Mutex) TryLock() bool {
	select {
	case m.ch <- struct{}{}:
		return true
	default:
		return false
	}
}

// Lock takes m, waiting until ctx ends or stop is closed: then it returns
// ctx's error or ErrStopped, without m. A free m is taken whatever ctx and
// stop.
func (m Mutex) Lock(ctx context.Context, stop <-chan struct{}) error {
	if m.TryLock() {
		return nil
	}
	select {
	case m.ch <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-stop:
		return ErrStopped
	}
}

// LockWithin is Lock with a bound on the wait: it reports whether it took
// m before ctx ended and before max passed.
func (m Mutex) LockWithin(ctx context.Context, max time.Duration) bool {
	if m.TryLock() {
		return true
	}
	t := time.NewTimer(max)
	defer t.Stop()
	select {
	case m.ch <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	case <-t.C:
		return false
	}
}

// Unlock releases m, which must be held.
func (m Mutex) Unlock() {
	select {
	case <-m.ch:
	default:
		panic("lock: Unlock of an unlocked Mutex")
	}
}
