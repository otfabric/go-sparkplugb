// SPDX-License-Identifier: MIT

// Package appframe recognises the application's code that a delivery
// worker of this module calls, by the frame it is called through, not by
// an identifier of the goroutine: the worker calls each callback through
// Call, and On reports whether Call's frame is on the calling goroutine's
// stack. It is the only place of the module that reads a stack.
//
// On may say false for a goroutine Call did call (a false negative): the
// code that asks then waits for that goroutine as for any other, within
// its bound, and counts what it leaves. It never says true for a goroutine
// that is not in a callback some delivery worker called; which worker,
// it cannot say: the code that asks counts what it does not wait for.
package appframe

import (
	"reflect"
	"runtime"
)

// Call calls f, the application's code. Its frame is what On looks for,
// so it is never inlined (TestCallNotInlined).
//
//go:noinline
func Call(f func()) {
	f()
}

// callEntry is the entry address of Call.
var callEntry = reflect.ValueOf(Call).Pointer()

// On reports whether the calling goroutine runs, at any depth, a function
// that Call called. It walks the whole stack, however deep.
func On() bool {
	pcs := make([]uintptr, 64)
	for {
		n := runtime.Callers(1, pcs)
		if n < len(pcs) {
			pcs = pcs[:n]
			break
		}
		pcs = make([]uintptr, 2*len(pcs))
	}
	frames := runtime.CallersFrames(pcs)
	for {
		f, more := frames.Next()
		if f.Entry == callEntry {
			return true
		}
		if !more {
			return false
		}
	}
}
