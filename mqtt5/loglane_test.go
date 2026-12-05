// SPDX-License-Identifier: MIT

package mqtt5

import (
	"fmt"
	"runtime"
	"slices"
	"sync"
	"testing"

	sparkplugb "github.com/otfabric/go-sparkplugb"
)

// TestLogEntriesBounded (C5): while the Logger blocks, MaxQueuedLogEntries
// entries wait for it, the next are dropped and counted, and those that
// waited are written in order once it returns.
func TestLogEntriesBounded(t *testing.T) {
	l := newHeldLogger()
	tr := &Transport{Logger: l}
	tr.infof("entry %d", 0)
	if got := <-l.entered; got != "entry 0" {
		t.Fatalf("first entry %q", got)
	}
	const extra = 3
	for i := 1; i <= MaxQueuedLogEntries+extra; i++ {
		tr.infof("entry %d", i)
	}
	if d := tr.Stats().LogEntriesDropped; d != extra {
		t.Errorf("LogEntriesDropped %d, want %d", d, extra)
	}
	close(l.release)
	waitUntil(t, "the entries", func() bool { return len(l.lines()) == 1+MaxQueuedLogEntries })
	for i, line := range l.lines() {
		if want := fmt.Sprintf("entry %d", i); line != want {
			t.Fatalf("line %d is %q, want %q", i, line, want)
		}
	}
	waitUntil(t, "the writer to stop", func() bool {
		tr.logs.mu.Lock()
		defer tr.logs.mu.Unlock()
		return !tr.logs.running
	})
	(&Transport{}).infof("no Logger: nothing queued")
}

// exitingLogger panics on its first entry and calls runtime.Goexit on its
// second.
type exitingLogger struct {
	sparkplugb.Logger
	mu      sync.Mutex
	calls   int
	written []string
}

func (l *exitingLogger) Infof(format string, args ...any) {
	l.mu.Lock()
	l.calls++
	n := l.calls
	l.mu.Unlock()
	switch n {
	case 1:
		panic("logger")
	case 2:
		runtime.Goexit()
	}
	l.mu.Lock()
	l.written = append(l.written, fmt.Sprintf(format, args...))
	l.mu.Unlock()
}

// TestLoggerExits (C10): a Logger that panics or calls runtime.Goexit loses
// its entry only, and each entry lost is counted (LogEntriesDropped); the
// next is written.
func TestLoggerExits(t *testing.T) {
	l := &exitingLogger{Logger: sparkplugb.NopLogger()}
	tr := &Transport{Logger: l}
	for i := range 3 {
		tr.infof("entry %d", i)
	}
	waitUntil(t, "the third entry", func() bool {
		l.mu.Lock()
		defer l.mu.Unlock()
		return slices.Equal(l.written, []string{"entry 2"})
	})
	if d := tr.Stats().LogEntriesDropped; d != 2 {
		t.Errorf("LogEntriesDropped %d, want 2: the entry of the panic and the entry of the Goexit", d)
	}
}
