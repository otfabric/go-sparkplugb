// SPDX-License-Identifier: MIT

package mqtt5

import "sync"

// MaxQueuedLogEntries bounds the entries of a Transport that wait for its
// Logger, why each connection ended (since mqtt5/v0.4.0): beyond it, an entry
// is not written, and counted (Stats.LogEntriesDropped).
const MaxQueuedLogEntries = 64

// logLane is the queue of a transport's entries that wait for its Logger,
// and the goroutine that writes them, in order. The goroutine runs while
// entries wait, and is started by the first one: the goroutine that reports
// the end of a connection never waits for the Logger.
type logLane struct {
	mu      sync.Mutex
	queue   []logEntry
	running bool
	dropped uint64
}

type logEntry struct {
	format string
	args   []any
}

// infof queues an entry for the Logger at info level, or counts it as
// dropped when MaxQueuedLogEntries wait. Without a Logger it does nothing.
func (t *Transport) infof(format string, args ...any) {
	if t.Logger == nil {
		return
	}
	l := &t.logs
	l.mu.Lock()
	if len(l.queue) >= MaxQueuedLogEntries {
		l.dropped++
		l.mu.Unlock()
		return
	}
	l.queue = append(l.queue, logEntry{format, args})
	start := !l.running
	l.running = true
	l.mu.Unlock()
	if start {
		go t.writeLogs()
	}
}

// next returns the next entry, or false, and stops the goroutine, when none
// waits.
func (l *logLane) next() (logEntry, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.queue) == 0 {
		l.running = false
		l.queue = nil
		return logEntry{}, false
	}
	e := l.queue[0]
	l.queue[0] = logEntry{}
	l.queue = l.queue[1:]
	return e, true
}

// writeLogs writes the queued entries, in order, until none waits. A Logger
// that panics loses its entry; one that ends the goroutine (runtime.Goexit)
// too, and the next entries go on on a new goroutine.
func (t *Transport) writeLogs() {
	returned := false
	defer func() {
		if !returned {
			go t.writeLogs()
		}
	}()
	for {
		e, ok := t.logs.next()
		if !ok {
			returned = true
			return
		}
		t.writeLog(e)
	}
}

func (t *Transport) writeLog(e logEntry) {
	defer func() { _ = recover() }() // a Logger that panics loses its entry
	t.Logger.Infof(e.format, e.args...)
}
