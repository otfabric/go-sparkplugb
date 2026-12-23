// SPDX-License-Identifier: MIT

package deliver

import (
	"sync"

	sparkplugb "github.com/otfabric/go-sparkplugb"
)

// Logger is a sparkplugb.Logger that queues its entries for a Logger of the
// application, which the worker writes, in order. No goroutine of the
// runtime but the worker's calls that Logger: the transport's goroutine and
// the runtime's own make their entries and go on.
//
// The entries are bounded at max; an entry beyond it is dropped and counted.
// Only the worker writes them, one goroutine at a time: once it has stopped
// (the runtime's Close), the entries it did not write and those made after
// are dropped and counted, never written on another goroutine.
type Logger struct {
	l     sparkplugb.Logger
	max   int
	drain *Drain

	mu      sync.Mutex
	entries []logEntry
	writing bool // a goroutine writes the entries (write)
	stopped bool // the worker has stopped: nothing writes entries any more (Discard)
	dropped uint64
}

// maxLogBatch is how many entries the worker writes before it goes on with
// what else is queued: a Logger that is slower than its entries come does
// not keep the worker from the callbacks.
const maxLogBatch = 16

type logLevel uint8

const (
	levelDebug logLevel = iota
	levelInfo
	levelWarn
	levelError
)

type logEntry struct {
	level  logLevel
	format string
	args   []any
}

// NewLogger returns a Logger of w that writes to l, keeping at most max
// entries.
func NewLogger(w *Worker, l sparkplugb.Logger, max int) *Logger {
	q := &Logger{l: l, max: max}
	q.drain = w.Drain(q.write)
	return q
}

func (q *Logger) add(level logLevel, format string, args []any) {
	q.mu.Lock()
	if q.stopped || len(q.entries) >= q.max {
		q.dropped++
		q.mu.Unlock()
		return
	}
	q.entries = append(q.entries, logEntry{level, format, args})
	q.mu.Unlock()
	if !q.drain.Kick() { // the worker was stopped: nothing will write it
		q.Discard()
	}
}

func (q *Logger) Debugf(format string, args ...any) { q.add(levelDebug, format, args) }
func (q *Logger) Infof(format string, args ...any)  { q.add(levelInfo, format, args) }
func (q *Logger) Warnf(format string, args ...any)  { q.add(levelWarn, format, args) }
func (q *Logger) Errorf(format string, args ...any) { q.add(levelError, format, args) }

// write is the worker's drain: it writes at most maxLogBatch of the queued
// entries on the worker's goroutine, one at a time, in order, and queues
// itself again behind the rest of the worker's queue when more wait, unless another goroutine of the worker writes them: one
// goroutine at a time calls the application's Logger. A Logger that ends the goroutine with
// runtime.Goexit loses its entry; the rest are written by the next goroutine
// of the worker.
func (q *Logger) write() {
	q.mu.Lock()
	if q.writing {
		q.mu.Unlock()
		return
	}
	q.writing = true
	q.mu.Unlock()
	returned := false
	defer func() {
		if !returned {
			q.mu.Lock()
			q.writing = false
			q.mu.Unlock()
			q.drain.Kick()
		}
	}()
	for n := 0; ; n++ {
		q.mu.Lock()
		if len(q.entries) == 0 {
			q.entries = nil
			q.writing = false // with the check: an entry added after it is written by its own caller
			q.mu.Unlock()
			returned = true
			return
		}
		if n == maxLogBatch {
			q.writing = false
			q.mu.Unlock()
			returned = true
			q.drain.Kick()
			return
		}
		e := q.entries[0]
		q.entries[0] = logEntry{}
		q.entries = q.entries[1:]
		q.mu.Unlock()
		switch e.level {
		case levelDebug:
			q.l.Debugf(e.format, e.args...)
		case levelInfo:
			q.l.Infof(e.format, e.args...)
		case levelWarn:
			q.l.Warnf(e.format, e.args...)
		default:
			q.l.Errorf(e.format, e.args...)
		}
	}
}

// Discard drops the queued entries and every entry made from now on,
// counted: the runtime's Close, once the worker has stopped.
func (q *Logger) Discard() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.stopped = true
	q.dropped += uint64(len(q.entries))
	q.entries = nil
}

// Dropped returns the number of entries not written.
func (q *Logger) Dropped() uint64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.dropped
}
