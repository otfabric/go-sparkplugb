// SPDX-License-Identifier: MIT

package edge

import (
	"context"
	"errors"
	"fmt"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/internal/callback"
	"github.com/otfabric/go-sparkplugb/internal/routine"
	"github.com/otfabric/go-sparkplugb/payload"
)

// Fenced persistence of the node's bdSeq (policy 1.8).
//
// Connect reserves the bdSeq of the node with its state, Connecting: one
// Connect at a time, a walk to another server included, so one write of the
// bdSeq is in flight per node. It calls the BdSeqStore with none of the
// node's locks held, on a goroutine of its own, and waits for it within its
// context and the node's life (Close). A call that returned, with or without
// an error, and one that panicked or ended its goroutine have a known
// outcome; the bdSeq of the attempt is used only once its Store returned
// nil, so no will (the NDEATH of the CONNECT) and no NBIRTH carries a bdSeq
// that is not stored. A call still running when the wait ends has an unknown
// one: Connect stops waiting, counts the call as abandoned, and fails with
// ErrBdSeqUncertain.
//
// While a call of the store runs, the next Connect waits for it within its
// own context, and fails with ErrBdSeqUncertain if it is still running then;
// it never calls the store beside it, so a write that lands late cannot
// overwrite a newer one. Once the call has ended, that Connect reconciles:
// it loads what the store holds, and stores the next value from there, as
// every Connect does. A store that also implements ConditionalBdSeqStore is
// written with StoreBdSeqIf, conditional on the value loaded.

// ErrBdSeqUncertain is returned by Connect when a call of the BdSeqStore
// did not return within Connect's context (or before Close): whether a
// Store reached the store is not known, and no bdSeq was used. The next
// Connect waits for that call to end before it calls the store again, and
// returns ErrBdSeqUncertain while it is still running.
var ErrBdSeqUncertain = errors.New("sparkplugb: the outcome of a BdSeqStore call is not known")

// ErrBdSeqChanged is what a ConditionalBdSeqStore returns from StoreBdSeqIf
// when the store no longer holds the value given as old. Connect fails with
// it; the next Connect loads the bdSeq again.
var ErrBdSeqChanged = errors.New("sparkplugb: the stored bdSeq changed")

// BdSeqStoreContext is a BdSeqStore whose calls take a context. When the
// BdSeqStore of a Config implements it, the node calls LoadBdSeq and
// StoreBdSeq instead of Load and Store, with a context that ends with the
// context of Connect and with Close: the store should return when it ends.
type BdSeqStoreContext interface {
	LoadBdSeq(ctx context.Context) (uint64, error)
	StoreBdSeq(ctx context.Context, bdSeq uint64) error
}

// ConditionalBdSeqStore is a BdSeqStore that can make a write conditional on
// the value it replaces. When the BdSeqStore of a Config implements it, the
// node writes with StoreBdSeqIf instead of Store or StoreBdSeq.
type ConditionalBdSeqStore interface {
	// StoreBdSeqIf stores bdSeq only if the store holds old, atomically with
	// that comparison, and returns ErrBdSeqChanged otherwise.
	StoreBdSeqIf(ctx context.Context, old, bdSeq uint64) error
}

// errStoreExited is the outcome of a BdSeqStore call that ended its
// goroutine with runtime.Goexit: nothing of the attempt is used.
var errStoreExited = fmt.Errorf("sparkplugb: BdSeqStore: %w", sparkplugb.ErrCallbackExited)

// storeCall is a call of the BdSeqStore. err and finished are set, under
// n.mu, before done is closed.
type storeCall struct {
	done     chan struct{}
	err      error
	finished bool
}

// nextBdSeq loads the bdSeq of the node and stores the next one for the
// Connect of connection gen, and returns it with the encoded NDEATH that
// carries it, the will of the CONNECT. Called with none of the node's locks
// held.
func (n *Node) nextBdSeq(ctx context.Context, gen uint64) (uint64, []byte, error) {
	var loaded uint64
	err := n.callStore(ctx, gen, "BdSeqStore.Load", func(sctx context.Context) (err error) {
		if s, ok := n.cfg.BdSeqStore.(BdSeqStoreContext); ok {
			loaded, err = s.LoadBdSeq(sctx)
		} else {
			loaded, err = n.cfg.BdSeqStore.Load()
		}
		return err
	})
	if err != nil {
		return 0, nil, fmt.Errorf("sparkplugb: load bdSeq: %w", err)
	}
	next := (loaded + 1) % 256
	// Encoded before it is stored: a will that cannot be encoded (it can,
	// the NDEATH having the bdSeq only) stores nothing.
	will, err := payload.Encode(ndeath(next))
	if err == nil {
		err = n.callStore(ctx, gen, "BdSeqStore.Store", func(sctx context.Context) error {
			switch s := n.cfg.BdSeqStore.(type) {
			case ConditionalBdSeqStore:
				return s.StoreBdSeqIf(sctx, loaded, next)
			case BdSeqStoreContext:
				return s.StoreBdSeq(sctx, next)
			default:
				return n.cfg.BdSeqStore.Store(next)
			}
		})
	}
	if err != nil {
		return 0, nil, fmt.Errorf("sparkplugb: store bdSeq: %w", err)
	}
	return next, will, nil
}

// callStore calls f, a call of the BdSeqStore for the Connect of connection
// gen, and returns its error. The call holds the node's store reservation
// (n.storing) from before it starts until it has ended: callStore first
// waits, within ctx and the node's life, for a call an earlier Connect
// abandoned, and fails with ErrBdSeqUncertain if that is still running.
//
// f runs on a goroutine of the node's group, all of it application code, so
// Close does not wait for it, and callStore waits for it within ctx and the
// node's life. It returns a Failure when f panicked, errStoreExited when it
// ended its goroutine, and ErrBdSeqUncertain, the call counted as abandoned
// unless it ended meanwhile, when the wait ended first (ErrClosed with
// Close).
func (n *Node) callStore(ctx context.Context, gen uint64, name string, f func(context.Context) error) error {
	c := &storeCall{done: make(chan struct{})}
	for {
		n.mu.Lock()
		if n.ended(gen) {
			closed := n.closed
			n.mu.Unlock()
			if closed {
				return ErrClosed
			}
			return errConnectEnded
		}
		prev := n.storing
		if prev == nil {
			n.storing = c
			n.mu.Unlock()
			break
		}
		n.mu.Unlock()
		select {
		case <-prev.done:
		case <-ctx.Done():
			return fmt.Errorf("%w: an earlier call is still running: %w", ErrBdSeqUncertain, ctx.Err())
		case <-n.life.Done():
			return ErrClosed
		}
	}

	sctx, cancel := context.WithCancel(ctx)
	stopLife := context.AfterFunc(n.life, cancel)
	n.owned.Go(func(r *routine.Run) {
		var err error
		returned := false
		defer func() {
			if !returned {
				err = errStoreExited
			}
			stopLife()
			cancel()
			n.mu.Lock()
			c.err, c.finished = err, true
			n.storing = nil // c holds it until it ends
			n.mu.Unlock()
			close(c.done)
		}()
		r.App(func() {
			fail := callback.Try(name, func() { err = f(sctx) })
			if fail != nil {
				err = fail
				callback.Report(n.cfg.Logger, fail) // no lock of the node held
			}
		})
		returned = true
	})

	select {
	case <-c.done:
		return c.err
	case <-ctx.Done():
	case <-n.life.Done():
	}
	// A call that ends as the wait does is taken as uncertain too: the next
	// Connect finds it ended, and loads what the store holds.
	n.mu.Lock()
	if !c.finished {
		n.storeAbandoned++
	}
	n.mu.Unlock()
	if n.life.Err() != nil {
		return ErrClosed
	}
	return fmt.Errorf("%w: %s did not return: %w", ErrBdSeqUncertain, name, ctx.Err())
}
