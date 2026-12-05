// SPDX-License-Identifier: MIT

package edge

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	sparkplugb "github.com/otfabric/go-sparkplugb"
	"github.com/otfabric/go-sparkplugb/internal/fake"
	"github.com/otfabric/go-sparkplugb/payload"
)

// gatedStore is a BdSeqStore with a value, whose calls can be held. A held
// Store writes first (commit) or not, and then waits for the gate without
// regard to its context, as a store on a hung file system does.
type gatedStore struct {
	mu          sync.Mutex
	v           uint64
	loads       int
	stores      int
	holdLoad    chan struct{} // the next Load waits for it, when set
	holdStore   chan struct{} // the next Store waits for it, when set
	commitFirst bool          // a held Store writes before it waits
	entered     chan struct{} // closed when a held call starts waiting
	onStore     func()        // called by each Store, before anything else
	onLoad      func()        // called by each Load, before anything else
}

func (s *gatedStore) take(hold *chan struct{}) (chan struct{}, chan struct{}) {
	g, e := *hold, s.entered
	*hold = nil
	return g, e
}

func (s *gatedStore) Load() (uint64, error) {
	if s.onLoad != nil {
		s.onLoad()
	}
	s.mu.Lock()
	s.loads++
	v := s.v
	g, e := s.take(&s.holdLoad)
	s.mu.Unlock()
	if g != nil {
		close(e)
		<-g
		s.mu.Lock()
		v = s.v
		s.mu.Unlock()
	}
	return v, nil
}

func (s *gatedStore) Store(v uint64) error {
	if s.onStore != nil {
		s.onStore()
	}
	s.mu.Lock()
	s.stores++
	g, e := s.take(&s.holdStore)
	if g == nil || s.commitFirst {
		s.v = v
	}
	s.mu.Unlock()
	if g != nil {
		close(e)
		<-g
	}
	return nil
}

func (s *gatedStore) value() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.v
}

func (s *gatedStore) calls() (loads, stores int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.loads, s.stores
}

// willBdSeq returns the bdSeq of the will of connection conn.
func willBdSeq(t *testing.T, tr *fake.Transport, conn int) uint64 {
	t.Helper()
	p, err := payload.Decode(tr.Opts(conn).WillPayload)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range p.Metrics {
		if m.GetName() == "bdSeq" {
			return m.GetLongValue()
		}
	}
	t.Fatal("no bdSeq in the will")
	return 0
}

// birthBdSeq returns the bdSeq of the last NBIRTH published.
func birthBdSeq(t *testing.T, tr *fake.Transport) uint64 {
	t.Helper()
	births := tr.Published(func(p fake.Pub) bool { return strings.Contains(p.Topic, "/NBIRTH/") })
	if len(births) == 0 {
		t.Fatal("no NBIRTH")
	}
	p, err := payload.Decode(births[len(births)-1].Payload)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range p.Metrics {
		if m.GetName() == "bdSeq" {
			return m.GetLongValue()
		}
	}
	t.Fatal("no bdSeq in the NBIRTH")
	return 0
}

// TestBdSeqStoreUncertain (C9): a Store that does not return within the
// context of Connect, whether it committed or not, fails that Connect with
// ErrBdSeqUncertain before anything goes to the transport. While it is
// still running the next Connect is refused at its own deadline without
// calling the store; once it has ended, Connect loads what the store holds
// and goes on from there. No will or NBIRTH carries a bdSeq that was not
// stored, and none reuses or goes back to one that may have been.
func TestBdSeqStoreUncertain(t *testing.T) {
	for _, commit := range []bool{true, false} {
		name := "hangs without writing"
		if commit {
			name = "commits then hangs"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				gate := make(chan struct{})
				st := &gatedStore{v: 41, holdStore: gate, commitFirst: commit, entered: make(chan struct{})}
				tr := &fake.Transport{}
				cfg := testConfig()
				cfg.BdSeqStore = st
				n, err := New(tr, cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer n.Close(context.Background())

				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				err = n.Connect(ctx)
				cancel()
				if !errors.Is(err, ErrBdSeqUncertain) || !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("Connect with a Store that hangs: %v, want ErrBdSeqUncertain", err)
				}
				if tr.Conns() != 0 {
					t.Fatal("the transport connected with a bdSeq not stored")
				}
				if s := n.State(); s != Disconnected {
					t.Fatalf("state %s, want disconnected", s)
				}

				// Fenced: refused at its deadline, the store not called beside it.
				ctx, cancel = context.WithTimeout(context.Background(), time.Second)
				err = n.Connect(ctx)
				cancel()
				if !errors.Is(err, ErrBdSeqUncertain) {
					t.Fatalf("Connect while the Store runs: %v, want ErrBdSeqUncertain", err)
				}
				if loads, stores := st.calls(); loads != 1 || stores != 1 {
					t.Fatalf("store called %d, %d times while a Store ran, want 1, 1", loads, stores)
				}
				n.mu.Lock()
				abandoned := n.storeAbandoned
				n.mu.Unlock()
				if abandoned != 1 {
					t.Errorf("%d store calls counted as abandoned, want 1", abandoned)
				}

				// Reconciled once the Store has ended.
				close(gate)
				synctest.Wait()
				if err := n.Connect(context.Background()); err != nil {
					t.Fatal(err)
				}
				want := uint64(42)
				if commit {
					want = 43
				}
				if got := willBdSeq(t, tr, 1); got != want {
					t.Errorf("will bdSeq %d, want %d", got, want)
				}
				if got := st.value(); got != want {
					t.Errorf("stored %d, want %d", got, want)
				}
				if err := n.PublishBirth(context.Background(), nil); err != nil {
					t.Fatal(err)
				}
				if got := birthBdSeq(t, tr); got != want {
					t.Errorf("NBIRTH bdSeq %d, want %d", got, want)
				}
			})
		})
	}
}

// TestBdSeqLoadLate (C9): a Load that returns after the deadline of Connect
// is not used; the next Connect waits for it, then loads again.
func TestBdSeqLoadLate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		st := &gatedStore{v: 7, holdLoad: gate, entered: make(chan struct{})}
		tr := &fake.Transport{}
		cfg := testConfig()
		cfg.BdSeqStore = st
		n, err := New(tr, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer n.Close(context.Background())
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		err = n.Connect(ctx)
		cancel()
		if !errors.Is(err, ErrBdSeqUncertain) {
			t.Fatalf("Connect: %v, want ErrBdSeqUncertain", err)
		}
		done := make(chan error, 1)
		go func() { done <- n.Connect(context.Background()) }() // waits for the Load
		synctest.Wait()
		if loads, _ := st.calls(); loads != 1 {
			t.Fatalf("%d Loads while one ran, want 1", loads)
		}
		close(gate)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if got := willBdSeq(t, tr, 1); got != 8 {
			t.Errorf("will bdSeq %d, want 8", got)
		}
	})
}

// exitingStore panics or ends its goroutine in Store, once.
type exitingStore struct {
	gatedStore
	exit  bool // runtime.Goexit, else panic
	armed bool
}

func (s *exitingStore) Store(v uint64) error {
	if s.armed {
		s.armed = false
		if s.exit {
			runtime.Goexit()
		}
		panic("store")
	}
	return s.gatedStore.Store(v)
}

// TestBdSeqStoreEnds (C9, C10): a Store that panics or ends its goroutine
// fails Connect, and the caller's goroutine goes on; the next Connect
// stores the next value from what is loaded, and no will or NBIRTH skips
// back.
func TestBdSeqStoreEnds(t *testing.T) {
	for _, exit := range []bool{false, true} {
		st := &exitingStore{gatedStore: gatedStore{v: 9}, exit: exit, armed: true}
		tr := &fake.Transport{}
		cfg := testConfig()
		cfg.BdSeqStore = st
		n, err := New(tr, cfg)
		if err != nil {
			t.Fatal(err)
		}
		err = n.Connect(context.Background())
		if exit && !errors.Is(err, sparkplugb.ErrCallbackExited) || err == nil {
			t.Fatalf("Connect (Goexit %t): %v", exit, err)
		}
		if tr.Conns() != 0 {
			t.Fatal("connected after the Store failed")
		}
		if err := n.Connect(context.Background()); err != nil {
			t.Fatal(err)
		}
		if got := willBdSeq(t, tr, 1); got != 10 {
			t.Errorf("will bdSeq %d, want 10", got)
		}
		if err := n.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
}

// TestBdSeqStoreCallsNode (C2): a store that calls the node deadlocks
// nothing: it is called with none of the node's locks held. A Connect from
// it is refused, the node being reserved by the Connect that calls it.
func TestBdSeqStoreCallsNode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var n *Node
		var inner error
		var state State
		st := &gatedStore{v: 3}
		st.onStore = func() {
			state = n.State()
			_ = n.BdSeq()
			inner = n.Connect(context.Background())
		}
		tr := &fake.Transport{}
		cfg := testConfig()
		cfg.BdSeqStore = st
		var err error
		n, err = New(tr, cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := n.Connect(context.Background()); err != nil {
			t.Fatal(err)
		}
		if state != Connecting || !errors.Is(inner, ErrAlreadyConnected) {
			t.Errorf("from the store: state %s, Connect %v", state, inner)
		}
		if err := n.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	})
}

// condStore is a ConditionalBdSeqStore whose value changes after the Load.
type condStore struct{ gatedStore }

func (s *condStore) StoreBdSeqIf(_ context.Context, old, v uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.v++ // another writer, between the Load and the Store
	if s.v != old {
		return ErrBdSeqChanged
	}
	s.v = v
	return nil
}

// TestBdSeqConditionalStore: a conditional store is written conditionally
// on the value loaded; a change in between fails Connect.
func TestBdSeqConditionalStore(t *testing.T) {
	st := &condStore{gatedStore{v: 5}}
	tr := &fake.Transport{}
	cfg := testConfig()
	cfg.BdSeqStore = st
	n, err := New(tr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close(context.Background())
	if err := n.Connect(context.Background()); !errors.Is(err, ErrBdSeqChanged) {
		t.Fatalf("Connect: %v, want ErrBdSeqChanged", err)
	}
	if tr.Conns() != 0 {
		t.Fatal("connected with a bdSeq not stored")
	}
}

// ctxStore is a BdSeqStoreContext that returns when its context ends.
type ctxStore struct{ gatedStore }

func (s *ctxStore) LoadBdSeq(context.Context) (uint64, error) { return s.Load() }

func (s *ctxStore) StoreBdSeq(ctx context.Context, v uint64) error {
	<-ctx.Done()
	return ctx.Err()
}

// TestBdSeqStoreContext: a store that takes a context is given Connect's,
// and its error fails Connect, with nothing uncertain.
func TestBdSeqStoreContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, err := New(&fake.Transport{}, func() Config { c := testConfig(); c.BdSeqStore = &ctxStore{}; return c }())
		if err != nil {
			t.Fatal(err)
		}
		defer n.Close(context.Background())
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := n.Connect(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Connect: %v, want the deadline", err)
		}
		synctest.Wait()
		n.mu.Lock()
		storing := n.storing
		n.mu.Unlock()
		if storing != nil {
			t.Error("a store call that returned at its context is still running")
		}
	})
}

// TestCloseWithBlockedStore (C11): Close returns while a Store ignores its
// context, with only the store's goroutine left, counted. When the Store
// returns, the closed node connects nothing, and no goroutine remains.
func TestCloseWithBlockedStore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		st := &gatedStore{v: 1, holdStore: gate, commitFirst: true, entered: make(chan struct{})}
		tr := &fake.Transport{}
		cfg := testConfig()
		cfg.BdSeqStore = st
		n, err := New(tr, cfg)
		if err != nil {
			t.Fatal(err)
		}
		connected := make(chan error, 1)
		go func() { connected <- n.Connect(context.Background()) }()
		<-st.entered

		if err := n.Close(context.Background()); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if err := <-connected; !errors.Is(err, ErrClosed) {
			t.Errorf("Connect ended by Close: %v, want ErrClosed", err)
		}
		synctest.Wait()
		if running, _ := n.owned.Abandoned(); running != 1 || n.owned.Len() != 1 {
			t.Fatalf("%d abandoned and %d goroutines left, want the store's", running, n.owned.Len())
		}
		if !inStack("(*gatedStore).Store") {
			t.Error("the goroutine left is not the store's")
		}

		close(gate)
		synctest.Wait()
		if running, returned := n.owned.Abandoned(); running != 0 || returned != 1 || n.owned.Len() != 0 {
			t.Errorf("after the Store returned: %d running, %d returned, %d goroutines", running, returned, n.owned.Len())
		}
		if tr.Conns() != 0 || n.State() != Closed {
			t.Errorf("after Close: %d connections, state %s", tr.Conns(), n.State())
		}
	})
}

// inStack reports whether a goroutine runs fn.
func inStack(fn string) bool {
	// The whole dump: with -count, the goroutines that earlier runs of the
	// package left (nodes their tests do not close) make it grow past any
	// fixed size, and a cut one misses the goroutine.
	for size := 1 << 20; ; size *= 2 {
		buf := make([]byte, size)
		if n := runtime.Stack(buf, true); n < size {
			return strings.Contains(string(buf[:n]), fn)
		}
	}
}

// TestConnectEndedDuringStore: a Disconnect while the store runs ends that
// Connect once the call returns: after a Load, the Store is not called;
// after a Store, the will is not built. Nothing goes to the transport.
func TestConnectEndedDuringStore(t *testing.T) {
	for _, during := range []string{"Load", "Store"} {
		t.Run(during, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var n *Node
				st := &gatedStore{v: 3}
				disconnect := func() { _ = n.Disconnect(context.Background()) }
				if during == "Load" {
					st.onLoad = disconnect
				} else {
					st.onStore = disconnect
				}
				tr := &fake.Transport{}
				cfg := testConfig()
				cfg.BdSeqStore = st
				var err error
				n, err = New(tr, cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer n.Close(context.Background())
				if err := n.Connect(context.Background()); !errors.Is(err, errConnectEnded) {
					t.Fatalf("Connect: %v, want the connection ended", err)
				}
				_, stores := st.calls()
				if want := map[string]int{"Load": 0, "Store": 1}[during]; stores != want {
					t.Errorf("%d Stores, want %d", stores, want)
				}
				if tr.Conns() != 0 || n.State() != Disconnected {
					t.Errorf("%d connections, state %s", tr.Conns(), n.State())
				}
			})
		})
	}
}

// TestCloseWhileConnectWaitsForStore: a Connect that waits for a store call
// an earlier Connect gave up on ends with Close (ErrClosed), and calls
// nothing.
func TestCloseWhileConnectWaitsForStore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		st := &gatedStore{v: 1, holdStore: gate, entered: make(chan struct{})}
		cfg := testConfig()
		cfg.BdSeqStore = st
		n, err := New(&fake.Transport{}, cfg)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		err = n.Connect(ctx)
		cancel()
		if !errors.Is(err, ErrBdSeqUncertain) {
			t.Fatalf("Connect: %v, want ErrBdSeqUncertain", err)
		}
		connected := async(func() error { return n.Connect(context.Background()) })
		synctest.Wait()
		pending(t, "Connect", connected)
		if err := n.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := <-connected; !errors.Is(err, ErrClosed) {
			t.Errorf("Connect: %v, want ErrClosed", err)
		}
		close(gate)
		synctest.Wait()
		if loads, stores := st.calls(); loads != 1 || stores != 1 {
			t.Errorf("store called %d, %d times, want 1, 1", loads, stores)
		}
	})
}

// TestConnectEndedWhileWaitingForTransport: a Disconnect while Connect
// waits for the previous connection to let go of the transport ends that
// Connect before it reaches the transport.
func TestConnectEndedWhileWaitingForTransport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &fake.Transport{}
		n := genNode(t, tr, nil)
		defer n.Close(context.Background())
		ctx := context.Background()
		g := tr.HoldPublish(fake.Topic("/NDEATH/"))
		defer g.Open()
		disconnected := async(func() error { return n.Disconnect(ctx) })
		synctest.Wait()
		connected := async(func() error { return n.Connect(ctx) })
		synctest.Wait()
		pending(t, "Connect", connected)
		if err := n.Disconnect(ctx); err != nil {
			t.Fatal(err)
		}
		g.Open()
		if err := <-connected; err == nil {
			t.Fatal("Connect ended by Disconnect returned nil")
		}
		if err := <-disconnected; err != nil {
			t.Fatal(err)
		}
		if c := tr.Conns(); c != 1 {
			t.Errorf("%d connections, want 1: the ended Connect reached the transport", c)
		}
	})
}
