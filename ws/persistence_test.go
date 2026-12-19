package ws

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jagapathi20/weave/bus"
	"github.com/jagapathi20/weave/crdt"
	"github.com/jagapathi20/weave/store"
)

// spyStore wraps a real store.Store (memory blob + memory cache) and lets a
// test observe and sabotage Save/Load.
type spyStore struct {
	inner *store.Store

	saves                 atomic.Int64 // Save attempts, failed ones included
	inFlight, maxInFlight atomic.Int64
	failFirst             atomic.Int64  // fail this many Saves, then succeed
	loadErr               error         // if set, Load fails
	gate                  chan struct{} // if set, Save blocks until it is closed
	started               chan struct{} // receives one value per Save start
}

func newSpy() *spyStore {
	return &spyStore{
		inner:   store.New(store.NewMemoryBlob(), store.NewMemoryCache()),
		started: make(chan struct{}, 1000),
	}
}

func (s *spyStore) Load(ctx context.Context, id string) ([]crdt.InsertOp, []crdt.ID, error) {
	if s.loadErr != nil {
		return nil, nil, s.loadErr
	}
	return s.inner.Load(ctx, id)
}

func (s *spyStore) Save(ctx context.Context, id string, ops []crdt.InsertOp, del []crdt.ID) error {
	n := s.inFlight.Add(1)
	defer s.inFlight.Add(-1)
	for {
		m := s.maxInFlight.Load()
		if n <= m || s.maxInFlight.CompareAndSwap(m, n) {
			break
		}
	}
	s.saves.Add(1)
	s.started <- struct{}{}

	if s.gate != nil {
		select {
		case <-s.gate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if s.failFirst.Load() > 0 {
		s.failFirst.Add(-1)
		return errors.New("injected save failure")
	}
	return s.inner.Save(ctx, id, ops, del)
}

// persistedLen reports how many elements are durably stored for doc.
func (s *spyStore) persistedLen(doc string) int {
	ops, _, _ := s.inner.Load(context.Background(), doc)
	return len(ops)
}

func waitFor(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for: %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// chain returns n inserts forming one typed string, authored by site.
func chain(site string, n int) []crdt.InsertOp {
	d := crdt.NewDocument(site)
	anchor := crdt.StartOfDocument()
	ops := make([]crdt.InsertOp, 0, n)
	for i := 0; i < n; i++ {
		op, _ := d.LocalInsert(anchor, rune('a'+i%26))
		anchor = op.ID
		ops = append(ops, op)
	}
	return ops
}

func feed(h *Hub, from *Client, ops []crdt.InsertOp) {
	for _, op := range ops {
		h.insertIn <- insertRequest{from: from, op: op}
	}
}

func hubWithWriter(t *testing.T, mgr *HubManager, doc string) (*Hub, *Client) {
	t.Helper()
	h, err := mgr.Get(doc)
	if err != nil {
		t.Fatal(err)
	}
	w := newTestClient(h, "w")
	h.register <- w
	return h, w
}

func TestFlushPersistsEdits(t *testing.T) {
	spy := newSpy()
	mgr := NewHubManager(10, WithPersistence(spy, 20*time.Millisecond))
	h, w := hubWithWriter(t, mgr, "d")

	feed(h, w, chain("w", 3))
	waitFor(t, 2*time.Second, "3 elements durably stored", func() bool { return spy.persistedLen("d") == 3 })
}

func TestOnlyDirtyDocumentsAreFlushed(t *testing.T) {
	spy := newSpy()
	mgr := NewHubManager(10, WithPersistence(spy, 20*time.Millisecond))
	h, w := hubWithWriter(t, mgr, "d")

	time.Sleep(150 * time.Millisecond) // many ticks, nothing edited
	if n := spy.saves.Load(); n != 0 {
		t.Fatalf("clean document was saved %d times", n)
	}

	feed(h, w, chain("w", 1))
	waitFor(t, 2*time.Second, "first save", func() bool { return spy.saves.Load() == 1 })

	time.Sleep(150 * time.Millisecond) // many more ticks, nothing new
	if n := spy.saves.Load(); n != 1 {
		t.Fatalf("saves = %d, want exactly 1: an unchanged document must not be rewritten", n)
	}
}

// Restart safety: edits that were never flushed by the timer are written by
// the shutdown flush, and a brand-new manager (a restarted process) restores them.
func TestShutdownFlushThenRestartRecoversDocument(t *testing.T) {
	spy := newSpy()
	mgr1 := NewHubManager(10, WithPersistence(spy, time.Hour)) // the timer will never fire
	h, w := hubWithWriter(t, mgr1, "d")
	feed(h, w, chain("w", 5))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := mgr1.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if spy.saves.Load() != 1 || spy.persistedLen("d") != 5 {
		t.Fatalf("shutdown flush: saves=%d persisted=%d, want 1 and 5", spy.saves.Load(), spy.persistedLen("d"))
	}

	// "Restart": a fresh manager over the same storage.
	mgr2 := NewHubManager(10, WithPersistence(spy, time.Hour))
	h2, _ := mgr2.Get("d")
	c := newTestClient(h2, "reader")
	h2.register <- c
	env := recv(t, c)
	if env.Type != MsgSync || h2.doc.String() != "abcde" {
		t.Fatalf("restored document = %q (first message %s), want %q", h2.doc.String(), env.Type, "abcde")
	}
}

func TestFailedFlushIsRetried(t *testing.T) {
	spy := newSpy()
	spy.failFirst.Store(2)
	mgr := NewHubManager(10, WithPersistence(spy, 20*time.Millisecond))
	h, w := hubWithWriter(t, mgr, "d")

	feed(h, w, chain("w", 1))
	waitFor(t, 3*time.Second, "element durably stored after 2 failures", func() bool { return spy.persistedLen("d") == 1 })
	// The data becomes visible inside Save; the hub counts the success a
	// moment later, when it receives the result. Wait for it.
	waitFor(t, 2*time.Second, "the hub to record the successful flush", func() bool { return h.Flushes() >= 1 })
	if h.FailedFlushes() != 2 {
		t.Fatalf("failed flushes = %d, want exactly 2", h.FailedFlushes())
	}
}

// If the stored snapshot cannot be read, the hub must not write: its state
// is not built on the stored history, so saving would clobber good data.
func TestLoadFailureDisablesPersistence(t *testing.T) {
	spy := newSpy()
	spy.loadErr = errors.New("r2 unreachable")
	mgr := NewHubManager(10, WithPersistence(spy, 20*time.Millisecond))
	h, w := hubWithWriter(t, mgr, "d")

	feed(h, w, chain("w", 3))
	time.Sleep(200 * time.Millisecond)
	if n := spy.saves.Load(); n != 0 {
		t.Fatalf("hub saved %d times after a failed load; it must not persist", n)
	}
	// ...but it still serves the room from memory.
	c := newTestClient(h, "late")
	h.register <- c
	if h.doc.String() != "abc" {
		t.Fatalf("hub should keep working from memory, got %q", h.doc.String())
	}
}

// A slow R2 must not stall editing, and flushes must never overlap.
func TestSlowFlushDoesNotBlockHubOrOverlap(t *testing.T) {
	spy := newSpy()
	spy.gate = make(chan struct{})
	mgr := NewHubManager(10, WithPersistence(spy, 10*time.Millisecond))
	h, w := hubWithWriter(t, mgr, "d")

	all := chain("w", 501)
	feed(h, w, all[:1])
	select {
	case <-spy.started:
	case <-time.After(2 * time.Second):
		t.Fatal("first flush never started")
	}

	// The flush is stuck. The hub must still take edits at full speed.
	start := time.Now()
	feed(h, w, all[1:])
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("500 ops took %v while a flush was stuck: the hub is blocked by the flush", d)
	}
	time.Sleep(100 * time.Millisecond) // ~10 ticks while the flush is stuck
	if spy.saves.Load() != 1 || spy.maxInFlight.Load() != 1 {
		t.Fatalf("saves=%d maxInFlight=%d: a second flush started while the first was running",
			spy.saves.Load(), spy.maxInFlight.Load())
	}

	close(spy.gate) // R2 recovers
	waitFor(t, 3*time.Second, "all 501 elements durably stored", func() bool { return spy.persistedLen("d") == 501 })
	if spy.maxInFlight.Load() != 1 {
		t.Fatalf("flushes overlapped (max in flight %d)", spy.maxInFlight.Load())
	}
}

func TestShutdownWaitsForInFlightFlushThenSavesTheRest(t *testing.T) {
	spy := newSpy()
	spy.gate = make(chan struct{})
	mgr := NewHubManager(10, WithPersistence(spy, 10*time.Millisecond))
	h, w := hubWithWriter(t, mgr, "d")

	all := chain("w", 4)
	feed(h, w, all[:1])
	<-spy.started // one flush (1 element) is now stuck mid-upload
	feed(h, w, all[1:])

	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		done <- mgr.Shutdown(ctx)
	}()

	select {
	case <-done:
		t.Fatal("Shutdown returned while a flush was still in flight")
	case <-time.After(100 * time.Millisecond):
	}

	close(spy.gate)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got := spy.persistedLen("d"); got != 4 {
		t.Fatalf("persisted %d elements, want 4: edits made during the stuck flush were lost", got)
	}
}

func TestGetAfterShutdownIsRejected(t *testing.T) {
	mgr := NewHubManager(10)
	if err := mgr.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Get("late"); !errors.Is(err, ErrShuttingDown) {
		t.Fatalf("err = %v, want ErrShuttingDown", err)
	}
}

// The scenario Stage 4 could not handle: an instance that starts serving a
// document that already has history. It loads the snapshot, THEN follows live ops.
func TestColdInstanceLoadsSnapshotThenReceivesLiveOps(t *testing.T) {
	broker := bus.NewMemoryBroker()
	spy := newSpy()

	mgrA := NewHubManager(10, WithBus(broker.NewBus("A")), WithPersistence(spy, 20*time.Millisecond))
	hubA, writer := hubWithWriter(t, mgrA, "shared")
	all := chain("w", 4)
	feed(hubA, writer, all[:3])
	waitFor(t, 2*time.Second, "3 elements durably stored", func() bool { return spy.persistedLen("shared") == 3 })

	// Instance B comes up later and has never seen this document.
	mgrB := NewHubManager(10, WithBus(broker.NewBus("B")), WithPersistence(spy, time.Hour))
	hubB, err := mgrB.Get("shared")
	if err != nil {
		t.Fatal(err)
	}
	cB := newTestClient(hubB, "readerB")
	hubB.register <- cB // returns once B has bootstrapped (subscribed + loaded)
	env := recv(t, cB)
	if env.Type != MsgSync || hubB.doc.String() != "abc" {
		t.Fatalf("B restored %q (first message %s), want %q", hubB.doc.String(), env.Type, "abc")
	}

	// A live edit on A now reaches B.
	feed(hubA, writer, all[3:])
	if env := recv(t, cB); env.Type != MsgInsertAck {
		t.Fatalf("B got %s, want a live insert_ack", env.Type)
	}
	if hubB.doc.String() != "abcd" {
		t.Fatalf("B = %q, want %q", hubB.doc.String(), "abcd")
	}
}
