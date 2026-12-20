package ws

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jagapathi20/weave/bus"
	"github.com/jagapathi20/weave/crdt"
	"github.com/jagapathi20/weave/obs"
	"github.com/jagapathi20/weave/ownership"
)

// acquireTimeout bounds how long Get waits for the ownership registry.
const acquireTimeout = 5 * time.Second

var (
	ErrInvalidDocID     = errors.New("ws: invalid document id")
	ErrTooManyDocuments = errors.New("ws: too many open documents")
	ErrShuttingDown     = errors.New("ws: server is shutting down")

	// ErrDraining: the instance is about to stop, so it does not take on
	// documents it is not already serving. (Clients may still join documents
	// it IS serving: it owns them until shutdown, so sending their clients
	// elsewhere would only bounce them back here through a redirect.)
	ErrDraining = errors.New("ws: instance is draining, not opening new documents")

	// ErrOwnershipUnavailable: the registry could not be reached, so we cannot
	// tell whether another instance owns the document. We refuse rather than
	// risk two instances serving one document ("fail closed").
	ErrOwnershipUnavailable = errors.New("ws: cannot determine document owner")
)

const maxDocIDLen = 64

// ValidDocID reports whether id is safe to use as a document identifier:
// 1-64 characters from [A-Za-z0-9_-]. This matters beyond tidiness: the id
// will later be embedded in Redis channel names ("doc:<id>"), Redis keys and
// database rows, so we reject anything exotic at the front door.
func ValidDocID(id string) bool {
	if len(id) == 0 || len(id) > maxDocIDLen {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
			(c >= '0' && c <= '9') || c == '-' || c == '_'
		if !ok {
			return false
		}
	}
	return true
}

// HubManager is the registry that maps a document id to its Hub: one hub
// (one goroutine, one *crdt.Document) per document.
//
// It uses a mutex, and that is deliberate. The "single writer, no locks"
// rule protects a hub's OWN state (its document and client set). The
// registry is a different thing: a shared lookup table that many HTTP
// handler goroutines read and write at once, with no natural owner goroutine.
// A small mutex around a map is the right tool for that.
//
// Hubs are never removed in this stage: a document lives in memory until the
// process restarts. Safely evicting an idle document requires persisting it
// first, which is Phase 4b. maxDocs bounds memory in the meantime.
type HubManager struct {
	mu      sync.Mutex
	hubs    map[string]*Hub
	maxDocs int

	bus    bus.Bus        // nil => single-instance mode
	loader SnapshotLoader // nil => documents start empty

	saver      SnapshotSaver // nil => nothing is ever written
	flushEvery time.Duration
	closed     bool // set by Shutdown: no new hubs
	draining   bool // set by Drain: no new hubs, existing hubs keep accepting clients

	owners      *ownership.Registry // nil => this instance serves any document it is asked for
	idleTimeout time.Duration       // retire idle documents after this long (needs persistence)

	pending map[string]*pendingHub // documents being created right now (see Get)

	metrics *obs.Metrics // never nil (noMetrics by default)
}

// pendingHub lets concurrent Gets for one new document share a single creation.
type pendingHub struct {
	done chan struct{}
	hub  *Hub
	err  error
}

// NotOwnerError is returned by Get when ANOTHER instance owns the document.
// The caller should send the client there (see Server.ServeWS).
type NotOwnerError struct{ Owner ownership.Info }

func (e *NotOwnerError) Error() string {
	return fmt.Sprintf("ws: document is owned by instance %s", e.Owner.ID)
}

// ManagerOption configures optional behaviour; the zero configuration is
// the single-instance, no-persistence mode used up to Stage 3.
type ManagerOption func(*HubManager)

// WithBus makes every hub replicate its ops to, and receive ops from, other
// server instances through b.
func WithBus(b bus.Bus) ManagerOption { return func(m *HubManager) { m.bus = b } }

// WithMetrics records hub and connection metrics into reg (the Server uses
// the manager's metrics too, so there is one option for both).
func WithMetrics(reg *obs.Metrics) ManagerOption { return func(m *HubManager) { m.metrics = reg } }

// WithSnapshotLoader sets where a newly created hub loads persisted state from.
func WithSnapshotLoader(l SnapshotLoader) ManagerOption {
	return func(m *HubManager) { m.loader = l }
}

// WithPersistence stores every document's snapshots in s: hubs load their
// state from it on creation and write it back every flushEvery while they
// have unsaved edits. The flush interval is the maximum data a crash can lose.
func WithPersistence(s SnapshotStore, flushEvery time.Duration) ManagerOption {
	return func(m *HubManager) {
		m.loader = s
		m.saver = s
		m.flushEvery = flushEvery
	}
}

// WithOwnership makes this manager create a hub for a document only after
// winning that document's lease in r. For a document owned elsewhere, Get
// returns *NotOwnerError.
func WithOwnership(r *ownership.Registry) ManagerOption {
	return func(m *HubManager) { m.owners = r }
}

// WithIdleTimeout retires a hub that has had no clients for d: it saves the
// document, releases ownership and frees memory. It only takes effect when
// persistence is configured, because an evicted document that was never
// saved would simply be lost.
func WithIdleTimeout(d time.Duration) ManagerOption {
	return func(m *HubManager) { m.idleTimeout = d }
}

func NewHubManager(maxDocs int, opts ...ManagerOption) *HubManager {
	m := &HubManager{
		hubs:    make(map[string]*Hub),
		pending: make(map[string]*pendingHub),
		maxDocs: maxDocs,
		metrics: noMetrics,
	}
	for _, o := range opts {
		o(m)
	}
	return m
}

// Get returns the hub for docID, creating and starting it on first use.
//
// Creating a hub may involve the network (winning the ownership lease), so it
// must NOT happen while holding m.mu: that would freeze every other document
// behind one slow Redis call. Instead the first caller for a new document
// registers a "pending" entry, releases the lock, creates the hub, then
// publishes it; concurrent callers for the same document wait on the pending
// entry and receive the same result. (Two hubs for one document would
// silently split the room.)
//
// Errors worth branching on: *NotOwnerError (another instance owns it),
// ErrOwnershipUnavailable, ErrTooManyDocuments, ErrShuttingDown, ErrDraining.
func (m *HubManager) Get(docID string) (*Hub, error) {
	if !ValidDocID(docID) {
		return nil, ErrInvalidDocID
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, ErrShuttingDown
	}
	if h, ok := m.hubs[docID]; ok {
		m.mu.Unlock()
		return h, nil
	}
	if p, ok := m.pending[docID]; ok {
		m.mu.Unlock()
		<-p.done
		return p.hub, p.err
	}
	if m.draining {
		m.mu.Unlock()
		return nil, ErrDraining
	}
	if len(m.hubs)+len(m.pending) >= m.maxDocs {
		m.mu.Unlock()
		return nil, ErrTooManyDocuments
	}
	p := &pendingHub{done: make(chan struct{})}
	m.pending[docID] = p
	m.mu.Unlock()

	h, err := m.create(docID)

	m.mu.Lock()
	delete(m.pending, docID)
	switch {
	case err != nil:
	case m.closed: // Shutdown began while we were creating it
		err = ErrShuttingDown
	default:
		m.hubs[docID] = h
		m.metrics.OpenDocuments.Inc()
	}
	m.mu.Unlock()

	if err != nil {
		if h != nil && h.lease != nil { // we won the lease but will not use it
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			h.lease.Release(ctx)
			cancel()
		}
		p.hub, p.err = nil, err
	} else {
		go h.Run()
		p.hub = h
	}
	close(p.done)
	return p.hub, p.err
}

// create builds (but does not start) the hub for docID, first winning the
// ownership lease if ownership is in use.
func (m *HubManager) create(docID string) (*Hub, error) {
	var lease *ownership.Lease
	if m.owners != nil {
		ctx, cancel := context.WithTimeout(context.Background(), acquireTimeout)
		l, owner, err := m.owners.Acquire(ctx, docID)
		cancel()
		switch {
		case err != nil:
			return nil, fmt.Errorf("%w: %v", ErrOwnershipUnavailable, err)
		case owner != nil:
			return nil, &NotOwnerError{Owner: *owner}
		}
		lease = l
	}

	h := NewHub(crdt.NewDocument("server"))
	// Set BEFORE `go h.Run()`: the goroutine start orders these writes
	// before any read the hub goroutine makes.
	h.id = docID
	h.bus = m.bus
	h.loader = m.loader
	h.saver = m.saver
	h.flushEvery = m.flushEvery
	if m.saver != nil {
		h.idleAfter = m.idleTimeout
	}
	if lease != nil {
		h.lease = lease
		h.leaseLost = lease.Lost()
	}
	h.onStop = func(h *Hub) { m.remove(docID, h) }
	h.m = m.metrics
	h.log = slog.Default().With("doc", docID)
	return h, nil
}

// remove forgets a retired hub (only if it is still the registered one).
func (m *HubManager) remove(docID string, h *Hub) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.hubs[docID] == h {
		delete(m.hubs, docID)
		m.metrics.OpenDocuments.Dec()
	}
}

// Attach registers c with the hub for docID. If the hub retired in the
// meantime (idle eviction, lost lease) it asks for the document's current hub
// and tries again.
func (m *HubManager) Attach(docID string, hub *Hub, c *Client) (*Hub, error) {
	for attempt := 0; attempt < 5; attempt++ {
		c.hub = hub
		err := hub.Register(c)
		if err == nil {
			return hub, nil
		}
		if !errors.Is(err, ErrHubStopped) {
			return nil, err
		}
		if hub, err = m.Get(docID); err != nil {
			return nil, err
		}
	}
	return nil, ErrHubStopped
}

// Len returns the number of live documents.
func (m *HubManager) Len() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.hubs)
}

// Shutdown stops accepting new documents, then asks every hub to write its
// unsaved edits and stop, waiting until all have finished or ctx ends. Hubs
// are stopped in parallel so total time is the slowest flush, not the sum.
// Drain is the first step of a graceful stop: from now on Get refuses
// documents this instance is not already serving (ErrDraining), while open
// documents keep working and keep accepting new clients. It is idempotent and
// does not wait for anything; Shutdown is what closes the open documents.
func (m *HubManager) Drain() {
	m.mu.Lock()
	m.draining = true
	m.mu.Unlock()
}

func (m *HubManager) Shutdown(ctx context.Context) error {
	m.mu.Lock()
	m.closed = true
	hubs := make([]*Hub, 0, len(m.hubs))
	for _, h := range m.hubs {
		hubs = append(hubs, h)
	}
	m.mu.Unlock()

	errs := make(chan error, len(hubs))
	for _, h := range hubs {
		go func(h *Hub) { errs <- h.Stop(ctx) }(h)
	}
	var first error
	for range hubs {
		if err := <-errs; err != nil && first == nil {
			first = err
		}
	}
	return first
}
