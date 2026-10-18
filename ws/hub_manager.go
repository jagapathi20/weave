package ws

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/jagapathi20/weave/bus"
	"github.com/jagapathi20/weave/crdt"
)

var (
	ErrInvalidDocID     = errors.New("ws: invalid document id")
	ErrTooManyDocuments = errors.New("ws: too many open documents")
	ErrShuttingDown     = errors.New("ws: server is shutting down")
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
}

// ManagerOption configures optional behaviour; the zero configuration is
// the single-instance, no-persistence mode used up to Stage 3.
type ManagerOption func(*HubManager)

// WithBus makes every hub replicate its ops to, and receive ops from, other
// server instances through b.
func WithBus(b bus.Bus) ManagerOption { return func(m *HubManager) { m.bus = b } }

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

func NewHubManager(maxDocs int, opts ...ManagerOption) *HubManager {
	m := &HubManager{hubs: make(map[string]*Hub), maxDocs: maxDocs}
	for _, o := range opts {
		o(m)
	}
	return m
}

// Get returns the hub for docID, creating and starting it on first use.
// Check-then-create happens under the lock, so concurrent first requests for
// the same document all receive the SAME hub (two hubs for one document
// would silently split the room).
func (m *HubManager) Get(docID string) (*Hub, error) {
	if !ValidDocID(docID) {
		return nil, ErrInvalidDocID
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if m.closed {
		return nil, ErrShuttingDown
	}
	if h, ok := m.hubs[docID]; ok {
		return h, nil
	}
	if len(m.hubs) >= m.maxDocs {
		return nil, ErrTooManyDocuments
	}

	h := NewHub(crdt.NewDocument("server"))
	// Set BEFORE `go h.Run()`: the goroutine start orders these writes
	// before any read the hub goroutine makes.
	h.id = docID
	h.bus = m.bus
	h.loader = m.loader
	h.saver = m.saver
	h.flushEvery = m.flushEvery
	m.hubs[docID] = h
	go h.Run()
	return h, nil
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