package ws

import (
	"errors"
	"sync"

	"github.com/jagapathi20/weave/crdt"
)

var (
	ErrInvalidDocID     = errors.New("ws: invalid document id")
	ErrTooManyDocuments = errors.New("ws: too many open documents")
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
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_'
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
// process restarts. Safely evicting an idle document requires persisting it first
type HubManager struct {
	mu      sync.Mutex
	hubs    map[string]*Hub
	maxDocs int
}

func NewHubManager(maxDocs int) *HubManager {
	return &HubManager{hubs: make(map[string]*Hub), maxDocs: maxDocs}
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

	if h, ok := m.hubs[docID]; ok {
		return h, nil
	}
	if len(m.hubs) >= m.maxDocs {
		return nil, ErrTooManyDocuments
	}

	h := NewHub(crdt.NewDocument("server"))
	h.id = docID // set BEFORE 'go h.Run()': the goroutine start orders this write before its reads
	m.hubs[docID] = h
	go h.Run()
	return h, nil
}

// Len returns the number of live documents
func (m *HubManager) Len() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.hubs)
}
