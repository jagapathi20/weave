package ws

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log"
	"net/http"

	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin:     func(r *http.Request) bool { return true },
}

// Server glues the Hub to an http.Handler. It's separate from Hub itself
// so Hub stays free of anything HTTP-specific —
type Server struct {
	hubs         *HubManager
}

func NewServer(hubs *HubManager) *Server {
	return &Server{hubs: hubs}
}

// newSiteID returns a random, globally unique-for-partical-purposes site id.
//
// CRDT element IDs are {Counter, SiteID}. If two replicas ever share a
// SiteID they can mint the same ID for different characters, and the
// document is silently corrupted. The previous scheme ("site-1", "site-2"...
// from an in-memory counter) restarted at 1 on every process restart and
// would collide across server instances. 64 random bits make an accidental
// collision astronomically unlikely, with no coordination between instances.
func newSiteID() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return "site-" + hex.EncodeToString(b[:]), nil
}

// ServeWS handles GET ?ws?doc=<id> with a websocket upgrade.
//
// Everything that can fail with a plain HTTP error (bad request, over capacity)
// is checked BEFORE Upgrade: after a successful upgrade the connection is no longer
// HTTP and http.Error can't be used.
func (s *Server) ServeWS(w http.ResponseWriter, r *http.Request) {
	if !websocket.IsWebSocketUpgrade(r) {
		http.Error(w, "expected a WebSocket upgrade request", http.StatusBadRequest)
		return
	}

	docID := r.URL.Query().Get("doc")
	if !ValidDocID(docID) {
		http.Error(w, "missing or invalid 'doc' query parameter (1-64 chars: letters, digits, - _)", http.StatusBadRequest)
		return
	}

	hub, err := s.hubs.Get(docID)
	if err != nil {
		if errors.Is(err, ErrTooManyDocuments) {
			http.Error(w, "server is at document capacity", http.StatusServiceUnavailable)
			return
		}
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}

	siteID, err := newSiteID()
	if err != nil {
		log.Printf("ws: generate site id: %v", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("ws: upgrade failed: %v", err)
		return
	}

	client := NewClient(hub, conn, siteID)
	// Order matters:
	//  1. writePump first, so something drains client.send.
	//  2. register: blocks until the hub has registered us AND queued the snapshot.
	//  3. readPump last, so its deferred unregister can't overtake register.
	go client.writePump()
	hub.register <- client
	go client.readPump()
}
