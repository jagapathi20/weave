package ws

import (
	"fmt"
	"log"
	"net/http"
	"sync/atomic"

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
	hub         *Hub
	siteCounter atomic.Uint64
}

func NewServer(hub *Hub) *Server {
	return &Server{hub: hub}
}

// ServeWS upgrades the HTTP connection, assigns this connection a siteID
// sends it a full snapshot of the current
// document, then hands it off to the hub and starts its pumps.
func (s *Server) ServeWS(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("ws: upgrade failed: %v", err)
		return
	}

	id := s.siteCounter.Add(1)
	siteID := fmt.Sprintf("site-%d", id)

	client := NewClient(s.hub, conn, siteID)

	ops, deleted := s.hub.doc.Snapshot()
	syncPayload := SyncPayload{
		SiteID:  siteID,
		Ops:     make([]InsertPayload, 0, len(ops)),
		Deleted: make([]WireID, 0, len(deleted)),
	}
	for _, op := range ops {
		syncPayload.Ops = append(syncPayload.Ops, toInsertPayload(op))
	}
	for _, id := range deleted {
		syncPayload.Deleted = append(syncPayload.Deleted, toWireID(id))
	}
	raw, err := encode(MsgSync, syncPayload)
	if err != nil {
		log.Printf("ws: encode sync payload: %v", err)
		conn.Close()
		return
	}

	if err := conn.WriteMessage(websocket.TextMessage, raw); err != nil {
		log.Printf("ws: write sync payload: %v", err)
		conn.Close()
		return
	}

	go client.writePump()
	go client.readPump()

	s.hub.register <- client
}
