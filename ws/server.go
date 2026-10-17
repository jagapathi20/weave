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
// and hands the client to the hub. The hub sends the initial snapshot, atomically
// with registration
func (s *Server) ServeWS(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("ws: upgrade failed: %v", err)
		return
	}

	id := s.siteCounter.Add(1)
	siteID := fmt.Sprintf("site-%d", id)

	client := NewClient(s.hub, conn, siteID)

	// order matters
	// 1. writePump first, so something is ready to drain client.send
	// 	  (the snapshot will be queued the moment register is proceesed).
	// 2. register (blocks until the hub has registered us AND queued the snapshot).
	// 3. readPump LAST. If it started earlier and the connection died
	//    instantly, its deferred unregister could be processed BEFORE our register
	//    leaving a dead client in the hub forever.
	go client.writePump()
	s.hub.register <- client
	go client.readPump()
}
