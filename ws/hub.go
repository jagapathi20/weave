package ws

import (
	"log"

	"github.com/jagapathi20/weave/crdt"
)

// Hub is the single-writer goroutine for one document/room. Every state
// change (register a client, unregister a client, apply an op) is
// serialized by sending it through a channel into Hub.Run's select loop,
// rather than by locking. Nothing outside Run ever touches d.clients or
// calls the document's Apply* methods directly.

type Hub struct {
	doc *crdt.Document

	clients    map[*Client]bool
	register   chan *Client
	unregister chan *Client

	insertIn chan insertRequest
	deleteIn chan deleteRequest
}

type insertRequest struct {
	from *Client
	op   crdt.InsertOp
}

type deleteRequest struct {
	from *Client
	op   crdt.DeleteOp
}

func NewHub(doc *crdt.Document) *Hub {
	return &Hub{
		doc:        doc,
		clients:    make(map[*Client]bool),
		register:   make(chan *Client),
		unregister: make(chan *Client),
		insertIn:   make(chan insertRequest),
		deleteIn:   make(chan deleteRequest),
	}
}

func (h *Hub) Run() {
	for {
		select {
		case c := <-h.register:
			h.clients[c] = true
			log.Printf("hub: client %s connected (%d total)", c.siteID, len(h.clients))

		case c := <-h.unregister:
			if _, ok := h.clients[c]; ok {
				delete(h.clients, c)
				close(c.send)
				log.Printf("hub: client %s disconnected (%d total)", c.siteID, len(h.clients))
			}

		case req := <-h.insertIn:
			if err := h.doc.ApplyRemoteInsert(req.op); err != nil {
				req.from.sendError(err.Error())
				continue
			}
			h.broadcastExcept(req.from, MsgInsertAck, toInsertPayload(req.op))

		case req := <-h.deleteIn:
			if err := h.doc.ApplyRemoteDelete(req.op); err != nil {
				req.from.sendError(err.Error())
				continue
			}
			h.broadcastExcept(req.from, MsgDeleteAck, DeletePayload{ID: toWireID(req.op.ID)})
		}
	}
}

func (h *Hub) broadcastExcept(origin *Client, t MsgType, payload any) {
	raw, err := encode(t, payload)
	if err != nil {
		log.Printf("hub: encode broadcast: %v", err)
		return
	}
	for c := range h.clients {
		if c == origin {
			continue
		}
		select {
		case c.send <- raw:
		default:
			log.Printf("hub: client %s send buffer full, dropping", c.siteID)
			delete(h.clients, c)
			close(c.send)
		}
	}
}
