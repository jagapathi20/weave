package ws

import (
	"log"

	"github.com/jagapathi20/weave/crdt"
)

// Hub is the single-writer goroutine for one document. Every state
// change (register a client, unregister a client, apply an op) is
// serialized by sending it through a channel into Hub.Run's select loop,
// rather than by locking. Nothing outside Run ever touches d.clients or
// calls the document's Apply* methods directly.

type Hub struct {
	id  string // document id; used for log lines (set once, by HubManager, before Run starts)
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
			// Register AND snapshot in one uninterrupted step. Nothing else can run
			// between these two lines, because this goroutine is the only one that applies ops.
			// so the snapshot contains exactly the ops applied before this point, and every
			// op applied after it is broadcast into c.send AFTER the snapshot message. No gap, no duplicates
			h.clients[c] = true
			h.sendSnapshot(c)
			log.Printf("hub[%s]: client %s connected (%d total)", h.id, c.siteID, len(h.clients))

		case c := <-h.unregister:
			if _, ok := h.clients[c]; ok {
				delete(h.clients, c)
				close(c.send)
				log.Printf("hub[%s]: client %s disconnected (%d total)", h.id, c.siteID, len(h.clients))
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

// sendSnapshot queues the full document state as the FIRST message in c's
// outbound channel. It must only be called from inside Run (it reads h.doc
// and relies on being sequenced with every Apply*).
func (h *Hub) sendSnapshot(c *Client) {
	ops, deleted := h.doc.Snapshot()
	raw, err := encode(MsgSync, buildSyncPayload(c.siteID, ops, deleted))
	if err != nil {
		log.Printf("hub: encode snapshot for %s: %v", c.siteID, err)
		delete(h.clients, c)
		close(c.send)
		return
	}
	select {
	case c.send <- raw:
	default:
		// Cannot happen for a fresh client (empty buffer), but never block the hub.
		log.Printf("hub: client %s send buffer full at registration, dropping", c.siteID)
		delete(h.clients, c)
		close(c.send)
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
			log.Printf("hub[%s]: client %s send buffer full, dropping", h.id, c.siteID)
			delete(h.clients, c)
			close(c.send)
		}
	}
}
