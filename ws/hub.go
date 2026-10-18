package ws

import (
	"context"
	"encoding/json"
	"log"
	"sync/atomic"
	"time"

	"github.com/jagapathi20/weave/bus"
	"github.com/jagapathi20/weave/crdt"
)

const (
	bootstrapTimeout = 15 * time.Second
	publishTimeout   = 2 * time.Second
	publishQueueSize = 4096
)

// SnapshotLoader fetches the last persisted state of a document. It is
// the seam where Phase 4b (Redis cache + R2) plugs in. A nil loader means
// "no persisted state": the hub starts from an empty document.
// Ops must be returned in document order (as Document.Snapshot does).
type SnapshotLoader interface {
	Load(ctx context.Context, docID string) (ops []crdt.InsertOp, deleted []crdt.ID, err error)
}

// Hub is the single-writer goroutine for one document/room. Every state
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

	// Cross-instance replication (all nil/zero when running single-instance).
	// Set once by HubManager before Run starts; touched only by Run (and,
	// for publishCh, the publisher goroutine) afterwards.
	bus       bus.Bus
	loader    SnapshotLoader
	remote    <-chan []byte // ops from OTHER instances; nil => never selected
	publishCh chan []byte   // ops to replicate; drained by the publisher goroutine

	droppedPublishes atomic.Uint64 // ops we failed to replicate (see publish)
}

// DroppedPublishes is how many locally-applied ops could not be replicated
// to other instances (queue full or Redis error). Non-zero means instances
// may have diverged.
func (h *Hub) DroppedPublishes() uint64 { return h.droppedPublishes.Load() }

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
	h.bootstrap()

	for {
		select {
		case c := <-h.register:
			// Register AND snapshot in one uninterrupted step. Nothing
			// else can run between these two lines, because this
			// goroutine is the only one that applies ops. So the snapshot
			// contains exactly the ops applied before this point, and every
			// op applied after it is broadcast into c.send AFTER the
			// snapshot message. No gap, no duplicates.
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
			h.replicate(req.from, MsgInsertAck, toInsertPayload(req.op))

		case req := <-h.deleteIn:
			if err := h.doc.ApplyRemoteDelete(req.op); err != nil {
				req.from.sendError(err.Error())
				continue
			}
			h.replicate(req.from, MsgDeleteAck, DeletePayload{ID: toWireID(req.op.ID)})

		// An op that another INSTANCE applied. A nil h.remote (no bus) is
		// never ready in a select, so this case simply never fires.
		case raw, ok := <-h.remote:
			if !ok {
				log.Printf("hub[%s]: bus subscription closed; running local-only from now on", h.id)
				h.remote = nil
				continue
			}
			h.applyRemote(raw)
		}
	}
}

// replicate is the path for an op that arrived from a LOCAL client: encode
// it once, broadcast to the other local clients, and queue it for
// publication to other instances. The same bytes serve both purposes.
func (h *Hub) replicate(origin *Client, t MsgType, payload any) {
	raw, err := encode(t, payload)
	if err != nil {
		log.Printf("hub[%s]: encode: %v", h.id, err)
		return
	}
	h.broadcastRaw(origin, raw)
	h.publish(raw)
}

// publish hands raw to the publisher goroutine WITHOUT blocking the hub:
// a Redis round trip per keystroke would stall every client in the room.
// If the queue is full the op is counted and logged, never silently lost.
func (h *Hub) publish(raw []byte) {
	if h.publishCh == nil {
		return
	}
	select {
	case h.publishCh <- raw:
	default:
		h.droppedPublishes.Add(1)
		log.Printf("hub[%s]: publish queue full, op NOT replicated (instances may diverge)", h.id)
	}
}

// publisher is the ONE goroutine that talks to the bus for this hub. A
// single goroutine, publishing one message at a time, keeps this instance's
// ops in the order they were applied (Redis then preserves that order).
func (h *Hub) publisher() {
	for raw := range h.publishCh {
		ctx, cancel := context.WithTimeout(context.Background(), publishTimeout)
		err := h.bus.Publish(ctx, h.id, raw)
		cancel()
		if err != nil {
			h.droppedPublishes.Add(1)
			log.Printf("hub[%s]: publish failed, op NOT replicated: %v", h.id, err)
		}
	}
}

// applyRemote applies an op published by another instance and fans it out
// to local clients. It deliberately does NOT publish: the op already
// reached every instance via the bus, and re-publishing would make ops
// bounce between instances forever.
func (h *Hub) applyRemote(raw []byte) {
	env, err := decode(raw)
	if err != nil {
		log.Printf("hub[%s]: bad remote message: %v", h.id, err)
		return
	}
	switch env.Type {
	case MsgInsertAck:
		var p InsertPayload
		if err := json.Unmarshal(env.Payload, &p); err != nil {
			log.Printf("hub[%s]: bad remote insert: %v", h.id, err)
			return
		}
		if err := h.doc.ApplyRemoteInsert(p.toOp()); err != nil {
			log.Printf("hub[%s]: remote insert %v not applied: %v", h.id, p.ID, err)
			return
		}
	case MsgDeleteAck:
		var p DeletePayload
		if err := json.Unmarshal(env.Payload, &p); err != nil {
			log.Printf("hub[%s]: bad remote delete: %v", h.id, err)
			return
		}
		if err := h.doc.ApplyRemoteDelete(p.toOp()); err != nil {
			log.Printf("hub[%s]: remote delete %v not applied: %v", h.id, p.ID, err)
			return
		}
	default:
		log.Printf("hub[%s]: unexpected remote message type %q", h.id, env.Type)
		return
	}
	h.broadcastRaw(nil, raw) // nil origin: every local client gets it
}

// bootstrap prepares a hub that was just created on this instance. With no
// bus it does nothing. With a bus, the ORDER of the steps is the whole point:
//
//  1. SUBSCRIBE first. Redis pub/sub keeps no history; anything published
//     before we subscribe is gone for good.
//  2. Buffer incoming ops while the snapshot loads.
//  3. Load the persisted snapshot.
//  4. Apply the snapshot as the base state.
//  5. Apply the buffered ops on top, in order (idempotent: an op that is
//     already inside the snapshot is a harmless no-op).
//  6. Only then start the normal loop.
//
// Reverse steps 1 and 3 and ops published during the load fall into a gap
// nobody can recover. No client is registered yet (register is not read
// until Run's loop starts), so nothing needs broadcasting meanwhile.
func (h *Hub) bootstrap() {
	if h.bus == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), bootstrapTimeout)
	defer cancel()

	sub, err := h.bus.Subscribe(ctx, h.id) // 1
	if err != nil {
		log.Printf("hub[%s]: DEGRADED: cannot subscribe, running local-only: %v", h.id, err)
		return
	}

	if h.loader != nil {
		type result struct {
			ops     []crdt.InsertOp
			deleted []crdt.ID
			err     error
		}
		done := make(chan result, 1)
		go func() { // 3, off the hub goroutine so we can keep draining (2)
			ops, deleted, err := h.loader.Load(ctx, h.id)
			done <- result{ops, deleted, err}
		}()

		var buffered [][]byte // 2
	loading:
		for {
			select {
			case raw, ok := <-sub.C():
				if !ok {
					log.Printf("hub[%s]: DEGRADED: subscription closed during bootstrap", h.id)
					return
				}
				buffered = append(buffered, raw)
			case r := <-done:
				if r.err != nil {
					log.Printf("hub[%s]: DEGRADED: snapshot load failed, running local-only: %v", h.id, r.err)
					sub.Close()
					return
				}
				for _, op := range r.ops { // 4
					if err := h.doc.ApplyRemoteInsert(op); err != nil {
						log.Printf("hub[%s]: snapshot op %v: %v", h.id, op.ID, err)
					}
				}
				for _, id := range r.deleted {
					if err := h.doc.ApplyRemoteDelete(crdt.DeleteOp{ID: id}); err != nil {
						log.Printf("hub[%s]: snapshot delete %v: %v", h.id, id, err)
					}
				}
				break loading
			}
		}
		// Messages that arrived after the loader finished but are still queued.
		for drained := false; !drained; {
			select {
			case raw, ok := <-sub.C():
				if !ok {
					drained = true
					break
				}
				buffered = append(buffered, raw)
			default:
				drained = true
			}
		}
		for _, raw := range buffered { // 5
			h.applyRemote(raw)
		}
	}

	h.remote = sub.C() // 6
	h.publishCh = make(chan []byte, publishQueueSize)
	go h.publisher()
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

// broadcastRaw sends already-encoded bytes to every local client except
// origin (nil origin means everyone). A client whose buffer is full is
// dropped rather than allowed to block the hub.
func (h *Hub) broadcastRaw(origin *Client, raw []byte) {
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