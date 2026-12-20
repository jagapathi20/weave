package ws

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jagapathi20/weave/bus"
	"github.com/jagapathi20/weave/crdt"
	"github.com/jagapathi20/weave/obs"
	"github.com/jagapathi20/weave/ownership"
)

// noMetrics is used by hubs, managers and clients built without WithMetrics
// (most tests): recording into it is harmless and nobody scrapes it.
var noMetrics = obs.New()

// ErrHubStopped is returned when a hub retired (idle, lease lost, shutdown)
// between the moment a caller obtained it and the moment it used it. The
// caller should ask the HubManager for the document's hub again.
var ErrHubStopped = errors.New("ws: hub stopped")

const (
	bootstrapTimeout = 15 * time.Second
	publishTimeout   = 2 * time.Second
	publishQueueSize = 4096

	// At most this many snapshot encodings run at once per hub. Encoding a
	// large document is CPU-heavy; a burst of joins must not start hundreds of
	// them at the same time.
	maxConcurrentJoinEncodes = 4

	// A client that is still waiting for its snapshot has the live edits it is
	// missing buffered by the hub. If that backlog grows past this many messages
	// the client is too slow to catch up and is disconnected (it can reconnect).
	maxJoinBuffer = 4096

	// One flush (encode + upload) may take at most this long.
	flushTimeout = 30 * time.Second
	// On shutdown, the final flush of a document gets this long.
	shutdownFlushTimeout = 15 * time.Second
)

// SnapshotLoader fetches the last persisted state of a document. A nil
// loader means "no persisted state": the hub starts from an empty document.
// A document that was never saved must return (nil, nil, nil), not an error.
// Ops must be returned in document order (as Document.Snapshot does).
type SnapshotLoader interface {
	Load(ctx context.Context, docID string) (ops []crdt.InsertOp, deleted []crdt.ID, err error)
}

// SnapshotSaver persists the full state of a document. It is called from a
// goroutine OTHER than the hub's, and may take as long as it needs.
type SnapshotSaver interface {
	Save(ctx context.Context, docID string, ops []crdt.InsertOp, deleted []crdt.ID) error
}

// SnapshotStore is what *store.Store implements.
type SnapshotStore interface {
	SnapshotLoader
	SnapshotSaver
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
	remote    <-chan bus.Message // ops from OTHER instances; nil => never selected
	publishCh chan bus.Message   // ops to replicate; drained by the publisher goroutine

	droppedPublishes atomic.Uint64 // ops we failed to replicate (see publish)

	// Persistence. saver/flushEvery are set by HubManager before Run starts.
	// persist, dirty and flushing belong to the hub goroutine alone.
	saver      SnapshotSaver
	flushEvery time.Duration
	persist    bool       // may this hub write snapshots? (false if the load failed)
	dirty      bool       // ops applied since the last snapshot was taken
	flushing   bool       // a flush goroutine is in flight
	flushDone  chan error // the flush goroutine reports here (capacity 1)

	flushes       atomic.Uint64 // successful flushes
	failedFlushes atomic.Uint64

	quit    chan struct{} // closed by Stop
	stopped chan struct{} // closed when Run returns

	// closing lists the clients teardown closed. Written only by the hub
	// goroutine BEFORE it closes stopped, so Stop may read it once stopped is
	// closed (closing a channel happens-before a receive that sees it closed).
	closing  []*Client
	stopOnce sync.Once

	// Clients that have registered but have not yet received their snapshot
	// (it is being encoded OFF the hub goroutine). While joining, a client is not
	// in h.clients; every edit made meanwhile is buffered for it here and delivered
	// right after the snapshot, so it still sees snapshot first, then every later
	// edit, with no gap and no duplicate.
	joining  map[*Client]*joiner
	joinDone chan joinResult
	joinSem  chan struct{}

	testJoinGate func(siteID string) <-chan struct{} // tests only: per-client gate that encoding waits on
	encodesNow   atomic.Int32                        // snapshot encodings in progress (observability, tests)
	encodesMax   atomic.Int32                        // the highest value encodesNow ever reached

	// Ownership and lifecycle. Set by HubManager before Run starts.
	lease     *ownership.Lease // the right to serve this document (nil: ownership not in use)
	leaseLost <-chan struct{}  // closed when the lease can no longer be trusted (nil: never)
	onStop    func(*Hub)       // called by the hub when it is done, so the manager forgets it
	m         *obs.Metrics     // never nil (noMetrics by default)
	log       *slog.Logger     // every line carries doc=<id> (set by the manager)
	sub       bus.Subscription // the bus subscription, if any
	idleAfter time.Duration    // retire after this long with no clients (0: never)
	idleTimer *time.Timer      // armed only while there are no clients
	idleC     <-chan time.Time // idleTimer.C, or nil
}

// joiner is the hub's bookkeeping for one client that is waiting for its snapshot.
type joiner struct {
	buffered [][]byte // encoded edits made since the snapshot was frozen
}

type joinResult struct {
	c   *Client
	raw []byte // the encoded sync message
	err error
}

// members counts every client that must keep the hub alive: connected ones and
// those still waiting for their snapshot.
func (h *Hub) members() int { return len(h.clients) + len(h.joining) }

// Register adds c to the hub and sends it the snapshot. It returns
// ErrHubStopped instead of blocking forever if the hub has retired.
func (h *Hub) Register(c *Client) error {
	select {
	case h.register <- c:
		return nil
	case <-h.stopped:
		return ErrHubStopped
	}
}

// Unregister removes c. Safe to call after the hub has stopped.
func (h *Hub) Unregister(c *Client) {
	select {
	case h.unregister <- c:
	case <-h.stopped:
	}
}

// submitInsert / submitDelete hand a client's op to the hub, or drop it
// if the hub has retired (rather than blocking the client's readPump forever).
//
// They are where the hub's queue is measured. The channels are unbuffered, so
// len(ch) is always 0: the queue is really the set of senders blocked here.
// The wait is timed from BEFORE the send, so time spent blocked is counted.
func (h *Hub) submitInsert(req insertRequest) {
	start := h.enterQueue()
	select {
	case h.insertIn <- req:
		h.leaveQueue(start, true)
	case <-h.stopped:
		h.leaveQueue(start, false)
	}
}

func (h *Hub) submitDelete(req deleteRequest) {
	start := h.enterQueue()
	select {
	case h.deleteIn <- req:
		h.leaveQueue(start, true)
	case <-h.stopped:
		h.leaveQueue(start, false)
	}
}

func (h *Hub) enterQueue() time.Time {
	h.m.HubBlockedSenders.Inc()
	return time.Now()
}

func (h *Hub) leaveQueue(start time.Time, accepted bool) {
	h.m.HubBlockedSenders.Dec()
	if accepted {
		h.m.HubQueueWait.Observe(time.Since(start).Seconds())
	}
}

// armIdle starts the idle countdown if the hub has no clients. Hub goroutine only.
func (h *Hub) armIdle() {
	if h.idleAfter <= 0 || h.members() > 0 || h.idleTimer != nil {
		return
	}
	h.idleTimer = time.NewTimer(h.idleAfter)
	h.idleC = h.idleTimer.C
}

func (h *Hub) disarmIdle() {
	if h.idleTimer != nil {
		h.idleTimer.Stop()
		h.idleTimer, h.idleC = nil, nil
	}
}

// teardown is the single exit path of a hub. The ORDER matters:
//
//  1. final flush (unless we lost the lease: then another instance may be the
//     owner and writing, and our state must not overwrite theirs);
//  2. disconnect every remaining client;
//  3. release the ownership lease, AFTER the flush, so that whoever becomes
//     owner next loads a snapshot that already contains our last edits;
//  4. tell the manager to forget this hub, again only after the flush, so a
//     replacement hub can never load a snapshot older than our final one.
//
// Run's deferred close(h.stopped) happens last, which is what unblocks
// callers waiting in Register.
func (h *Hub) teardown(flush bool) {
	h.disarmIdle()
	if flush {
		h.finalFlush()
	} else {
		h.log.Warn("abandoning the document without flushing")
	}

	// 1001, not an empty close frame: browsers report an empty one as 1005
	// ("no status"), which a client cannot tell apart from an error.
	for c := range h.clients {
		delete(h.clients, c)
		c.closeWith(CloseReconnect, "reconnect")
		h.closing = append(h.closing, c)
	}
	for c := range h.joining {
		delete(h.joining, c)
		c.closeWith(CloseReconnect, "reconnect")
		h.closing = append(h.closing, c)
	}
	if h.sub != nil {
		h.sub.Close()
	}
	if h.publishCh != nil {
		close(h.publishCh) // ends the publisher goroutine
		h.publishCh = nil
	}
	if h.lease != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := h.lease.Release(ctx); err != nil {
			h.log.Warn("releasing ownership failed; it will expire by itself", "err", err)
		}
		cancel()
	}
	if h.onStop != nil {
		h.onStop(h)
	}
}

// Flushes / FailedFlushes count completed snapshot writes (observability, tests).
func (h *Hub) Flushes() uint64       { return h.flushes.Load() }
func (h *Hub) FailedFlushes() uint64 { return h.failedFlushes.Load() }

// DroppedPublishes is how many locally-applied ops could not be replicated
// to other instances (queue full or Redis error). Non-zero means instances
// may have diverged.
func (h *Hub) DroppedPublishes() uint64 { return h.droppedPublishes.Load() }

// Requests carry the trace id of the client message they came from, so
// everything the hub logs (or replicates) about this op can be found by it.
type insertRequest struct {
	from  *Client
	op    crdt.InsertOp
	trace string
}

type deleteRequest struct {
	from  *Client
	op    crdt.DeleteOp
	trace string
}

func NewHub(doc *crdt.Document) *Hub {
	return &Hub{
		m:          noMetrics,
		log:        slog.Default(),
		doc:        doc,
		clients:    make(map[*Client]bool),
		register:   make(chan *Client),
		unregister: make(chan *Client),
		insertIn:   make(chan insertRequest),
		deleteIn:   make(chan deleteRequest),
		flushDone:  make(chan error, 1),
		quit:       make(chan struct{}),
		stopped:    make(chan struct{}),
		joining:    make(map[*Client]*joiner),
		joinDone:   make(chan joinResult),
		joinSem:    make(chan struct{}, maxConcurrentJoinEncodes),
	}
}

func (h *Hub) Run() {
	defer close(h.stopped)
	h.bootstrap()

	// A nil channel is never ready in a select, so with persistence off the
	// tick case below simply never fires.
	var tick <-chan time.Time
	if h.saver != nil && h.persist && h.flushEvery > 0 {
		t := time.NewTicker(h.flushEvery)
		defer t.Stop()
		tick = t.C
	}

	h.armIdle() // nobody is connected yet

	for {
		select {
		case c := <-h.register:
			h.disarmIdle()
			// Joining is a hub-side step that is O(runs), not O(characters):
			// FREEZE the document right now, in the same uninterrupted step
			// as the registration. The frozen view contains exactly the ops
			// applied before this point; every op applied after it is buffered
			// for this client and delivered AFTER its snapshot. The expensive
			// work (expanding and JSON-encoding the document) happens on another
			// goroutine, so the rest of the room keeps editing meanwhile.
			h.beginJoin(c)

		case r := <-h.joinDone:
			h.finishJoin(r)

		case c := <-h.unregister:
			if _, ok := h.clients[c]; ok {
				delete(h.clients, c)
				c.closeSend()
				h.log.Info("client disconnected", "site", c.siteID, "clients", len(h.clients))
				h.armIdle()
			} else if _, ok := h.joining[c]; ok {
				delete(h.joining, c)
				c.closeSend()
				h.log.Info("client left while joining", "site", c.siteID)
				h.armIdle()
			}

		case req := <-h.insertIn:
			h.handleInsert(req)

		case req := <-h.deleteIn:
			h.handleDelete(req)

		// An op that another INSTANCE applied. A nil h.remote (no bus) is
		// never ready in a select, so this case simply never fires.
		case msg, ok := <-h.remote:
			if !ok {
				h.log.Warn("DEGRADED: bus subscription closed; running local-only from now on")
				h.remote = nil
				continue
			}
			h.applyRemote(msg)

		case <-tick:
			h.maybeFlush()

		case err := <-h.flushDone:
			h.flushFinished(err)

		// Nobody has been connected for idleAfter: save, let go of the
		// document and free its memory. (Only armed when persistence is on.)
		case <-h.idleC:
			h.idleTimer, h.idleC = nil, nil
			if h.members() == 0 {
				h.log.Info("idle: flushing and releasing the document", "idle_for", h.idleAfter)
				h.teardown(true)
				return
			}

		// We can no longer prove we are the owner. Stop at once; do NOT flush.
		case <-h.leaseLost:
			h.log.Error("ownership lease lost; stopping without flushing")
			h.teardown(false)
			return

		case <-h.quit:
			h.teardown(true)
			return
		}
	}
}

// handleInsert / handleDelete apply an op from a LOCAL client. Hub goroutine only.
func (h *Hub) handleInsert(req insertRequest) {
	defer h.observeProcessing("insert", time.Now())
	if err := h.doc.ApplyRemoteInsert(req.op); err != nil {
		h.m.Ops.WithLabelValues("local", "insert", "rejected").Inc()
		warnLimited(h.log, "op_rejected", "op rejected", "trace", req.trace, "site", req.from.siteID, "type", "insert", "err", err)
		req.from.sendErrorTraced(err.Error(), req.trace)
		return
	}
	h.m.Ops.WithLabelValues("local", "insert", "applied").Inc()
	h.log.Debug("op applied", "trace", req.trace, "site", req.from.siteID, "type", "insert")
	h.dirty = true
	h.replicate(req.from, MsgInsertAck, toInsertPayload(req.op), req.trace)
}

func (h *Hub) handleDelete(req deleteRequest) {
	defer h.observeProcessing("delete", time.Now())
	if err := h.doc.ApplyRemoteDelete(req.op); err != nil {
		h.m.Ops.WithLabelValues("local", "delete", "rejected").Inc()
		warnLimited(h.log, "op_rejected", "op rejected", "trace", req.trace, "site", req.from.siteID, "type", "delete", "err", err)
		req.from.sendErrorTraced(err.Error(), req.trace)
		return
	}
	h.m.Ops.WithLabelValues("local", "delete", "applied").Inc()
	h.log.Debug("op applied", "trace", req.trace, "site", req.from.siteID, "type", "delete")
	h.dirty = true
	h.replicate(req.from, MsgDeleteAck, DeletePayload{ID: toWireID(req.op.ID)}, req.trace)
}

// observeProcessing is deferred with time.Now() evaluated at the defer
// statement, i.e. when processing STARTED.
func (h *Hub) observeProcessing(kind string, start time.Time) {
	h.m.HubProcessing.WithLabelValues(kind).Observe(time.Since(start).Seconds())
}

// replicate is the path for an op that arrived from a LOCAL client: encode
// it once, broadcast to the other local clients, and queue it for
// publication to other instances. The same bytes serve both purposes.
func (h *Hub) replicate(origin *Client, t MsgType, payload any, trace string) {
	raw, err := encode(t, payload)
	if err != nil {
		h.log.Error("encode failed", "trace", trace, "err", err)
		return
	}
	h.broadcastRaw(origin, raw)
	h.publish(bus.Message{Payload: raw, Trace: trace})
}

// publish hands raw to the publisher goroutine WITHOUT blocking the hub:
// a Redis round trip per keystroke would stall every client in the room.
// If the queue is full the op is counted and logged, never silently lost.
func (h *Hub) publish(msg bus.Message) {
	if h.publishCh == nil {
		return
	}
	select {
	case h.publishCh <- msg:
	default:
		h.droppedPublishes.Add(1)
		h.m.ReplicationErrors.WithLabelValues("publish_queue_full").Inc()
		warnLimited(h.log, "publish_queue_full", "publish queue full: op NOT replicated, instances may diverge", "trace", msg.Trace)
	}
}

// publisher is the ONE goroutine that talks to the bus for this hub. A
// single goroutine, publishing one message at a time, keeps this instance's
// ops in the order they were applied (Redis then preserves that order).
func (h *Hub) publisher() {
	for msg := range h.publishCh {
		ctx, cancel := context.WithTimeout(context.Background(), publishTimeout)
		err := h.bus.Publish(ctx, h.id, msg)
		cancel()
		if err != nil {
			h.droppedPublishes.Add(1)
			h.m.ReplicationErrors.WithLabelValues("publish_failed").Inc()
			warnLimited(h.log, "publish_failed", "publish failed: op NOT replicated", "trace", msg.Trace, "err", err)
		}
	}
}

// applyRemote applies an op published by another instance and fans it out
// to local clients. It deliberately does NOT publish: the op already
// reached every instance via the bus, and re-publishing would make ops
// bounce between instances forever.
func (h *Hub) applyRemote(msg bus.Message) {
	defer h.observeProcessing("remote", time.Now())
	raw := msg.Payload
	env, err := decode(raw)
	if err != nil {
		h.m.ReplicationErrors.WithLabelValues("bad_remote_message").Inc()
		warnLimited(h.log, "bad_remote_message", "bad remote message", "trace", msg.Trace, "err", err)
		return
	}
	switch env.Type {
	case MsgInsertAck:
		var p InsertPayload
		if err := json.Unmarshal(env.Payload, &p); err != nil {
			h.m.ReplicationErrors.WithLabelValues("bad_remote_message").Inc()
			warnLimited(h.log, "bad_remote_message", "bad remote insert", "trace", msg.Trace, "err", err)
			return
		}
		if err := h.doc.ApplyRemoteInsert(p.toOp()); err != nil {
			h.m.Ops.WithLabelValues("remote", "insert", "rejected").Inc()
			warnLimited(h.log, "remote_op_rejected", "remote insert not applied", "trace", msg.Trace, "id", p.ID, "err", err)
			return
		}
	case MsgDeleteAck:
		var p DeletePayload
		if err := json.Unmarshal(env.Payload, &p); err != nil {
			h.m.ReplicationErrors.WithLabelValues("bad_remote_message").Inc()
			warnLimited(h.log, "bad_remote_message", "bad remote delete", "trace", msg.Trace, "err", err)
			return
		}
		if err := h.doc.ApplyRemoteDelete(p.toOp()); err != nil {
			h.m.Ops.WithLabelValues("remote", "delete", "rejected").Inc()
			warnLimited(h.log, "remote_op_rejected", "remote delete not applied", "trace", msg.Trace, "id", p.ID, "err", err)
			return
		}
	default:
		h.m.ReplicationErrors.WithLabelValues("bad_remote_message").Inc()
		warnLimited(h.log, "bad_remote_message", "unexpected remote message type", "trace", msg.Trace, "type", env.Type)
		return
	}
	h.m.Ops.WithLabelValues("remote", opType(env.Type), "applied").Inc()
	h.log.Debug("remote op applied", "trace", msg.Trace, "type", opType(env.Type))
	h.dirty = true
	h.broadcastRaw(nil, raw) // nil origin: every local client gets it
}

// bootstrap prepares a hub that was just created on this instance, BEFORE
// it serves anyone. It restores persisted state (if a loader is configured)
// and joins the cross-instance bus (if one is configured). With neither, it
// does nothing.
//
// With both, the ORDER of the steps is the whole point:
//
//  1. SUBSCRIBE first. Redis pub/sub keeps no history; anything published
//     before we subscribe is gone for good.
//  2. Buffer incoming ops while the snapshot loads.
//  3. Load the persisted snapshot.
//  4. Apply the snapshot as the base state.
//  5. Apply the buffered ops on top, in order (idempotent: an op already
//     inside the snapshot is a harmless no-op).
//  6. Only then start the normal loop.
//
// Reverse steps 1 and 3 and ops published during the load fall into a gap
// nobody can recover. No client is registered yet (register is not read
// until Run's loop starts), so nothing needs broadcasting meanwhile.
//
// If the snapshot cannot be loaded, this hub must NOT persist: its state is
// not built on the stored history, so writing it back would overwrite good
// data with a partial document. It keeps serving clients, memory-only.
func (h *Hub) bootstrap() {
	h.persist = h.saver != nil
	if h.bus == nil && h.loader == nil {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), bootstrapTimeout)
	defer cancel()

	var sub bus.Subscription
	if h.bus != nil {
		s, err := h.bus.Subscribe(ctx, h.id) // 1
		if err != nil {
			h.log.Error("DEGRADED: cannot subscribe, no cross-instance sync", "err", err)
		} else {
			sub = s
		}
	}
	// A nil channel never fires in a select: the same trick as in Run.
	var subC <-chan bus.Message
	if sub != nil {
		subC = sub.C()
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

		var buffered []bus.Message // 2
	loading:
		for {
			select {
			case msg, ok := <-subC:
				if !ok {
					h.log.Error("DEGRADED: subscription closed during bootstrap")
					sub, subC = nil, nil
					continue
				}
				buffered = append(buffered, msg)
			case r := <-done:
				if r.err != nil {
					h.log.Error("DEGRADED: snapshot load failed; serving from memory only and NOT persisting", "err", r.err)
					h.persist = false
					if sub != nil {
						sub.Close()
					}
					return
				}
				for _, op := range r.ops { // 4
					if err := h.doc.ApplyRemoteInsert(op); err != nil {
						h.log.Warn("snapshot op not applied", "id", op.ID, "err", err)
					}
				}
				for _, id := range r.deleted {
					if err := h.doc.ApplyRemoteDelete(crdt.DeleteOp{ID: id}); err != nil {
						h.log.Warn("snapshot delete not applied", "id", id, "err", err)
					}
				}
				break loading
			}
		}
		// Messages that arrived after the loader finished but are still queued.
		for drained := false; !drained; {
			select {
			case msg, ok := <-subC:
				if !ok {
					drained = true
					break
				}
				buffered = append(buffered, msg)
			default:
				drained = true
			}
		}
		for _, msg := range buffered { // 5
			h.applyRemote(msg)
		}
	}

	if sub != nil { // 6
		h.sub = sub
		h.remote = subC
		h.publishCh = make(chan bus.Message, publishQueueSize)
		go h.publisher()
	}
}

// maybeFlush starts a snapshot write if (and only if) something changed
// since the last one and no write is already running.
//
// The split matters. COPYING the state (Snapshot) must happen here, on the
// hub goroutine: only this goroutine mutates the document, so the copy is
// consistent. ENCODING and UPLOADING (CPU- and network-bound) happen in a
// separate goroutine, so a slow R2 never stalls editing.
func (h *Hub) maybeFlush() {
	if !h.dirty || h.flushing || h.saver == nil || !h.persist {
		return
	}
	frozen := h.doc.Freeze() // O(runs); the O(characters) expansion happens below, off the hub
	h.dirty = false          // edits from now on make it dirty again
	h.flushing = true

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), flushTimeout)
		defer cancel()
		ops, deleted := frozen.Snapshot()
		h.flushDone <- h.saver.Save(ctx, h.id, ops, deleted)
	}()
}

// flushFinished runs on the hub goroutine when a flush goroutine reports.
func (h *Hub) flushFinished(err error) {
	h.flushing = false
	if err != nil {
		h.dirty = true // not durable yet: try again on the next tick
		h.failedFlushes.Add(1)
		h.m.Flushes.WithLabelValues("error").Inc()
		warnLimited(h.log, "flush_failed", "flush failed, will retry: edits since the last good flush are at risk", "err", err)
		return
	}
	h.flushes.Add(1)
	h.m.Flushes.WithLabelValues("ok").Inc()
}

// finalFlush runs once, when the hub is stopping: wait for any flush in
// flight, then write whatever is still unsaved, synchronously.
func (h *Hub) finalFlush() {
	if h.saver == nil || !h.persist {
		return
	}
	if h.flushing {
		select {
		case err := <-h.flushDone:
			h.flushFinished(err)
		case <-time.After(shutdownFlushTimeout):
			h.log.Error("in-flight flush did not finish during shutdown")
		}
	}
	if !h.dirty {
		return
	}
	ops, deleted := h.doc.Snapshot()
	ctx, cancel := context.WithTimeout(context.Background(), shutdownFlushTimeout)
	defer cancel()
	if err := h.saver.Save(ctx, h.id, ops, deleted); err != nil {
		h.failedFlushes.Add(1)
		h.m.Flushes.WithLabelValues("error").Inc()
		h.log.Error("FINAL flush failed: unsaved edits are lost", "err", err)
		return
	}
	h.dirty = false
	h.flushes.Add(1)
	h.m.Flushes.WithLabelValues("ok").Inc()
}

// Stop asks the hub to flush and exit, and waits until it has (or ctx ends).
// Intended for process shutdown: after Stop the hub no longer serves clients.
//
// Stop returns only after every client's close frame has been WRITTEN (or
// its writePump gave up, bounded by writeWait). Without that wait, a process
// that exits right after Stop cuts the sockets before the frames leave, and
// clients see 1006 "abnormal closure" instead of 1001 "reconnect".
func (h *Hub) Stop(ctx context.Context) error {
	h.stopOnce.Do(func() { close(h.quit) })
	select {
	case <-h.stopped:
	case <-ctx.Done():
		return ctx.Err()
	}
	for _, c := range h.closing {
		if c.writeDone == nil { // connection-less clients in hub tests
			continue
		}
		select {
		case <-c.writeDone:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// beginJoin starts the asynchronous snapshot for c. Hub goroutine only.
func (h *Hub) beginJoin(c *Client) {
	frozen := h.doc.Freeze() // O(runs): see crdt.Frozen
	h.joining[c] = &joiner{}

	go func() {
		raw, err := h.encodeSnapshot(frozen, c.siteID)
		select {
		case h.joinDone <- joinResult{c: c, raw: raw, err: err}:
		case <-h.stopped: // the hub is gone; nobody is listening
		}
	}()
}

// encodeSnapshot turns a frozen view into the sync message. It runs on its own
// goroutine, never on the hub's, and at most maxConcurrentJoinEncodes at once.
func (h *Hub) encodeSnapshot(frozen *crdt.Frozen, siteID string) ([]byte, error) {
	select {
	case h.joinSem <- struct{}{}:
		defer func() { <-h.joinSem }()
	case <-h.stopped:
		return nil, ErrHubStopped
	}

	n := h.encodesNow.Add(1)
	defer h.encodesNow.Add(-1)
	for {
		m := h.encodesMax.Load()
		if n <= m || h.encodesMax.CompareAndSwap(m, n) {
			break
		}
	}

	if h.testJoinGate != nil {
		if gate := h.testJoinGate(siteID); gate != nil {
			select {
			case <-gate:
			case <-h.stopped:
				return nil, ErrHubStopped
			}
		}
	}

	ops, deleted := frozen.Snapshot()
	return encode(MsgSync, buildSyncPayload(siteID, ops, deleted))
}

// finishJoin runs on the hub goroutine when a snapshot is ready. It delivers the
// snapshot FIRST, then every edit buffered while it was being made, and only
// then makes the client a normal member of the room.
func (h *Hub) finishJoin(r joinResult) {
	j, ok := h.joining[r.c]
	if !ok {
		return // the client left (or was dropped) while its snapshot was being made
	}
	delete(h.joining, r.c)

	if r.err != nil {
		h.log.Error("encoding snapshot for a joining client failed", "site", r.c.siteID, "err", r.err)
		r.c.closeSend()
		h.armIdle()
		return
	}
	if !r.c.trySend(r.raw) {
		h.m.Drops.WithLabelValues("slow_joiner").Inc()
		warnLimited(h.log, "slow_joiner", "dropping client: send buffer full at registration", "site", r.c.siteID)
		r.c.closeSend()
		h.armIdle()
		return
	}
	for _, raw := range j.buffered {
		if !r.c.trySend(raw) {
			h.m.Drops.WithLabelValues("slow_joiner").Inc()
			warnLimited(h.log, "slow_joiner", "dropping client: could not take its buffered edits", "site", r.c.siteID)
			r.c.closeSend()
			h.armIdle()
			return
		}
	}
	h.clients[r.c] = true
	h.log.Info("client connected", "site", r.c.siteID, "clients", len(h.clients))
}

// broadcastRaw sends already-encoded bytes to every local client except
// origin (nil origin means everyone). A client whose buffer is full is
// dropped rather than allowed to block the hub.
func (h *Hub) broadcastRaw(origin *Client, raw []byte) {
	for c := range h.clients {
		if c == origin {
			continue
		}
		if !c.trySend(raw) {
			h.m.Drops.WithLabelValues("slow_client").Inc()
			warnLimited(h.log, "slow_client", "dropping client: send buffer full", "site", c.siteID)
			delete(h.clients, c)
			c.closeSend()
		}
	}
	// Clients still waiting for their snapshot get the edit buffered, so it
	// reaches them right after the snapshot.
	for c, j := range h.joining {
		if c == origin {
			continue
		}
		if len(j.buffered) >= maxJoinBuffer {
			h.m.Drops.WithLabelValues("slow_joiner").Inc()
			warnLimited(h.log, "slow_joiner", "dropping client: too slow to join", "site", c.siteID, "waiting", len(j.buffered))
			delete(h.joining, c)
			c.closeSend()
			continue
		}
		j.buffered = append(j.buffered, raw)
	}
	h.armIdle() // a dropped client may have been the last one
}

// opType maps a replicated message type to the "type" label of weave_ops_total.
func opType(t MsgType) string {
	if t == MsgDeleteAck {
		return "delete"
	}
	return "insert"
}
