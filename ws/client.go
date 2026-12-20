package ws

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"github.com/jagapathi20/weave/auth"
	"github.com/jagapathi20/weave/meta"
	"github.com/jagapathi20/weave/obs"
	"github.com/jagapathi20/weave/perms"
)

const (
	writeWait      = 10 * time.Second
	pongWait       = 60 * time.Second
	pingPeriod     = (pongWait * 9) / 10
	sendBufferSize = 256

	// permCheckTimeout bounds one AccessFor query, so a stuck database cannot
	// stall a connection (or an upgrade) indefinitely.
	permCheckTimeout = 3 * time.Second
	defaultPermRetry = 3 * time.Second
)

// Client is one WebSocket connection, i.e. one browser tab. Exactly two
// goroutines own its lifecycle: readPump and writePump.
type Client struct {
	m   *obs.Metrics // never nil (noMetrics by default)
	log *slog.Logger // every line carries site=<id> (and doc=<id> once known)

	hub    *Hub
	conn   *websocket.Conn
	siteID string
	send   chan []byte

	// send is closed (by closeSend) when the hub drops or releases this
	// client. Sending on a closed channel panics, and more than one goroutine
	// sends to a client (the hub, and readPump's sendError), so every send and
	// the close go through this mutex and the closed flag.
	mu     sync.Mutex
	closed bool

	// If closeCode is set (before closeSend), writePump sends it as the
	// WebSocket close code instead of a plain close.
	closeCode   int
	closeReason string

	// Authentication. Set by ServeWS before readPump starts; all nil/zero when
	// the server runs without auth. userID never changes for the life of the
	// connection (re-auth must present the same user). authExp is owned by
	// readPump alone, so it needs no lock.
	auth    Authenticator
	userID  string
	authExp time.Time

	// writeDone is closed when writePump has exited. After readPump decides to
	// close the connection itself (token expired) it waits for this, so the
	// queued error message and the close frame actually reach the browser
	// before conn.Close() cuts the socket.
	writeDone chan struct{}

	// Authorization (Stage 4h). All of these are owned by readPump after it
	// starts, so none needs a lock. authz == nil means "any authenticated
	// user may do anything", the behaviour before 4h.
	docID      string
	authz      Authorizer
	watch      *perms.Watch  // permission-change signals for (docID, userID)
	access     meta.Access   // last access the database confirmed
	uncertain  bool          // the last re-check FAILED: we do not know, so writes are paused
	retryEvery time.Duration // how soon to re-ask after a failed check
	hinted     bool          // already sent an "access" hint after a rejected write
}

// trySend queues raw for the client without ever blocking or panicking.
// It reports false if the client is closed or its buffer is full.
func (c *Client) trySend(raw []byte) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return false
	}
	select {
	case c.send <- raw:
		return true
	default:
		return false
	}
}

// closeSend closes the outbound channel exactly once. writePump then
// flushes what is queued, sends the close frame and ends.
func (c *Client) closeSend() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.closed {
		c.closed = true
		close(c.send)
	}
}

// closeWith closes the outbound channel with a specific WebSocket close code.
// The code is written under the mutex and only if nobody closed first, so it
// can never race with writePump reading it: writePump reads the code only
// AFTER it observes the channel closed, and the close happens-after the write.
// (redirect() sets the code without the lock; that is safe only because it
// runs before the client is registered with a hub. readPump has no such luck:
// the hub may close this client at any moment.)
func (c *Client) closeWith(code int, reason string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.closed {
		c.closed = true
		c.closeCode, c.closeReason = code, reason
		close(c.send)
	}
}

// setAuth binds the verified identity to the connection.
func (c *Client) setAuth(a Authenticator, id auth.Identity) {
	c.auth, c.userID, c.authExp = a, id.UserID, id.ExpiresAt
}

// setAuthz binds the authorization state to the connection.
func (c *Client) setAuthz(a Authorizer, w *perms.Watch, access meta.Access, retry time.Duration) {
	if retry <= 0 {
		retry = defaultPermRetry
	}
	c.authz, c.watch, c.access, c.retryEvery = a, w, access, retry
}

// mayWrite reports whether this connection's edits may reach the hub.
func (c *Client) mayWrite() bool {
	return c.authz == nil || (!c.uncertain && c.access.CanWrite())
}

// rejectWrite answers an edit that is not allowed. The edit never reaches the
// hub, so a read-only user cannot change the document by any message sequence.
func (c *Client) rejectWrite(trace string) {
	if c.uncertain {
		c.sendErrorTraced("edits are paused: your permissions cannot be verified right now", trace)
	} else {
		c.sendErrorTraced("this document is read-only for you", trace)
	}
	// Once per connection, tell the client its real level, in case its UI
	// still believes it can edit (it learned its level before connecting).
	if !c.hinted {
		c.hinted = true
		c.sendAccess()
	}
}

// sendAccess reports the EFFECTIVE level: while edits are paused because the
// permission could not be verified, a writer is told "read", so a UI that
// follows these messages disables editing instead of letting the user type
// into a document that is rejecting their edits.
func (c *Client) sendAccess() {
	level := c.access
	if c.uncertain && level.CanWrite() {
		level = meta.AccessRead
	}
	if raw, err := encode(MsgAccess, AccessPayload{Level: string(level)}); err == nil {
		c.trySend(raw)
	}
}

type recheckResult int

const (
	accessConfirmed recheckResult = iota
	accessRevoked                 // the user may no longer read the document: connection closed
	accessUnknown                 // the database could not be asked: retry later
)

// recheckAccess re-asks the database what this user may do NOW and applies the
// answer. The permission event that triggered it is never trusted for its
// content, only as a reason to ask.
//
// If the database cannot answer we do not guess: the connection is kept (a
// brief database blip must not disconnect every editor) but EDITS ARE PAUSED
// until a re-check succeeds, so a user whose access was just revoked cannot
// keep writing during an outage.
func (c *Client) recheckAccess() recheckResult {
	ctx, cancel := context.WithTimeout(context.Background(), permCheckTimeout)
	defer cancel()
	ac, err := c.authz.AccessFor(ctx, c.docID, c.userID)
	switch {
	case err == nil && ac.CanRead():
		changed := ac != c.access || c.uncertain
		c.access, c.uncertain = ac, false
		if changed {
			c.m.AccessRechecks.WithLabelValues("changed").Inc()
			c.sendAccess()
		} else {
			c.m.AccessRechecks.WithLabelValues("unchanged").Inc()
		}
		return accessConfirmed
	case err == nil || errors.Is(err, meta.ErrNotFound):
		c.m.AccessRechecks.WithLabelValues("revoked").Inc()
		c.m.ForcedCloses.WithLabelValues("access_revoked").Inc()
		c.sendError("your access to this document was removed")
		c.closeWith(CloseAccessRevoked, "access revoked")
		return accessRevoked
	default:
		c.m.AccessRechecks.WithLabelValues("error").Inc()
		warnLimited(c.log, "recheck_failed", "permission re-check failed; pausing edits", "err", err)
		c.uncertain = true
		return accessUnknown
	}
}

// redirect tells the client to reconnect to another instance, then closes it.
func (c *Client) redirect(owner RedirectPayload) {
	if raw, err := encode(MsgRedirect, owner); err == nil {
		c.trySend(raw)
	}
	c.closeCode, c.closeReason = CloseRedirect, "document is owned by another instance"
	c.closeSend()
}

func NewClient(hub *Hub, conn *websocket.Conn, siteID string) *Client {
	return &Client{
		hub:    hub,
		conn:   conn,
		siteID: siteID,
		send:   make(chan []byte, sendBufferSize),

		writeDone: make(chan struct{}),
		m:         noMetrics,
		log:       slog.Default().With("site", siteID),
	}
}

// frame is one result of conn.ReadMessage, handed from the reader goroutine
// to readPump.
type frame struct {
	raw []byte
	err error
}

// readPump owns the connection's lifetime and handles every message the
// client sends. With authentication on it must ALSO react to the clock: a
// blocking conn.ReadMessage() cannot be interrupted by a timer, so the read
// runs in a small helper goroutine and readPump selects between "a message
// arrived" and "the access token expired".
func (c *Client) readPump() {
	frames := make(chan frame) // unbuffered: at most one message is read ahead, TCP backpressure is kept
	stop := make(chan struct{})
	closing := false // true when WE ended the connection and writePump must flush a close frame first

	defer func() {
		close(stop) // lets the reader goroutine exit if it is blocked handing us a frame
		c.hub.Unregister(c)
		if closing && c.writeDone != nil {
			select {
			case <-c.writeDone:
			case <-time.After(writeWait):
			}
		}
		// Unblocks the reader goroutine if it is still inside ReadMessage.
		c.conn.Close()
	}()

	c.conn.SetReadDeadline(time.Now().Add(pongWait))
	c.conn.SetPongHandler(func(string) error {
		c.conn.SetReadDeadline(time.Now().Add(pongWait))
		return nil
	})

	go func() {
		for {
			_, raw, err := c.conn.ReadMessage()
			select {
			case frames <- frame{raw, err}:
			case <-stop:
				return
			}
			if err != nil {
				return
			}
		}
	}()

	// The expiry timer. A nil channel blocks forever in a select, which is
	// exactly "no expiry" for a server without auth.
	var timer *time.Timer
	var expiry <-chan time.Time
	if c.auth != nil {
		timer = time.NewTimer(time.Until(c.authExp))
		expiry = timer.C
		defer timer.Stop()
	}

	// Permission changes: a THIRD thing readPump waits for, next to socket
	// messages and the expiry timer. A nil channel never fires, so with no
	// authorizer this costs nothing.
	var permC <-chan struct{}
	if c.watch != nil {
		permC = c.watch.C
		defer c.watch.Stop()
	}
	var retry *time.Timer
	var retryC <-chan time.Time
	defer func() {
		if retry != nil {
			retry.Stop()
		}
	}()
	// recheck re-asks the database and arms/disarms the retry timer. It
	// reports true when the connection was closed.
	recheck := func() (stop bool) {
		switch c.recheckAccess() {
		case accessRevoked:
			closing = true
			return true
		case accessUnknown:
			if retry != nil {
				retry.Stop()
			}
			retry = time.NewTimer(c.retryEvery)
			retryC = retry.C
		default:
			if retry != nil {
				retry.Stop()
				retry = nil
			}
			retryC = nil
		}
		return false
	}

	for {
		select {
		case <-permC:
			if recheck() {
				return
			}

		case <-retryC:
			retryC = nil
			if recheck() {
				return
			}

		case f := <-frames:
			if f.err != nil {
				if websocket.IsUnexpectedCloseError(f.err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
					warnLimited(c.log, "read_error", "unexpected read error", "err", f.err)
				}
				return
			}
			// select picks at random when a message and the timer are both
			// ready, so the timer alone would let one message slip past the
			// deadline. Checking the clock here makes expiry exact.
			if c.auth != nil && !time.Now().Before(c.authExp) {
				c.expired()
				closing = true
				return
			}
			reauthed, closed := c.handle(f.raw)
			if closed {
				closing = true
				return
			}
			if reauthed {
				// A Timer that has fired must be drained before Reset, or a
				// stale tick would expire the connection immediately.
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				timer.Reset(time.Until(c.authExp))
				// Backstop: pub/sub can lose an event, so every re-auth also
				// re-checks permissions. That bounds a missed revocation to
				// one access-token lifetime.
				if c.authz != nil && recheck() {
					return
				}
			}

		case <-expiry:
			c.expired()
			closing = true
			return
		}
	}
}

func (c *Client) expired() {
	c.m.ForcedCloses.WithLabelValues("token_expired").Inc()
	c.sendError("access token expired")
	c.closeWith(CloseAuthExpired, "access token expired")
}

// handle processes one client message. reauthed: the connection's deadline
// changed (readPump must re-arm its timer). closed: handle ended the connection.
//
// Every message gets a fresh trace id here, at the edge, before anything can
// go wrong with it: error replies quote it and log lines carry it, and for an
// edit it travels with the op through the hub and to other instances.
func (c *Client) handle(raw []byte) (reauthed, closed bool) {
	trace := newTraceID()
	env, err := decode(raw)
	if err != nil {
		c.sendErrorTraced(err.Error(), trace)
		return false, false
	}

	switch env.Type {
	case MsgInsert:
		if !c.mayWrite() {
			c.rejectWrite(trace)
			return false, false
		}
		var p InsertPayload
		if err := json.Unmarshal(env.Payload, &p); err != nil {
			c.sendErrorTraced("bad insert payload: "+err.Error(), trace)
			return false, false
		}
		c.hub.submitInsert(insertRequest{from: c, op: p.toOp(), trace: trace})

	case MsgDelete:
		if !c.mayWrite() {
			c.rejectWrite(trace)
			return false, false
		}
		var p DeletePayload
		if err := json.Unmarshal(env.Payload, &p); err != nil {
			c.sendErrorTraced("bad delete payload: "+err.Error(), trace)
			return false, false
		}
		c.hub.submitDelete(deleteRequest{from: c, op: p.toOp(), trace: trace})

	case MsgReauth:
		return c.reauth(env.Payload)

	default:
		c.sendErrorTraced("unknown message type: "+string(env.Type), trace)
	}
	return false, false
}

// reauth swaps in a fresh access token without reconnecting.
//
// It is connection-scoped and never reaches the hub: the hub knows documents
// and clients, not credentials.
//
// Policy: a token that does not verify (bad, expired) is an ERROR MESSAGE only.
// The client keeps its current deadline and may retry, e.g. after refreshing
// again. A token for a DIFFERENT user closes the connection: nothing legitimate
// does that, and an open socket must never change hands.
func (c *Client) reauth(payload []byte) (reauthed, closed bool) {
	if c.auth == nil {
		c.sendError("authentication is not enabled on this server")
		return false, false
	}
	var p ReauthPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		c.sendError("bad reauth payload: " + err.Error())
		return false, false
	}
	id, err := c.auth.VerifyAccess(p.Token)
	if err != nil {
		c.sendError("reauth failed: invalid or expired token")
		return false, false
	}
	if id.UserID != c.userID {
		c.m.ForcedCloses.WithLabelValues("identity_mismatch").Inc()
		c.sendError("reauth failed: token belongs to a different user")
		c.closeWith(CloseAuthDenied, "identity mismatch")
		return false, true
	}
	c.authExp = id.ExpiresAt
	if raw, err := encode(MsgReauthOK, ReauthOKPayload{ExpiresAt: id.ExpiresAt.UnixMilli()}); err == nil {
		c.trySend(raw)
	}
	return true, false
}

// Both the data writes and the ping share this one
// goroutine because gorilla/websocket forbids concurrent writers on the
// same connection — that's the one exception to "split reads and writes
// across goroutines": you may split READ from WRITE, but not WRITE from
// WRITE.
func (c *Client) writePump() {
	ticker := time.NewTicker(pingPeriod)
	defer func() {
		ticker.Stop()
		c.conn.Close()
		if c.writeDone != nil { // nil for the connection-less clients hub tests build
			close(c.writeDone)
		}
	}()

	for {
		select {
		case msg, ok := <-c.send:
			c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if !ok {
				if c.closeCode != 0 {
					c.conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(c.closeCode, c.closeReason))
				} else {
					c.conn.WriteMessage(websocket.CloseMessage, []byte{})
				}
				return
			}
			if err := c.conn.WriteMessage(websocket.TextMessage, msg); err != nil {
				return
			}

		case <-ticker.C:
			c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

func (c *Client) sendError(msg string) { c.sendErrorTraced(msg, "") }

// sendErrorTraced sends an error that is about one client message, quoting
// that message's trace id.
func (c *Client) sendErrorTraced(msg, trace string) {
	raw, err := encode(MsgError, ErrorPayload{Message: msg, Trace: trace})
	if err != nil {
		c.log.Error("encode error payload", "err", err)
		return
	}
	c.trySend(raw)
}
