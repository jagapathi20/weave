package ws

import (
	"encoding/json"
	"fmt"

	"github.com/jagapathi20/weave/crdt"
)

type MsgType string

const (
	// client -> server
	MsgInsert MsgType = "insert"
	MsgDelete MsgType = "delete"

	// MsgReauth carries a fresh access token over the already-open connection,
	// so a long editing session can outlive any single access token without
	// reconnecting. Handled by readPump only; never reaches the hub.
	MsgReauth MsgType = "reauth"

	// Server -> Client
	MsgSync      MsgType = "sync"
	MsgInsertAck MsgType = "insert_ack" // insert broadcast
	MsgDeleteAck MsgType = "delete_ack" // delete broadcast
	MsgError     MsgType = "error"

	// MsgRedirect tells the client that ANOTHER instance owns this document
	// and it should reconnect there. Sent right before the server closes the
	// connection with CloseRedirect.
	MsgRedirect MsgType = "redirect"

	// MsgAccess tells the client its access level changed (or that it tried to
	// write without the right to). The payload is the level: read, write or owner.
	MsgAccess MsgType = "access"

	// MsgReauthOK acknowledges a successful MsgReauth and reports the new deadline.
	MsgReauthOK MsgType = "reauth_ok"
)

// CloseReconnect (1001, "Going Away" in RFC 6455) closes every client of a hub
// that stops serving its document: the instance is shutting down, or it lost
// the document's ownership lease. Clients should reconnect after a short random
// delay (so a whole room does not reconnect in the same millisecond); the load
// balancer and the ownership registry send them to the right instance.
const CloseReconnect = 1001

// CloseRedirect is the WebSocket close code that accompanies MsgRedirect.
// Codes 4000-4999 are reserved for applications.
const CloseRedirect = 4307

// Close codes for authentication, in the same application range.
// 4401 echoes HTTP 401 ("authenticate again"), 4403 echoes 403.
const (
	CloseAuthExpired = 4401 // access token expired and no re-auth arrived in time
	CloseAuthDenied  = 4403 // re-auth presented a token for a DIFFERENT user

	// CloseAccessRevoked: the user's access to this document was removed (or
	// the document was deleted) while the connection was open. 4404 echoes the
	// HTTP policy of answering "no such document" for both cases.
	CloseAccessRevoked = 4404
)

// Envelope the outer shape of every message
type Envelope struct {
	Type    MsgType         `json:"type"`
	Payload json.RawMessage `json:"payload"`
}

type InsertPayload struct {
	ID         WireID `json:"id"`
	Value      rune   `json:"value"`
	LeftOrigin WireID `json:"leftOrigin"`
}

type DeletePayload struct {
	ID WireID `json:"id"`
}

type WireID struct {
	Counter uint64 `json:"counter"`
	SiteID  string `json:"siteId"`
}

type SyncPayload struct {
	SiteID  string          `json:"siteId"`
	Ops     []InsertPayload `json:"ops"`
	Deleted []WireID        `json:"deleted"`
}

// RedirectPayload names the owning instance. URL is its public address when
// it has one; behind a load balancer the client reconnects to the SAME url and
// the balancer routes by the "weave_instance" cookie set on the upgrade response.
type RedirectPayload struct {
	Instance string `json:"instance"`
	URL      string `json:"url,omitempty"`
}

// AccessPayload is the body of MsgAccess.
type AccessPayload struct {
	Level string `json:"level"`
}

// ReauthPayload is the body of MsgReauth: a new access token.
type ReauthPayload struct {
	Token string `json:"token"`
}

// ReauthOKPayload tells the client when the connection will next expire
// (Unix milliseconds), so it can schedule its next re-auth.
type ReauthOKPayload struct {
	ExpiresAt int64 `json:"expiresAt"`
}

// Trace is the id of the client message that caused the error, when there is
// one. It is the only place a client sees a trace id: a user who reports a
// problem can quote it, and the server's log lines for that message carry it.
type ErrorPayload struct {
	Message string `json:"message"`
	Trace   string `json:"trace,omitempty"`
}

func toWireID(id crdt.ID) WireID {
	return WireID{Counter: id.Counter, SiteID: id.SiteID}
}

func fromWireID(w WireID) crdt.ID {
	return crdt.ID{Counter: w.Counter, SiteID: w.SiteID}
}

func toInsertPayload(op crdt.InsertOp) InsertPayload {
	return InsertPayload{
		ID:         toWireID(op.ID),
		Value:      op.Value,
		LeftOrigin: toWireID(op.LeftOrigin),
	}
}

func (p InsertPayload) toOp() crdt.InsertOp {
	return crdt.InsertOp{
		ID:         fromWireID(p.ID),
		Value:      p.Value,
		LeftOrigin: fromWireID(p.LeftOrigin),
	}
}

func (p DeletePayload) toOp() crdt.DeleteOp {
	return crdt.DeleteOp{ID: fromWireID(p.ID)}
}

func encode(t MsgType, payload any) ([]byte, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("ws: marshal payload for %s: %w", t, err)
	}
	env := Envelope{Type: t, Payload: raw}
	return json.Marshal(env)
}

func decode(raw []byte) (Envelope, error) {
	var env Envelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return Envelope{}, fmt.Errorf("ws: decode envelope: %w", err)
	}
	return env, nil
}

// buildSyncPayload converts a document snapshot into the wire shape sent to
// a newly connected client. It is pure (no I/O, no shared state), so it can
// be called from inside the hub loop.
func buildSyncPayload(siteID string, ops []crdt.InsertOp, deleted []crdt.ID) SyncPayload {
	payload := SyncPayload{
		SiteID:  siteID,
		Ops:     make([]InsertPayload, 0, len(ops)),
		Deleted: make([]WireID, 0, len(deleted)),
	}
	for _, op := range ops {
		payload.Ops = append(payload.Ops, toInsertPayload(op))
	}
	for _, id := range deleted {
		payload.Deleted = append(payload.Deleted, toWireID(id))
	}
	return payload
}
