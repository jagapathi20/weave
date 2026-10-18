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

	// Server -> Client
	MsgSync      MsgType = "sync"
	MsgInsertAck MsgType = "insert_ack" // insert broadcast
	MsgDeleteAck MsgType = "delete_ack" // delete broadcast
	MsgError     MsgType = "error"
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

type ErrorPayload struct {
	Message string `json:"message"`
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
// a newly connected client. Itis pure (no I/O, noshared state), so it can
// be called from inside the hub loop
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
