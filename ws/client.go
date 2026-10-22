package ws

import (
	"encoding/json"
	"log"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const (
	writeWait      = 10 * time.Second
	pongWait       = 60 * time.Second
	pingPeriod     = (pongWait * 9) / 10
	sendBufferSize = 256
)

// Client is one WebSocket connection, i.e. one browser tab. Exactly two
// goroutines own its lifecycle: readPump and writePump.
type Client struct {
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
	}
}

func (c *Client) readPump() {
	defer func() {
		c.hub.Unregister(c)
		c.conn.Close()
	}()

	c.conn.SetReadDeadline(time.Now().Add(pongWait))
	c.conn.SetPongHandler(func(string) error {
		c.conn.SetReadDeadline(time.Now().Add(pongWait))
		return nil
	})

	for {
		_, raw, err := c.conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				log.Printf("ws: client %s read error: %v", c.siteID, err)
			}
			return
		}

		env, err := decode(raw)
		if err != nil {
			c.sendError(err.Error())
			continue
		}

		switch env.Type {
		case MsgInsert:
			var p InsertPayload
			if err := json.Unmarshal(env.Payload, &p); err != nil {
				c.sendError("bad insert payload: " + err.Error())
				continue
			}
			c.hub.submitInsert(insertRequest{from: c, op: p.toOp()})

		case MsgDelete:
			var p DeletePayload
			if err := json.Unmarshal(env.Payload, &p); err != nil {
				c.sendError("bad delete payload: " + err.Error())
				continue
			}
			c.hub.submitDelete(deleteRequest{from: c, op: p.toOp()})
		default:
			c.sendError("unknown message type: " + string(env.Type))

		}

	}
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

func (c *Client) sendError(msg string) {
	raw, err := encode(MsgError, ErrorPayload{Message: msg})
	if err != nil {
		log.Printf("ws: encode error payload: %v", err)
		return
	}
	c.trySend(raw)
}