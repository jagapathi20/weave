package ws

import (
	"encoding/json"
	"log"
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
		c.hub.unregister <- c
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
			c.hub.insertIn <- insertRequest{from: c, op: p.toOp()}

		case MsgDelete:
			var p DeletePayload
			if err := json.Unmarshal(env.Payload, &p); err != nil {
				c.sendError("bad delete payload: " + err.Error())
				continue
			}
			c.hub.deleteIn <- deleteRequest{from: c, op: p.toOp()}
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
				c.conn.WriteMessage(websocket.CloseMessage, []byte{})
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
	select {
	case c.send <- raw:
	default:
	}
}
