package ws

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// Drain stops the instance from taking on NEW documents, but documents it
// already serves keep working: it owns them until shutdown.
func TestDrainRefusesNewDocumentsButKeepsOpenOnes(t *testing.T) {
	m := NewHubManager(10)
	open, err := m.Get("open")
	if err != nil {
		t.Fatal(err)
	}

	m.Drain()
	m.Drain() // idempotent

	if _, err := m.Get("new"); !errors.Is(err, ErrDraining) {
		t.Fatalf("Get(new) while draining: err = %v, want ErrDraining", err)
	}
	got, err := m.Get("open")
	if err != nil || got != open {
		t.Fatalf("Get(open) while draining = %p, %v; want the existing hub %p", got, err, open)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := m.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
}

// The whole sequence as a client sees it: during the drain a new document is
// refused with 503 while an open one still accepts a joiner; at shutdown every
// client is closed with 1001 ("reconnect"), not an empty close frame.
func TestDrainThenShutdownAsSeenByClients(t *testing.T) {
	m := NewHubManager(10)
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", NewServer(m).ServeWS)
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws"

	first, _ := dial(t, wsURL, "open")
	m.Drain()

	_, resp, err := websocket.DefaultDialer.Dial(wsURL+"?doc=new", nil)
	if err == nil {
		t.Fatal("a NEW document was opened while draining")
	}
	if resp == nil || resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("new document while draining: resp = %v, want 503", resp)
	}

	joiner, _ := dial(t, wsURL, "open") // the open document still takes clients

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := m.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	for name, conn := range map[string]*websocket.Conn{"first": first, "joiner": joiner} {
		if code := readCloseCode(t, conn); code != CloseReconnect {
			t.Errorf("%s: close code = %d, want %d (reconnect)", name, code, CloseReconnect)
		}
	}
}

// readCloseCode reads until the connection closes and returns the close code.
func readCloseCode(t *testing.T, conn *websocket.Conn) int {
	t.Helper()
	conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	for {
		_, _, err := conn.ReadMessage()
		if err == nil {
			continue
		}
		var ce *websocket.CloseError
		if errors.As(err, &ce) {
			return ce.Code
		}
		t.Fatalf("connection ended without a close frame: %v", err)
	}
}
