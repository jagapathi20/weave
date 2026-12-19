package main

import (
	"bytes"
	"errors"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// These tests run the REAL binary and send it real signals, because graceful
// shutdown lives in main(): signal handling, ordering, and the process exit
// code cannot be tested by calling functions.

// syncBuffer is a bytes.Buffer safe to write from the process and read from the test.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

type weaveProc struct {
	cmd    *exec.Cmd
	base   string // http://127.0.0.1:port
	wsURL  string
	logs   *syncBuffer
	exited chan error
}

func startWeave(t *testing.T, drain string) *weaveProc {
	t.Helper()
	if testing.Short() || runtime.GOOS == "windows" {
		t.Skip("end-to-end shutdown test: needs to build the binary and send signals")
	}
	bin := filepath.Join(t.TempDir(), "weave")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}

	l, err := net.Listen("tcp", "127.0.0.1:0") // borrow a free port
	if err != nil {
		t.Fatal(err)
	}
	port := strconv.Itoa(l.Addr().(*net.TCPAddr).Port)
	l.Close()

	p := &weaveProc{
		base:   "http://127.0.0.1:" + port,
		wsURL:  "ws://127.0.0.1:" + port + "/ws",
		logs:   &syncBuffer{},
		exited: make(chan error, 1),
	}
	p.cmd = exec.Command(bin)
	// A minimal environment: no Redis, Postgres or R2, so single-instance,
	// in-memory, authentication off. Shutdown behaviour is the same.
	p.cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "PORT=" + port, "SHUTDOWN_DRAIN=" + drain}
	p.cmd.Stdout, p.cmd.Stderr = p.logs, p.logs
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { p.exited <- p.cmd.Wait() }()
	t.Cleanup(func() {
		p.cmd.Process.Kill()
		if t.Failed() {
			t.Logf("server log:\n%s", p.logs.String())
		}
	})

	deadline := time.Now().Add(10 * time.Second)
	for p.health() != http.StatusOK {
		if time.Now().After(deadline) {
			t.Fatalf("server did not become healthy\n%s", p.logs.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
	return p
}

func (p *weaveProc) health() int {
	resp, err := http.Get(p.base + "/healthz")
	if err != nil {
		return 0
	}
	resp.Body.Close()
	return resp.StatusCode
}

func (p *weaveProc) signal(t *testing.T) {
	t.Helper()
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
}

func (p *weaveProc) waitExit(t *testing.T, within time.Duration) {
	t.Helper()
	select {
	case err := <-p.exited:
		if err != nil {
			t.Fatalf("process exited with %v, want a clean exit", err)
		}
	case <-time.After(within):
		t.Fatalf("process still running %v after SIGTERM", within)
	}
	if !strings.Contains(p.logs.String(), "bye") {
		t.Fatal(`process exited without reaching the end of shutdown ("bye" not logged)`)
	}
}

// dialDoc opens a document and reads its sync message.
func dialDoc(t *testing.T, p *weaveProc, doc string) *websocket.Conn {
	t.Helper()
	conn, _, err := websocket.DefaultDialer.Dial(p.wsURL+"?doc="+doc, nil)
	if err != nil {
		t.Fatalf("dial %s: %v", doc, err)
	}
	t.Cleanup(func() { conn.Close() })
	conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, _, err := conn.ReadMessage(); err != nil {
		t.Fatalf("%s: no sync message: %v", doc, err)
	}
	conn.SetReadDeadline(time.Time{})
	return conn
}

func TestShutdownDrainsThenClosesWithReconnect(t *testing.T) {
	const drain = 2 * time.Second
	p := startWeave(t, drain.String())
	first := dialDoc(t, p, "open")

	// Read the close code in the background, timing when it arrives.
	type closed struct {
		code int
		at   time.Time
	}
	gotClose := make(chan closed, 1)
	go func() {
		for {
			_, _, err := first.ReadMessage()
			if err != nil {
				var ce *websocket.CloseError
				code := 0
				if errors.As(err, &ce) {
					code = ce.Code
				}
				gotClose <- closed{code, time.Now()}
				return
			}
		}
	}()

	sent := time.Now()
	p.signal(t)

	// 1. The health check fails quickly, so a balancer stops routing here.
	deadline := time.Now().Add(time.Second)
	for p.health() != http.StatusServiceUnavailable {
		if time.Now().After(deadline) {
			t.Fatal("/healthz did not report 503 within 1s of SIGTERM")
		}
		time.Sleep(20 * time.Millisecond)
	}

	// 2. During the drain: new documents are refused, open ones still work.
	_, resp, err := websocket.DefaultDialer.Dial(p.wsURL+"?doc=new", nil)
	if err == nil || resp == nil || resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("new document during drain: err=%v resp=%v, want 503", err, resp)
	}
	dialDoc(t, p, "open")

	// 3. Existing clients are closed with 1001 only AFTER the drain period.
	select {
	case c := <-gotClose:
		if c.code != 1001 {
			t.Fatalf("close code = %d, want 1001 (reconnect)", c.code)
		}
		if waited := c.at.Sub(sent); waited < drain-200*time.Millisecond {
			t.Fatalf("clients were closed %v after SIGTERM, before the %v drain ended", waited, drain)
		}
	case <-time.After(drain + 5*time.Second):
		t.Fatal("client was never closed")
	}

	// 4. The process finishes the whole sequence and exits cleanly.
	p.waitExit(t, 5*time.Second)
}

// A second signal skips the rest of the drain but still flushes and exits
// cleanly: impatience must not cost the documents' last edits.
func TestSecondSignalSkipsTheDrain(t *testing.T) {
	p := startWeave(t, "60s")
	dialDoc(t, p, "open")

	p.signal(t)
	deadline := time.Now().Add(time.Second)
	for p.health() != http.StatusServiceUnavailable { // first signal handled
		if time.Now().After(deadline) {
			t.Fatal("/healthz did not report 503 after the first SIGTERM")
		}
		time.Sleep(20 * time.Millisecond)
	}
	p.signal(t)

	p.waitExit(t, 5*time.Second) // far less than the 60s drain
	if !strings.Contains(p.logs.String(), "skipping the rest of the drain") {
		t.Fatal("second signal was not recognised")
	}
}
