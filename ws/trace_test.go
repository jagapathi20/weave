package ws

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jagapathi20/weave/bus"
	"github.com/jagapathi20/weave/crdt"
)

// logRecorder captures JSON log lines from every logger created while it is
// the default. Hubs and clients take their logger from slog.Default() when
// they are created, so it must be installed BEFORE the instances start.
type logRecorder struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (r *logRecorder) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.buf.Write(p)
}

func recordLogs(t *testing.T) *logRecorder {
	t.Helper()
	rec := &logRecorder{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(rec, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	failLog.Reset() // warnings are rate-limited process-wide: start this test with a clean slate
	return rec
}

// lines returns the decoded log lines whose msg is msg.
func (r *logRecorder) lines(msg string) []map[string]any {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []map[string]any
	for _, l := range strings.Split(r.buf.String(), "\n") {
		var m map[string]any
		if json.Unmarshal([]byte(l), &m) == nil && m["msg"] == msg {
			out = append(out, m)
		}
	}
	return out
}

func (r *logRecorder) waitFor(t *testing.T, msg string) []map[string]any {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		if l := r.lines(msg); len(l) > 0 {
			return l
		}
		if time.Now().After(deadline) {
			t.Fatalf("no %q log line", msg)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// One edit, followed across two instances by its trace id: instance A logs
// "op applied" with trace T, instance B logs "remote op applied" with the
// SAME T, and the client on B receives the edit without any trace in it.
func TestTraceFollowsAnEditAcrossInstances(t *testing.T) {
	rec := recordLogs(t)
	broker := bus.NewMemoryBroker()
	_, urlA := startInstance(t, broker.NewBus("A"))
	_, urlB := startInstance(t, broker.NewBus("B"))

	a, siteA := dial(t, urlA, "doc")
	b, _ := dial(t, urlB, "doc")

	op, _ := crdt.NewDocument(siteA).LocalInsert(crdt.StartOfDocument(), 'x')
	sendInsert(t, a, op)

	b.SetReadDeadline(time.Now().Add(3 * time.Second))
	_, raw, err := b.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "trace") {
		t.Fatalf("a client received a trace id in an edit: %s", raw)
	}

	applied := rec.waitFor(t, "op applied")[0]
	remote := rec.waitFor(t, "remote op applied")[0]
	trace, _ := applied["trace"].(string)
	if trace == "" {
		t.Fatalf("op applied without a trace: %v", applied)
	}
	if remote["trace"] != trace {
		t.Fatalf("trace changed between instances: A %q, B %q", trace, remote["trace"])
	}
	if applied["doc"] != "doc" || applied["site"] != siteA {
		t.Fatalf("hub log line lacks doc/site fields: %v", applied)
	}
}

// An error reply quotes the trace id of the message that caused it, and the
// server's log line for that message carries the same id: a user can report
// the id and it leads straight to the log line.
func TestErrorReplyQuotesTheTraceInTheLogs(t *testing.T) {
	rec := recordLogs(t)
	_, url := startInstance(t, bus.NewMemoryBroker().NewBus("A"))
	a, siteA := dial(t, url, "doc")

	bad, _ := crdt.NewDocument(siteA).LocalInsert(crdt.StartOfDocument(), 'x')
	bad.Value = 0xD800 // not a valid character: the hub rejects it
	sendInsert(t, a, bad)

	env := readEnv(t, a, 3*time.Second)
	if env.Type != MsgError {
		t.Fatalf("got %s, want error", env.Type)
	}
	var p ErrorPayload
	if err := json.Unmarshal(env.Payload, &p); err != nil || p.Trace == "" {
		t.Fatalf("error reply without a trace: %+v (%v)", p, err)
	}
	logged := rec.waitFor(t, "op rejected")[0]
	if logged["trace"] != p.Trace {
		t.Fatalf("log trace %q != reply trace %q", logged["trace"], p.Trace)
	}
}

// Two messages never share a trace id, even an undo that deletes the very
// character an earlier insert created (same CRDT id, different message).
func TestEachMessageGetsItsOwnTrace(t *testing.T) {
	rec := recordLogs(t)
	_, url := startInstance(t, bus.NewMemoryBroker().NewBus("A"))
	a, siteA := dial(t, url, "doc")

	op, _ := crdt.NewDocument(siteA).LocalInsert(crdt.StartOfDocument(), 'x')
	sendInsert(t, a, op)
	raw, _ := encode(MsgDelete, DeletePayload{ID: toWireID(op.ID)})
	if err := a.WriteMessage(websocket.TextMessage, raw); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for len(rec.lines("op applied")) < 2 {
		if time.Now().After(deadline) {
			t.Fatal("expected two applied ops")
		}
		time.Sleep(10 * time.Millisecond)
	}
	l := rec.lines("op applied")
	if l[0]["trace"] == l[1]["trace"] {
		t.Fatalf("insert and delete of the same character share trace %q", l[0]["trace"])
	}
}
