package ws

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jagapathi20/weave/crdt"
	"github.com/jagapathi20/weave/obs"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
)

// histogram returns the sample count and sum of a histogram (one label set).
func histogram(t *testing.T, m *obs.Metrics, name string, label ...string) (uint64, float64) {
	t.Helper()
	families, err := m.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
		for _, metric := range f.GetMetric() {
			if matches(metric, label) {
				h := metric.GetHistogram()
				return h.GetSampleCount(), h.GetSampleSum()
			}
		}
	}
	t.Fatalf("histogram %s%v not found", name, label)
	return 0, 0
}

func matches(m *dto.Metric, label []string) bool {
	for i := 0; i+1 < len(label); i += 2 {
		found := false
		for _, lp := range m.GetLabel() {
			if lp.GetName() == label[i] && lp.GetValue() == label[i+1] {
				found = true
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// The hub's input channel is unbuffered, so the queue is measured from the
// sender's side. This drives one sender by hand: it must count as blocked
// while nobody receives, and the wait it reports must include that blocked
// time (a timestamp taken AFTER the send would report ~0).
func TestQueueMeasuresBlockedSendersAndTheirWait(t *testing.T) {
	m := obs.New()
	h := NewHub(crdt.NewDocument("server"))
	h.m = m // the hub goroutine is NOT running: the test plays the hub

	sent := make(chan struct{})
	go func() {
		h.submitInsert(insertRequest{})
		close(sent)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for testutil.ToFloat64(m.HubBlockedSenders) != 1 {
		if time.Now().After(deadline) {
			t.Fatal("a sender blocked on the hub is not counted")
		}
		time.Sleep(time.Millisecond)
	}

	const blockedFor = 50 * time.Millisecond
	time.Sleep(blockedFor)
	<-h.insertIn // the "hub" finally takes the op
	<-sent

	if got := testutil.ToFloat64(m.HubBlockedSenders); got != 0 {
		t.Fatalf("blocked senders = %v after the send completed, want 0", got)
	}
	count, sum := histogram(t, m, "weave_hub_queue_wait_seconds")
	if count != 1 || sum < blockedFor.Seconds() {
		t.Fatalf("queue wait: count=%d sum=%.3fs, want 1 sample of at least %v", count, sum, blockedFor)
	}
}

// A sender that gives up because the hub stopped is no longer blocked, and
// it did not wait for the hub to TAKE anything, so no wait is recorded.
func TestQueueSenderThatGivesUpIsNotCountedAsAWait(t *testing.T) {
	m := obs.New()
	h := NewHub(crdt.NewDocument("server"))
	h.m = m
	close(h.stopped)
	h.submitInsert(insertRequest{})
	if got := testutil.ToFloat64(m.HubBlockedSenders); got != 0 {
		t.Fatalf("blocked senders = %v, want 0", got)
	}
	if count, _ := histogram(t, m, "weave_hub_queue_wait_seconds"); count != 0 {
		t.Fatalf("queue wait samples = %d, want 0", count)
	}
}

// End to end through the real server: connection outcomes, ops, processing
// time and open documents move as clients connect and edit.
func TestServerRecordsConnectionsAndOps(t *testing.T) {
	m := obs.New()
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", NewServer(NewHubManager(10, WithMetrics(m))).ServeWS)
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	url := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws"

	// Not a WebSocket upgrade: counted as a bad request.
	resp, err := http.Get(ts.URL + "/ws?doc=x")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	a, siteA := dial(t, url, "doc")
	b, _ := dial(t, url, "doc")

	local := crdt.NewDocument(siteA)
	op, _ := local.LocalInsert(crdt.StartOfDocument(), 'x')
	sendInsert(t, a, op)
	if env := readEnv(t, b, 2*time.Second); env.Type != MsgInsertAck {
		t.Fatalf("b got %s, want the insert", env.Type)
	}
	bad, _ := local.LocalInsert(crdt.StartOfDocument(), 'y')
	bad.Value = 0xD800 // a lone UTF-16 surrogate is not a valid character: rejected
	sendInsert(t, a, bad)
	if env := readEnv(t, a, 2*time.Second); env.Type != MsgError {
		t.Fatalf("a got %s for an invalid character, want an error", env.Type)
	}

	checks := map[string]float64{
		"accepted":    testutil.ToFloat64(m.Connections.WithLabelValues("accepted")),
		"bad_request": testutil.ToFloat64(m.Connections.WithLabelValues("bad_request")),
		"applied":     testutil.ToFloat64(m.Ops.WithLabelValues("local", "insert", "applied")),
		"rejected":    testutil.ToFloat64(m.Ops.WithLabelValues("local", "insert", "rejected")),
		"open docs":   testutil.ToFloat64(m.OpenDocuments),
	}
	want := map[string]float64{"accepted": 2, "bad_request": 1, "applied": 1, "rejected": 1, "open docs": 1}
	for k, w := range want {
		if checks[k] != w {
			t.Errorf("%s = %v, want %v", k, checks[k], w)
		}
	}
	if n, _ := histogram(t, m, "weave_hub_processing_seconds", "kind", "insert"); n != 2 {
		t.Errorf("processing samples for inserts = %d, want 2", n)
	}
	if n, _ := histogram(t, m, "weave_hub_queue_wait_seconds"); n != 2 {
		t.Errorf("queue wait samples = %d, want 2 (one per op)", n)
	}
}
