package obs

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func scrape(t *testing.T, h http.Handler, authz string) (int, string) {
	t.Helper()
	req := httptest.NewRequest("GET", "/metrics", nil)
	if authz != "" {
		req.Header.Set("Authorization", authz)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	body, _ := io.ReadAll(rec.Body)
	return rec.Code, string(body)
}

func TestHandlerRequiresTheBearerToken(t *testing.T) {
	h := New().Handler("s3cret")
	for name, authz := range map[string]string{
		"no header":    "",
		"wrong token":  "Bearer nope",
		"wrong scheme": "Basic s3cret",
		"prefix only":  "Bearer s3cre",
	} {
		if code, _ := scrape(t, h, authz); code != http.StatusUnauthorized {
			t.Errorf("%s: status %d, want 401", name, code)
		}
	}
	if code, body := scrape(t, h, "Bearer s3cret"); code != http.StatusOK || !strings.Contains(body, "weave_open_documents") {
		t.Fatalf("right token: status %d, body has weave metrics: %v", code, strings.Contains(body, "weave_open_documents"))
	}
}

// Every labelled series must exist at 0 before its first event, or
// increase() misses that first event (see the package comment).
func TestEveryLabelledSeriesStartsAtZero(t *testing.T) {
	_, body := scrape(t, New().Handler(""), "")
	want := []string{
		`weave_hub_dropped_clients_total{reason="slow_client"} 0`,
		`weave_hub_dropped_clients_total{reason="slow_joiner"} 0`,
		`weave_replication_errors_total{kind="publish_queue_full"} 0`,
		`weave_snapshot_flushes_total{result="error"} 0`,
		`weave_ws_connections_total{outcome="redirected"} 0`,
		`weave_ws_forced_closes_total{reason="access_revoked"} 0`,
		`weave_access_rechecks_total{result="revoked"} 0`,
		`weave_ops_total{result="rejected",source="remote",type="delete"} 0`,
		`weave_hub_processing_seconds_count{kind="remote"} 0`,
		`go_goroutines `, // runtime collector registered
	}
	for _, w := range want {
		if !strings.Contains(body, w) {
			t.Errorf("scrape is missing %q", w)
		}
	}
}

// Registries are per instance, so two Metrics in one process do not collide
// (Prometheus's global registry would panic on the second registration).
func TestTwoInstancesDoNotCollide(t *testing.T) {
	a, b := New(), New()
	a.OpenDocuments.Inc()
	_, body := scrape(t, b.Handler(""), "")
	if !strings.Contains(body, "weave_open_documents 0") {
		t.Fatal("metrics of one instance leaked into another")
	}
}
