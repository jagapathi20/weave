package main

import (
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestHealthHandlerReportsDraining(t *testing.T) {
	var draining atomic.Bool
	h := healthHandler(&draining)

	rec := httptest.NewRecorder()
	h(rec, httptest.NewRequest("GET", "/healthz", nil))
	if rec.Code != 200 || rec.Body.String() != "ok\n" || rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("healthy: %d %q", rec.Code, rec.Body.String())
	}

	draining.Store(true)
	rec = httptest.NewRecorder()
	h(rec, httptest.NewRequest("GET", "/healthz", nil))
	if rec.Code != 503 {
		t.Fatalf("draining: %d, want 503 so the balancer stops sending new connections", rec.Code)
	}

	draining.Store(false) // and it recovers (e.g. a test or a cancelled shutdown)
	rec = httptest.NewRecorder()
	h(rec, httptest.NewRequest("GET", "/healthz", nil))
	if rec.Code != 200 {
		t.Fatalf("after recovery: %d", rec.Code)
	}
}
