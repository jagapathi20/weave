package main

import (
	"net/http"
	"sync/atomic"
)

// healthHandler answers the load balancer's health check.
//
// It is deliberately SHALLOW: it reports whether this process is willing to
// take new connections, nothing more. A health check that also probed Redis or
// Postgres would take EVERY instance out of rotation during a dependency
// outage, turning a partial degradation into a total one, while the instances
// can still serve documents that are already open.
//
// Once draining is set (SIGTERM received) it answers 503, so the balancer stops
// sending NEW connections here before the instance starts closing the old ones.
func healthHandler(draining *atomic.Bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if draining.Load() {
			http.Error(w, "draining", http.StatusServiceUnavailable)
			return
		}
		w.Write([]byte("ok\n"))
	}
}
