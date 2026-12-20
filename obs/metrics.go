// Package obs holds Weave's metrics.
//
// Logs tell the story of ONE event; metrics tell the shape of MANY: "how long
// do edits wait for the hub, across every document, over the last 5 minutes?"
// is a metrics question. Metrics are aggregated in-process and scraped by
// Prometheus from /metrics (see Handler).
//
// Cardinality discipline: every label value comes from a fixed set declared
// here. No label ever carries a document id, user id or connection id, because
// each distinct label value creates a time series that lives until the process
// exits: per-connection labels grow without bound. Which client or document was
// involved is a question for the logs.
package obs

import (
	"crypto/subtle"
	"net/http"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Label values. Every series of every vector is created at zero in New, so the
// FIRST occurrence of an event is visible to increase()/rate(): a series that
// appears with value 1 looks to Prometheus like it was always 1.
var (
	OpKinds       = []string{"insert", "delete", "remote"}
	OpSources     = []string{"local", "remote"}
	OpTypes       = []string{"insert", "delete"}
	OpResults     = []string{"applied", "rejected"}
	DropReasons   = []string{"slow_client", "slow_joiner"}
	ReplErrors    = []string{"publish_queue_full", "publish_failed", "bad_remote_message"}
	FlushResults  = []string{"ok", "error"}
	ConnOutcomes  = []string{"accepted", "redirected", "unauthorized", "not_found", "bad_request", "unavailable", "at_capacity", "draining", "internal_error"}
	CloseReasons  = []string{"access_revoked", "token_expired", "identity_mismatch"}
	RecheckResult = []string{"unchanged", "changed", "revoked", "error"}
)

// Metrics is one instance's set of metrics, registered on its own registry
// (not Prometheus's global one, so tests can each have a fresh set).
type Metrics struct {
	Registry *prometheus.Registry

	// Hub health. The hub's input channels are UNBUFFERED, so len(ch) is
	// always 0 and says nothing; instead the queue is measured from the
	// sender's side: how many senders are blocked right now, and how long
	// each one waited before the hub took its op.
	HubBlockedSenders prometheus.Gauge
	HubQueueWait      prometheus.Histogram
	HubProcessing     *prometheus.HistogramVec // {kind}
	Drops             *prometheus.CounterVec   // {reason}: clients dropped because they could not keep up
	Ops               *prometheus.CounterVec   // {source, type, result}
	ReplicationErrors *prometheus.CounterVec   // {kind}: ops that may not have reached other instances
	Flushes           *prometheus.CounterVec   // {result}
	OpenDocuments     prometheus.Gauge

	// Connections.
	Connections    *prometheus.CounterVec // {outcome}: result of each /ws request
	ForcedCloses   *prometheus.CounterVec // {reason}: open connections the server closed
	AccessRechecks *prometheus.CounterVec // {result}: permission re-checks of open connections

	// Authentication. Label values are auth.EventNames; obs does not import
	// auth, so the caller zeroes them with ZeroLabels.
	AuthEvents *prometheus.CounterVec // {event}
}

// Buckets from 10µs to ~2.6s, each 4x the previous: an op normally waits
// microseconds, and an overloaded hub shows up as seconds.
var latencyBuckets = prometheus.ExponentialBuckets(10e-6, 4, 10)

// New creates the metrics, registers them (plus Go runtime and process
// metrics) on a fresh registry, and creates every labelled series at zero.
func New() *Metrics {
	m := &Metrics{
		Registry: prometheus.NewRegistry(),
		HubBlockedSenders: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "weave_hub_blocked_senders",
			Help: "Senders (client read loops) currently blocked handing an op to a document hub, all hubs together.",
		}),
		HubQueueWait: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "weave_hub_queue_wait_seconds",
			Help:    "Time from a client op being ready to the hub accepting it, including time blocked.",
			Buckets: latencyBuckets,
		}),
		HubProcessing: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "weave_hub_processing_seconds",
			Help:    "Time the hub goroutine spends applying and fanning out one op.",
			Buckets: latencyBuckets,
		}, []string{"kind"}),
		Drops: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "weave_hub_dropped_clients_total",
			Help: "Clients disconnected because their outbound buffer was full (slow_client) or they fell too far behind while joining (slow_joiner).",
		}, []string{"reason"}),
		Ops: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "weave_ops_total",
			Help: "Edit operations handled by hubs, by origin (local client or another instance) and result.",
		}, []string{"source", "type", "result"}),
		ReplicationErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "weave_replication_errors_total",
			Help: "Ops that may not have reached other instances (publish side) or could not be read from them.",
		}, []string{"kind"}),
		Flushes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "weave_snapshot_flushes_total",
			Help: "Snapshot writes to durable storage, by result.",
		}, []string{"result"}),
		OpenDocuments: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "weave_open_documents",
			Help: "Documents this instance is serving (live hubs).",
		}),
		Connections: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "weave_ws_connections_total",
			Help: "WebSocket connection attempts, by outcome.",
		}, []string{"outcome"}),
		ForcedCloses: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "weave_ws_forced_closes_total",
			Help: "Open connections closed by the server, by reason.",
		}, []string{"reason"}),
		AccessRechecks: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "weave_access_rechecks_total",
			Help: "Permission re-checks of open connections, by result.",
		}, []string{"result"}),
		AuthEvents: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "weave_auth_events_total",
			Help: "Authentication outcomes (logins, refreshes incl. reuse detection, tickets), by event.",
		}, []string{"event"}),
	}

	m.Registry.MustRegister(
		m.HubBlockedSenders, m.HubQueueWait, m.HubProcessing, m.Drops, m.Ops,
		m.ReplicationErrors, m.Flushes, m.OpenDocuments,
		m.Connections, m.ForcedCloses, m.AccessRechecks, m.AuthEvents,
		collectors.NewGoCollector(),                                       // goroutines, GC pauses, heap
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}), // CPU, memory, open fds
	)

	for _, k := range OpKinds {
		m.HubProcessing.WithLabelValues(k)
	}
	for _, s := range OpSources {
		for _, t := range OpTypes {
			for _, r := range OpResults {
				m.Ops.WithLabelValues(s, t, r)
			}
		}
	}
	zero(m.Drops, DropReasons)
	zero(m.ReplicationErrors, ReplErrors)
	zero(m.Flushes, FlushResults)
	zero(m.Connections, ConnOutcomes)
	zero(m.ForcedCloses, CloseReasons)
	zero(m.AccessRechecks, RecheckResult)
	return m
}

// ZeroLabels creates v's series for values at 0 (for label sets defined
// outside this package, such as auth.EventNames).
func ZeroLabels(v *prometheus.CounterVec, values []string) { zero(v, values) }

func zero(v *prometheus.CounterVec, values []string) {
	for _, x := range values {
		v.WithLabelValues(x)
	}
}

// Handler serves the metrics. If token is non-empty, requests must carry
// "Authorization: Bearer <token>" (compared in constant time, so response
// timing does not leak how much of a guess was right). An empty token serves
// everyone: use that only on a listener that is not publicly reachable.
func (m *Metrics) Handler(token string) http.Handler {
	h := promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})
	if token == "" {
		return h
	}
	want := []byte(token)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || subtle.ConstantTimeCompare([]byte(got), want) != 1 {
			w.Header().Set("WWW-Authenticate", `Bearer realm="metrics"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		h.ServeHTTP(w, r)
	})
}
