package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/jagapathi20/weave/auth"
	"github.com/jagapathi20/weave/bus"
	"github.com/jagapathi20/weave/docs"
	"github.com/jagapathi20/weave/meta"
	"github.com/jagapathi20/weave/obs"
	"github.com/jagapathi20/weave/ownership"
	"github.com/jagapathi20/weave/perms"
	"github.com/jagapathi20/weave/store"
	"github.com/jagapathi20/weave/ws"
)

// maxDocuments bounds memory: documents live in RAM until the process stops
// (idle-document eviction is a later stage).
const maxDocuments = 1000

const (
	defaultFlushInterval = 10 * time.Second
	defaultOwnerTTL      = 10 * time.Second
	defaultOwnerRenew    = 3 * time.Second
	defaultIdleTimeout   = 60 * time.Second

	// defaultShutdownDrain must exceed the time the load balancer needs to
	// notice a failing health check. HAProxy in deploy/ checks every 1s and
	// marks a server down after 2 failures, so about 2-3s; 5s leaves margin.
	defaultShutdownDrain = 5 * time.Second
	// shutdownTimeout bounds the flush-and-close phase after the drain. The
	// platform's grace period (time between SIGTERM and SIGKILL) must exceed
	// SHUTDOWN_DRAIN + shutdownTimeout, or documents can be killed mid-flush.
	shutdownTimeout = 20 * time.Second
)

func main() {
	// Two contexts, because "a stop was requested" and "background work must
	// end" happen at different times:
	//   ctx    is cancelled on Ctrl-C or SIGTERM (what hosting platforms send
	//          before a restart or deploy). It aborts slow STARTUP steps.
	//   runCtx is cancelled only at the very end of shutdown. Workers that
	//          serve open connections (the permission router, token cleanup)
	//          use it, so a revocation still reaches a connection that stays
	//          open during the drain.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	runCtx, stopWorkers := context.WithCancel(context.Background())
	defer stopWorkers()
	drainFor := envDurationAllowZero("SHUTDOWN_DRAIN", defaultShutdownDrain)

	metrics := obs.New()
	opts := []ws.ManagerOption{ws.WithMetrics(metrics)}
	var rdb *redis.Client
	var owners *ownership.Registry

	// REDIS_URL enables multi-instance mode and the snapshot cache
	// (e.g. rediss://:password@host:port for TLS).
	if url := os.Getenv("REDIS_URL"); url != "" {
		ropts, err := redis.ParseURL(url)
		if err != nil {
			log.Fatalf("REDIS_URL: %v", err)
		}
		rdb = redis.NewClient(ropts)

		pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err = rdb.Ping(pctx).Err()
		cancel()
		if err != nil {
			log.Fatalf("redis unreachable: %v", err)
		}

		// INSTANCE_ID names this process. Random by default; set it when a
		// load balancer must recognise instances by name (the redirect cookie
		// carries this value).
		instanceID := os.Getenv("INSTANCE_ID")
		if instanceID == "" {
			instanceID = newInstanceID()
		}
		log.Printf("multi-instance mode: instance %s", instanceID)

		if os.Getenv("PUBSUB") != "off" {
			opts = append(opts, ws.WithBus(bus.NewRedisBus(rdb, instanceID)))
		} else {
			log.Printf("PUBSUB=off: ops are not published between instances")
		}

		// Document ownership: exactly one instance serves each document;
		// the others tell clients where to go. OWNERSHIP=off disables it.
		if os.Getenv("OWNERSHIP") != "off" {
			ttl := envDuration("OWNER_TTL", defaultOwnerTTL)
			renew := envDuration("OWNER_RENEW", defaultOwnerRenew)
			if ttl <= 2*renew {
				log.Fatalf("OWNER_TTL (%v) must be more than twice OWNER_RENEW (%v), or one slow heartbeat loses every document", ttl, renew)
			}
			owners = ownership.New(ownership.NewRedisKV(rdb),
				ownership.Info{ID: instanceID, URL: os.Getenv("PUBLIC_URL")},
				ownership.Options{TTL: ttl, RenewEvery: renew})
			opts = append(opts, ws.WithOwnership(owners), ws.WithIdleTimeout(envDuration("IDLE_TIMEOUT", defaultIdleTimeout)))
			log.Printf("document ownership enabled (lease %v, renewed every %v, idle documents released after %v)",
				ttl, renew, envDuration("IDLE_TIMEOUT", defaultIdleTimeout))
		}
	} else {
		log.Printf("REDIS_URL not set: single-instance mode")
	}

	// DATABASE_URL enables the metadata database (Postgres): owners,
	// collaborators, settings, timestamps. The schema is created/updated here.
	var metaStore *meta.Store
	if url := os.Getenv("DATABASE_URL"); url != "" {
		mctx, cancel := context.WithTimeout(ctx, 60*time.Second)
		ms, err := meta.Open(mctx, url)
		if err != nil {
			log.Fatalf("metadata database: %v", err)
		}
		if err := ms.Migrate(mctx); err != nil {
			log.Fatalf("metadata database: %v", err)
		}
		cancel()
		metaStore = ms
		log.Printf("metadata database connected, schema up to date")
	} else {
		log.Printf("DATABASE_URL not set: no metadata database")
	}

	// R2_* enable persistence: documents survive restarts.
	if st := newSnapshotStore(rdb); st != nil {
		interval := flushInterval()
		log.Printf("persistence enabled: flushing changed documents every %v", interval)

		var snapshots ws.SnapshotStore = st
		if metaStore != nil {
			// After every durable flush, record "content saved at" in Postgres.
			snapshots = ws.WithAfterSave(snapshots, metaStore.TouchContentSaved)
		}
		opts = append(opts, ws.WithPersistence(snapshots, interval))
	} else {
		log.Printf("R2_* not set: documents live in memory only and are lost on restart")
	}

	if owners != nil && os.Getenv("R2_ENDPOINT") == "" {
		log.Printf("WARNING: ownership is on but persistence is off: a document is lost when its instance stops or fails over, and idle documents are never released")
	}

	hubs := ws.NewHubManager(maxDocuments, opts...)

	mux := http.NewServeMux()
	var serverOpts []ws.ServerOption

	// JWT_SECRET turns authentication on. Without it the server is open: every
	// valid document id can be opened by anyone (the behaviour before Stage 11).
	if secret := os.Getenv("JWT_SECRET"); secret != "" {
		if metaStore == nil {
			log.Fatalf("JWT_SECRET is set but DATABASE_URL is not: accounts need the database")
		}
		svc, limiter := newAuthService(secret, metaStore, rdb)
		origins := splitList(os.Getenv("CORS_ORIGINS"))

		// Authorization: permission changes travel as events (Redis pub/sub
		// between instances, in-process without Redis) to ONE router per
		// instance, which wakes exactly the open connections they concern.
		var notifier perms.Notifier = perms.NewMemoryNotifier()
		if rdb != nil {
			notifier = perms.NewRedisNotifier(rdb)
		}
		router := perms.NewRouter()
		go router.Serve(runCtx, notifier, log.Printf)

		serverOpts = append(serverOpts, ws.WithAuth(svc), ws.WithAllowedOrigins(origins), ws.WithAuthorizer(metaStore, router))
		mux.Handle("/auth/", auth.NewHandler(svc, auth.HTTPConfig{
			AllowedOrigins: origins,
			TrustProxyHops: envInt("TRUST_PROXY_HOPS", 0),
		}))
		api := auth.CORS(origins, docs.NewHandler(docs.Config{Store: metaStore, Verifier: svc, Notifier: notifier, Limiter: limiter}))
		mux.Handle("/docs", api)
		mux.Handle("/docs/", api)
		log.Printf("authorization enabled: documents must be created through POST /docs (ids are server-generated)")
		go svc.RunCleanup(runCtx, time.Hour) // stops at the end of shutdown
		if len(origins) == 0 {
			log.Printf("CORS_ORIGINS not set: browsers on OTHER origins cannot call /auth/* (set it to your frontend's origin)")
		}
		log.Printf("authentication enabled (guest login: %v)", os.Getenv("ALLOW_GUEST") == "on")
	} else {
		log.Printf("WARNING: JWT_SECRET not set: authentication is OFF, anyone can open any document")
	}

	server := ws.NewServer(hubs, serverOpts...)
	mux.HandleFunc("/ws", server.ServeWS)

	// Load-balancer health check. Shallow on purpose (see health.go): it says
	// "send me new connections", not "Redis and Postgres are up".
	var draining atomic.Bool
	mux.HandleFunc("GET /healthz", healthHandler(&draining))

	// Metrics. Prometheus scrapes them; they must not be public, because they
	// reveal traffic and internals. Two ways to expose them, usable together:
	//   METRICS_TOKEN  /metrics on the public port, requiring a bearer token
	//                  (what a single-port host such as Render needs);
	//   METRICS_ADDR   a separate listener (e.g. 127.0.0.1:9090 or a private
	//                  network address) that serves them WITHOUT a token.
	// With neither set, metrics are collected but not served.
	var metricsSrv *http.Server
	if token := os.Getenv("METRICS_TOKEN"); token != "" {
		mux.Handle("GET /metrics", metrics.Handler(token))
		log.Printf("metrics: /metrics on the public port (bearer token required)")
	}
	if addr := os.Getenv("METRICS_ADDR"); addr != "" {
		mm := http.NewServeMux()
		mm.Handle("GET /metrics", metrics.Handler(""))
		metricsSrv = &http.Server{Addr: addr, Handler: mm}
		go func() {
			log.Printf("metrics: listening on %s", addr)
			if err := metricsSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				log.Fatalf("metrics listener: %v", err)
			}
		}()
	}

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	srv := &http.Server{Addr: ":" + port, Handler: mux}

	go func() {
		log.Printf("listening on %s", srv.Addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()

	<-ctx.Done()
	stop() // from here on we watch for signals ourselves (see waitForDrain)

	// 1. Drain: fail the health check so the balancer stops sending NEW
	//    connections here, and stop taking on new documents. Open documents
	//    keep working: their clients are not disturbed yet.
	draining.Store(true)
	hubs.Drain()
	log.Printf("draining for %v: /healthz now answers 503 (press Ctrl-C again to skip the wait)", drainFor)
	waitForDrain(drainFor)

	// 2. Stop: close the listener, then flush every document and close its
	//    clients with 1001 so they reconnect to another instance. Hubs release
	//    their ownership leases only AFTER their final flush, so the instance
	//    that takes a document over loads the latest snapshot.
	log.Printf("shutting down: flushing documents")
	sctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	srv.Shutdown(sctx) // stop accepting new connections (open WebSockets are not tracked by it)
	if err := hubs.Shutdown(sctx); err != nil {
		log.Printf("shutdown: some documents may not have been flushed: %v", err)
	}
	// Hubs release their ownership as they stop; this releases anything left and stops the heartbeat.
	if owners != nil {
		owners.Close(sctx)
	}
	// 3. Background workers last: until the hubs stopped, they were still
	//    serving open connections.
	stopWorkers()
	if metricsSrv != nil {
		metricsSrv.Shutdown(sctx) // after the hubs, so the final flushes are still scrapeable until now
	}
	// Close the database pool only AFTER the hubs have stopped: their final
	// flushes still call the after-save hook, which needs it.
	if metaStore != nil {
		metaStore.Close()
	}
	log.Printf("bye")
}

// waitForDrain waits d, or less if a second Ctrl-C/SIGTERM arrives. A second
// signal SKIPS THE WAIT; it does not kill the process, because the flush that
// follows is what keeps the documents' last edits. (Use SIGKILL to really kill.)
func waitForDrain(d time.Duration) {
	if d <= 0 {
		return
	}
	again := make(chan os.Signal, 1)
	signal.Notify(again, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(again)
	select {
	case <-time.After(d):
	case <-again:
		log.Printf("second signal: skipping the rest of the drain")
	}
}

// newAuthService builds the auth service from the environment. A bad value is
// fatal: silently falling back to weaker settings would be worse than not starting.
func newAuthService(secret string, db *meta.Store, rdb *redis.Client) (*auth.Service, auth.Limiter) {
	key, err := auth.NewKey(secret)
	if err != nil {
		log.Fatalf("JWT_SECRET: %v", err)
	}
	keys := []auth.Key{key}
	// During key rotation: put the NEW secret in JWT_SECRET and the old one
	// here. New tokens use the new key; tokens signed by the old one still
	// verify until they expire (<= ACCESS_TTL), then remove this variable.
	if prev := os.Getenv("JWT_SECRET_PREVIOUS"); prev != "" {
		pk, err := auth.NewKey(prev)
		if err != nil {
			log.Fatalf("JWT_SECRET_PREVIOUS: %v", err)
		}
		keys = append(keys, pk)
	}

	// Tickets and rate-limit counters must be SHARED between instances: the
	// request that mints a ticket and the upgrade that redeems it can land on
	// different instances.
	var tickets auth.TicketStore
	var limits auth.Limiter
	if rdb != nil {
		tickets, limits = auth.NewRedisTicketStore(rdb), auth.NewRedisLimiter(rdb)
	} else {
		log.Printf("WARNING: no REDIS_URL: WebSocket tickets and login rate limits are per-process (fine for ONE instance only)")
		tickets, limits = auth.NewMemoryTicketStore(nil), auth.NewMemoryLimiter(nil)
	}

	svc, err := auth.NewService(db, tickets, limits, auth.Config{
		Keys:       keys,
		AccessTTL:  envDuration("ACCESS_TTL", auth.DefaultAccessTTL),
		RefreshTTL: envDuration("REFRESH_TTL", auth.DefaultRefreshTTL),
		GuestTTL:   envDuration("GUEST_TTL", auth.DefaultGuestTTL),
		AllowGuest: os.Getenv("ALLOW_GUEST") == "on",
		Hasher:     auth.NewHasher(envInt("HASH_CONCURRENCY", 0)),
	})
	if err != nil {
		log.Fatalf("auth: %v", err)
	}
	return svc, limits
}

// envInt reads a non-negative integer from the environment.
func envInt(name string, def int) int {
	v := os.Getenv(name)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 {
		log.Fatalf("%s %q: want a non-negative integer", name, v)
	}
	return n
}

// splitList splits "a, b,c" into trimmed non-empty items.
func splitList(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// newSnapshotStore returns the R2-backed store, or nil if persistence is not
// configured. A PARTIAL configuration is a fatal error, not a silent fallback:
// running without persistence by accident loses data.
func newSnapshotStore(rdb *redis.Client) *store.Store {
	endpoint := os.Getenv("R2_ENDPOINT") // https://<account-id>.r2.cloudflarestorage.com
	bucket := os.Getenv("R2_BUCKET")
	keyID := os.Getenv("R2_ACCESS_KEY_ID")
	secret := os.Getenv("R2_SECRET_ACCESS_KEY")

	if endpoint == "" && bucket == "" && keyID == "" && secret == "" {
		return nil
	}
	var missing []string
	for name, v := range map[string]string{
		"R2_ENDPOINT": endpoint, "R2_BUCKET": bucket,
		"R2_ACCESS_KEY_ID": keyID, "R2_SECRET_ACCESS_KEY": secret,
	} {
		if v == "" {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		log.Fatalf("incomplete persistence configuration, missing: %s", strings.Join(missing, ", "))
	}

	blob := store.NewS3Blob(store.NewR2Client(endpoint, keyID, secret), bucket)
	var cache store.Cache // nil interface when there is no Redis: cache is skipped
	if rdb != nil {
		cache = store.NewRedisCache(rdb)
	}
	return store.New(blob, cache)
}

func flushInterval() time.Duration { return envDuration("FLUSH_INTERVAL", defaultFlushInterval) }

// envDurationAllowZero is envDuration that also accepts "0" (for example
// SHUTDOWN_DRAIN=0 in local development, where no load balancer is watching).
func envDurationAllowZero(name string, def time.Duration) time.Duration {
	if v := os.Getenv(name); v == "0" || v == "0s" {
		return 0
	}
	return envDuration(name, def)
}

// envDuration reads a positive duration such as "10s" from the environment.
func envDuration(name string, def time.Duration) time.Duration {
	v := os.Getenv(name)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		log.Fatalf("%s %q: want a positive duration such as 10s", name, v)
	}
	return d
}

// newInstanceID identifies this process on the bus so it can ignore its own
// published messages. Random, so two instances can never share one.
func newInstanceID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		log.Fatalf("instance id: %v", err)
	}
	return "inst-" + hex.EncodeToString(b[:])
}
