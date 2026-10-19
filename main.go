package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/jagapathi20/weave/bus"
	"github.com/jagapathi20/weave/meta"
	"github.com/jagapathi20/weave/store"
	"github.com/jagapathi20/weave/ws"
)

// maxDocuments bounds memory: documents live in RAM until the process stops
// (idle-document eviction is a later stage).
const maxDocuments = 1000

const defaultFlushInterval = 10 * time.Second

func main() {
	// Cancelled on Ctrl-C or SIGTERM (what hosting platforms send before a
	// restart or deploy). We then flush every document before exiting.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var opts []ws.ManagerOption
	var rdb *redis.Client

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

		instanceID := newInstanceID()
		log.Printf("multi-instance mode: instance %s", instanceID)
		opts = append(opts, ws.WithBus(bus.NewRedisBus(rdb, instanceID)))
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

	hubs := ws.NewHubManager(maxDocuments, opts...)
	server := ws.NewServer(hubs)

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", server.ServeWS)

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
	log.Printf("shutting down: flushing documents")

	sctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	srv.Shutdown(sctx) // stop accepting new connections (open WebSockets are not tracked by it)
	if err := hubs.Shutdown(sctx); err != nil {
		log.Printf("shutdown: some documents may not have been flushed: %v", err)
	}
	// Close the database pool only AFTER the hubs have stopped: their final
	// flushes still call the after-save hook, which needs it.
	if metaStore != nil {
		metaStore.Close()
	}
	log.Printf("bye")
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

func flushInterval() time.Duration {
	v := os.Getenv("FLUSH_INTERVAL")
	if v == "" {
		return defaultFlushInterval
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		log.Fatalf("FLUSH_INTERVAL %q: want a positive duration such as 10s", v)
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