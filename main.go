package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/jagapathi20/weave/bus"
	"github.com/jagapathi20/weave/ws"
)

// maxDocuments bounds memory: documents live in RAM until the process
// restarts (persistence and eviction arrive in a later stage).
const maxDocuments = 1000

func main() {
	var opts []ws.ManagerOption

	// REDIS_URL enables multi-instance mode (e.g. rediss://:password@host:port for TLS).
	// Without it the server runs exactly as before, as a single instance.
	if url := os.Getenv("REDIS_URL"); url != "" {
		ropts, err := redis.ParseURL(url)
		if err != nil {
			log.Fatalf("REDIS_URL: %v", err)
		}
		rdb := redis.NewClient(ropts)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err = rdb.Ping(ctx).Err()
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

	hubs := ws.NewHubManager(maxDocuments, opts...)
	server := ws.NewServer(hubs)

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", server.ServeWS)

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	addr := ":" + port
	log.Printf("listening on %s", addr)
	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Fatal(err)
	}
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