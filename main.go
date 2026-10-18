package main

import (
	"log"
	"net/http"

	"github.com/jagapathi20/weave/ws"
)

// maxDocuments bounds memory: documents live in RAM until the process
// restarts (persistence and eviction arrive in a later stage).
const maxDocuments = 1000

func main() {
	hubs := ws.NewHubManager(maxDocuments)
	server := ws.NewServer(hubs)

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", server.ServeWS)

	addr := ":8080"
	log.Printf("listening on %s", addr)
	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Fatal(err)
	}
}
