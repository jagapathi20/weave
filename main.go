package main

import (
	"log"
	"net/http"

	"github.com/jagapathi20/weave/crdt"
	"github.com/jagapathi20/weave/ws"
)

func main() {
	doc := crdt.NewDocument("server")
	hub := ws.NewHub(doc)
	go hub.Run()

	server := ws.NewServer(hub)

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", server.ServeWS)

	addr := ":8080"
	log.Printf("listening on %s", addr)
	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Fatal(err)
	}
}
