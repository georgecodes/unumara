// Command chatroom is a simple HTTP chatroom backed by sqlite.
package main

import (
	"flag"
	"log"
	"net/http"
	"time"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8080", "address to listen on")
	dbPath := flag.String("db", "chatroom.db", "path to the sqlite database file")
	ttl := flag.Duration("user-ttl", 2*time.Minute, "inactivity after which a username is released")
	flag.Parse()

	log.SetFlags(log.LstdFlags | log.Lmicroseconds)

	store, err := OpenStore(*dbPath)
	if err != nil {
		log.Fatalf("open store: %v", err)
	}
	defer store.Close()

	srv := NewServer(store, *ttl)
	log.Printf("chatroom listening on http://%s (db=%s, user-ttl=%s)", *addr, *dbPath, *ttl)
	if err := http.ListenAndServe(*addr, srv); err != nil {
		log.Fatal(err)
	}
}
