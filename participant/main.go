package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
)

func main() {
	// Command-line flags — same pattern you used in LogStream.
	addr    := flag.String("addr", ":8081", "address to listen on")
	walPath := flag.String("wal", "participant.wal", "path to WAL file")
	flag.Parse()

	store := NewStore()

	wal, err := OpenWAL(*walPath)
	if err != nil {
		log.Fatalf("failed to open WAL: %v", err)
	}

	p, err := NewParticipant(store, wal)
	if err != nil {
		log.Fatalf("failed to load participant state: %v", err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/prepare", p.HandlePrepare)
	mux.HandleFunc("/commit",  p.HandleCommit)
	mux.HandleFunc("/abort",   p.HandleAbort)

	fmt.Printf("participant listening on %s\n", *addr)
	log.Fatal(http.ListenAndServe(*addr, mux))
}
