package main

import (
	"context"
	"log"
	"net/http"
	"time"

	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/store"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	state, err := store.Open(context.Background(), cfg.StateDBPath)
	if err != nil {
		return err
	}
	defer state.Close()

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	server := &http.Server{
		Addr:              ":8080",
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	return server.ListenAndServe()
}
