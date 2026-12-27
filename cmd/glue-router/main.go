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

	schedulerWake := make(chan struct{}, 1)
	server := &http.Server{
		Addr:              ":8080",
		Handler:           newPublicHandler(cfg, state.RecordDelivery, schedulerWake, log.Default()),
		ReadHeaderTimeout: 5 * time.Second,
	}
	return server.ListenAndServe()
}
