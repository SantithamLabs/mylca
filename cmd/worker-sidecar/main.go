// Command worker-sidecar serves the private Sprites sidecar service.
package main

import (
	"context"
	"log"
	"net/http"
	"time"

	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/connectors"
	"github.com/dkh/mylca/internal/lease"
)

func main() {
	cfg, err := config.LoadWorker()
	if err != nil {
		log.Fatal(err)
	}
	leases, err := lease.New(lease.Options{
		TTL:        cfg.LeaseTTL,
		RenewEvery: cfg.LeaseRenewEvery,
	})
	if err != nil {
		log.Fatal(err)
	}
	sc, err := newSidecar(sidecarOptions{
		Config:      cfg,
		Gateway:     connectors.Gateway{},
		Leases:      leases,
		Publisher:   githubPublisher{root: cfg.WorkspaceDir},
		Deliverer:   newCallbackDeliverer(cfg.CallbackURL, nil, nil, nil),
		Interrupter: newOpenHandsInterrupter(defaultAgentServerURL, nil),
	})
	if err != nil {
		log.Fatal(err)
	}
	if err := sc.Recover(context.Background()); err != nil {
		log.Fatal(err)
	}
	server := &http.Server{
		Addr:              ":8001",
		Handler:           sc.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
	}
	log.Fatal(server.ListenAndServe())
}
