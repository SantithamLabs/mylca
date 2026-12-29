// Command worker-sidecar serves the private Sprites sidecar service.
package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/connectors"
	"github.com/dkh/mylca/internal/lease"
	"github.com/dkh/mylca/internal/openhands"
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
	path := os.Getenv("MYLCA_MODELS")
	if path == "" {
		path = "deploy/models.yaml"
	}
	catalog, err := config.LoadCatalog(path)
	if err != nil {
		log.Fatal(err)
	}
	gateway := connectors.Gateway{}
	runtime := openhands.NewServer(openhands.New(cfg.WorkspaceDir))
	promptDir := os.Getenv("MYLCA_PROMPTS")
	if promptDir == "" {
		promptDir = "deploy/prompts"
	}
	agent := &workerAgent{server: runtime, catalog: catalog, gateway: gateway, root: cfg.WorkspaceDir, promptDir: promptDir}
	sc, err := newSidecar(sidecarOptions{
		Config:      cfg,
		Gateway:     gateway,
		Agent:       agent,
		AgentServer: runtime,
		Processes:   runtime,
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
	// Start the same managed loopback process used by turns and recovery.
	if _, err := runtime.Ensure(context.Background()); err != nil {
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
