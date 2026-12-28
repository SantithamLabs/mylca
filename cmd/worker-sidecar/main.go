// Command worker-sidecar serves the private Sprites sidecar service.
package main

import (
	"log"
	"net/http"
	"time"

	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/connectors"
)

func main() {
	cfg, err := config.LoadWorker()
	if err != nil {
		log.Fatal(err)
	}
	server := &http.Server{
		Addr:              ":8001",
		Handler:           newHandler(cfg, connectors.Gateway{}),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
	}
	log.Fatal(server.ListenAndServe())
}
