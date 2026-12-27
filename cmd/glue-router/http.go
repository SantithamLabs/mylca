package main

import (
	"context"
	"errors"
	"io"
	"log"
	"net/http"
	"time"

	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/github"
)

// Match the payload limit used by go-github while preserving the exact signed bytes.
const maxWebhookBytes = 25 << 20

type recordDeliveryFunc func(context.Context, github.Event, time.Time) (bool, error)

func newPublicHandler(cfg config.Config, record recordDeliveryFunc, wake chan<- struct{}, logger *log.Logger) http.Handler {
	filter := github.NewWebhookFilter(cfg)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /webhooks/github", func(w http.ResponseWriter, r *http.Request) {
		receivedAt := time.Now()
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxWebhookBytes))
		if err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				w.WriteHeader(http.StatusRequestEntityTooLarge)
			} else {
				w.WriteHeader(http.StatusBadRequest)
			}
			return
		}

		event, decision := filter.Normalize(r.Header, body)
		switch decision {
		case github.InvalidSignature:
			w.WriteHeader(http.StatusUnauthorized)
			return
		case github.Ignored:
			w.WriteHeader(http.StatusOK)
			return
		case github.Accepted:
			// Only authenticated, normalized events reach the inbox.
		default:
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		inserted, err := record(r.Context(), event, receivedAt)
		if err != nil {
			logger.Printf("GitHub inbox write failed: delivery_id=%q repo_id=%d event=%s.%s",
				event.DeliveryID, event.RepoID, event.EventType, event.Action)
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if !inserted {
			w.WriteHeader(http.StatusOK)
			return
		}

		// The scheduler drains the durable inbox, so one pending wake is sufficient.
		select {
		case wake <- struct{}{}:
		default:
		}
		w.WriteHeader(http.StatusAccepted)
	})
	return mux
}
