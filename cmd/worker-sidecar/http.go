package main

import (
	"encoding/json"
	"io"
	"net/http"
	"time"

	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/connectors"
	"github.com/dkh/mylca/internal/github"
)

const turnsPath = "/internal/v1/turns"

// Only normalized metadata crosses the service boundary. In particular,
// Connector selection comes from the Worker template, never the caller.
type dispatch struct {
	TurnID     string       `json:"turn_id"`
	Mode       string       `json:"mode"`
	Model      string       `json:"model"`
	Event      github.Event `json:"event"`
	DeadlineAt time.Time    `json:"deadline_at"`
}

func newHandler(cfg config.Worker, gateway connectors.Gateway) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})

	// These lookups are local even when discovery is down. Until durable
	// acceptance is implemented there are no turns to retrieve or change.
	unknownTurn := func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "turn not found", http.StatusNotFound)
	}
	mux.HandleFunc("GET "+turnsPath+"/{turn_id}/result", unknownTurn)
	mux.HandleFunc("DELETE "+turnsPath+"/{turn_id}", unknownTurn)
	mux.HandleFunc("POST "+turnsPath+"/{turn_id}/cancel", unknownTurn)

	mux.HandleFunc("POST "+turnsPath, func(w http.ResponseWriter, r *http.Request) {
		var turn dispatch
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
		dec.DisallowUnknownFields()
		if dec.Decode(&turn) != nil || dec.Decode(new(any)) != io.EOF {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var needsGit bool
		switch turn.Mode {
		case "CODE", "REVIEW", "REPLY":
			needsGit = true
		case "NOTICE": // API only.
		default:
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if _, err := github.ConnectWorker(r.Context(), gateway, cfg, needsGit); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		// E04-03 must persist the dispatch and acquire a lease before a 202.
		w.WriteHeader(http.StatusNotImplemented)
	})

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery != "" || r.URL.ForceQuery || r.URL.User != nil ||
			len(r.Header.Values("Authorization")) > 0 ||
			len(r.Header.Values("Proxy-Authorization")) > 0 ||
			len(r.Header.Values("Cookie")) > 0 ||
			(r.ContentLength != 0 && (r.Method != http.MethodPost || r.URL.Path != turnsPath)) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mux.ServeHTTP(w, r)
	})
}
