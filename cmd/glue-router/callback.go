package main

import (
	"log"
	"net/http"

	"github.com/dkh/mylca/internal/sidecar"
)

const internalTurnsPath = "/internal/v1/turns"

// newCallbackHandler serves the private Worker callback listener on port 8081.
// POST /internal/v1/turns/{turn_id}/notify is treated strictly as a wake hint;
// results are always fetched from the Worker recorded in SQLite.
func newCallbackHandler(notify func(string), logger *log.Logger) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+internalTurnsPath+"/{turn_id}/notify", func(w http.ResponseWriter, r *http.Request) {
		turnID := r.PathValue("turn_id")
		if !sidecar.ValidTurnID(turnID) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if notify != nil {
			notify(turnID)
		}
		if logger != nil {
			logger.Printf("turn notify received: turn_id=%s", turnID)
		}
		w.WriteHeader(http.StatusAccepted)
	})

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery != "" || r.URL.ForceQuery || r.URL.User != nil ||
			r.ContentLength != 0 ||
			len(r.Header.Values("Authorization")) > 0 ||
			len(r.Header.Values("Proxy-Authorization")) > 0 ||
			len(r.Header.Values("Cookie")) > 0 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mux.ServeHTTP(w, r)
	})
}
