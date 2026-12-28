package main

import (
	"encoding/json"
	"io"
	"net/http"
)

const turnsPath = "/internal/v1/turns"

func (s *sidecar) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})

	mux.HandleFunc("GET "+turnsPath+"/{turn_id}/result", func(w http.ResponseWriter, r *http.Request) {
		turnID := r.PathValue("turn_id")
		if !validTurnID(turnID) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		out := s.getTurnResult(turnID)
		switch out.status {
		case http.StatusAccepted:
			w.WriteHeader(http.StatusAccepted)
		case http.StatusOK:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(out.body)
		default:
			http.Error(w, out.errMsg, out.status)
		}
	})
	mux.HandleFunc("DELETE "+turnsPath+"/{turn_id}", func(w http.ResponseWriter, r *http.Request) {
		turnID := r.PathValue("turn_id")
		if !validTurnID(turnID) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		out := s.acknowledgeTurn(turnID)
		if out.status == http.StatusNoContent {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		http.Error(w, out.errMsg, out.status)
	})
	mux.HandleFunc("POST "+turnsPath+"/{turn_id}/cancel", func(w http.ResponseWriter, r *http.Request) {
		turnID := r.PathValue("turn_id")
		if !validTurnID(turnID) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		out := s.cancelTurn(turnID)
		switch out.status {
		case http.StatusAccepted:
			w.WriteHeader(http.StatusAccepted)
		case http.StatusOK:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(out.body)
		default:
			http.Error(w, out.errMsg, out.status)
		}
	})

	mux.HandleFunc("POST "+turnsPath, func(w http.ResponseWriter, r *http.Request) {
		var turn dispatch
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
		dec.DisallowUnknownFields()
		if dec.Decode(&turn) != nil || dec.Decode(new(any)) != io.EOF {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		needsGit, err := normalizeAndValidateDispatch(&turn)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		out := s.acceptTurn(r.Context(), turn, needsGit)
		switch out.status {
		case http.StatusAccepted:
			w.WriteHeader(http.StatusAccepted)
		case http.StatusOK:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(out.body)
		default:
			http.Error(w, out.errMsg, out.status)
		}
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
