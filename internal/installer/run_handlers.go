package installer

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
)

func (s *Server) handleStartRun(w http.ResponseWriter, r *http.Request) {
	var in auditRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 256<<10)).Decode(&in); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid JSON payload")
		return
	}
	validated, fieldErrs := ValidateInstallConfig(in.InstallConfig)
	if len(fieldErrs) > 0 {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]any{
			"valid":        false,
			"field_errors": fieldErrs,
		})
		return
	}

	s.auth.ensureDetected()
	client, cred, _ := s.auth.currentClient()
	if client == nil {
		writeJSONError(w, http.StatusUnauthorized, ErrUnauthenticated.Error())
		return
	}

	adminToken := bareFlyToken(cred.Token)
	if adminToken != "" && bareFlyToken(validated.Raw.FlyBillingToken) == adminToken {
		writeJSONError(w, http.StatusUnprocessableEntity, "use a separate read-only billing token, not the Fly admin token")
		return
	}
	// A direct start or an edited form must not bypass the readiness gate.
	report := s.githubReadiness(r.Context(), validated, in.OperatorToken, "")
	if report.Blocked {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]any{
			"error": "Resolve the GitHub readiness issues and rerun preflight.", "github": report,
		})
		return
	}
	snap, err := s.engine.Start(validated, client, cred.Token, adminToken)
	if err != nil {
		if errors.Is(err, ErrRunActive) {
			writeJSONError(w, http.StatusConflict, err.Error())
			return
		}
		if errors.Is(err, ErrShuttingDown) {
			writeJSONError(w, http.StatusServiceUnavailable, err.Error())
			return
		}
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, snap)
}

func (s *Server) handleGetRun(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	snap, ok := s.engine.Get(id)
	if !ok {
		writeJSONError(w, http.StatusNotFound, "run not found")
		return
	}
	writeJSON(w, http.StatusOK, snap)
}

func (s *Server) handleCancelRun(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := s.engine.Cancel(id); err != nil {
		writeJSONError(w, http.StatusConflict, err.Error())
		return
	}
	snap, _ := s.engine.Get(id)
	writeJSON(w, http.StatusAccepted, snap)
}

func (s *Server) handleRetryRun(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	snap, err := s.engine.Retry(id)
	if err != nil {
		if errors.Is(err, ErrRunActive) {
			writeJSONError(w, http.StatusConflict, err.Error())
			return
		}
		if errors.Is(err, ErrShuttingDown) {
			writeJSONError(w, http.StatusServiceUnavailable, err.Error())
			return
		}
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, snap)
}

func (s *Server) handleRunEvents(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	snap, ch, unsub, ok := s.engine.Subscribe(id)
	if !ok {
		writeJSONError(w, http.StatusNotFound, "run not found")
		return
	}
	defer unsub()

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeJSONError(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	sendEvent := func(ev ProgressEvent) error {
		payload, err := json.Marshal(ev)
		if err != nil {
			return err
		}
		if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", ev.Type, payload); err != nil {
			return err
		}
		flusher.Flush()
		return nil
	}

	// Replay full snapshot immediately on connect/reconnect.
	if err := sendEvent(ProgressEvent{
		Type:     "snapshot",
		RunID:    id,
		Snapshot: &snap,
	}); err != nil {
		return
	}

	if snap.Status == RunSucceeded || snap.Status == RunFailed || snap.Status == RunCanceled {
		return
	}

	for {
		select {
		case <-r.Context().Done():
			return
		case ev, open := <-ch:
			if !open {
				return
			}
			if err := sendEvent(ev); err != nil {
				return
			}
			if ev.Type == "run" {
				return
			}
		}
	}
}
