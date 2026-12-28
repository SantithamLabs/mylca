package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/lease"
)

const (
	defaultAckGracePeriod = 2 * time.Minute
	maxNotifyRetries      = 3
)

var defaultNotifyBackoff = []time.Duration{
	1 * time.Second,
	2 * time.Second,
	4 * time.Second,
}

// callbackDeliverer notifies the orchestrator's private callback on port 8081
// using POST /internal/v1/turns/{turn_id}/notify with only the turn ID and up
// to three retries with backoff after the initial attempt.
type callbackDeliverer struct {
	baseURL string
	client  *http.Client
	clock   lease.Clock
	backoff []time.Duration
}

func newCallbackDeliverer(baseURL string, client *http.Client, clock lease.Clock, backoff []time.Duration) *callbackDeliverer {
	if strings.TrimSpace(baseURL) == "" {
		baseURL = config.DefaultCallbackURL
	}
	if client == nil {
		client = &http.Client{
			Timeout: 10 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return errors.New("unexpected callback redirect")
			},
		}
	}
	if clock == nil {
		clock = realSidecarClock{}
	}
	if len(backoff) == 0 {
		backoff = defaultNotifyBackoff
	}
	return &callbackDeliverer{
		baseURL: strings.TrimRight(baseURL, "/"),
		client:  client,
		clock:   clock,
		backoff: backoff,
	}
}

func (c *callbackDeliverer) Deliver(ctx context.Context, turnID string, _ []byte) error {
	if !validTurnID(turnID) {
		return errors.New("invalid turn_id for callback")
	}
	endpoint := c.baseURL + turnsPath + "/" + url.PathEscape(turnID) + "/notify"
	var lastErr error
	for attempt := 0; attempt <= maxNotifyRetries; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if attempt > 0 {
			delay := c.backoff[min(attempt-1, len(c.backoff)-1)]
			if !waitClockTimer(ctx, c.clock, delay) {
				return ctx.Err()
			}
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, http.NoBody)
		if err != nil {
			return err
		}
		resp, err := c.client.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<16))
		_ = resp.Body.Close()
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			return nil
		}
		lastErr = fmt.Errorf("callback returned HTTP %d", resp.StatusCode)
	}
	if lastErr == nil {
		lastErr = errors.New("callback notification failed")
	}
	return lastErr
}

func waitClockTimer(ctx context.Context, clk lease.Clock, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := clk.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C():
		return true
	}
}

// graceHold tracks the post-completion keep-awake lease and notification
// lifecycle for one specific completed turn so neither grace expiry nor a late
// DELETE can affect any other turn's lease.
type graceHold struct {
	turnID string
	handle *lease.Handle
	cancel context.CancelFunc
	done   chan struct{}
}

// startCompletionGrace hands a normally completed turn's lease off to a
// per-turn grace timer (default 2 minutes) and fires the orchestrator callback.
// The lease releases on acknowledgement (DELETE) or grace expiry, whichever
// comes first; notification retries never extend the grace period.
func (s *sidecar) startCompletionGrace(turnID string, handle *lease.Handle, resultBytes []byte) {
	graceCtx, graceCancel := context.WithCancel(s.baseCtx)
	done := make(chan struct{})
	hold := &graceHold{
		turnID: turnID,
		handle: handle,
		cancel: graceCancel,
		done:   done,
	}

	// Register timer synchronously before returning so fake-clock tests observe it deterministically.
	var graceTimer lease.Timer
	if handle != nil {
		graceTimer = s.clock.NewTimer(s.ackGracePeriod)
	}

	s.mu.Lock()
	if s.graceHolds == nil {
		s.graceHolds = make(map[string]*graceHold)
	}
	// If already acknowledged concurrently, release immediately without registering.
	s.graceHolds[turnID] = hold
	s.mu.Unlock()

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer close(done)
		defer graceCancel()

		notifyCtx, notifyCancel := context.WithCancel(graceCtx)
		notifyDone := make(chan struct{})
		go func() {
			defer close(notifyDone)
			if s.deliverer != nil && notifyCtx.Err() == nil {
				_ = s.deliverer.Deliver(notifyCtx, turnID, resultBytes)
			}
		}()

		if graceTimer != nil {
			select {
			case <-graceCtx.Done():
			case <-graceTimer.C():
			}
			graceTimer.Stop()
			// Grace period ended or turn acknowledged: stop any remaining notification retries.
			notifyCancel()
			<-notifyDone
		} else {
			// No lease held (e.g. recovered durable outcome after deadline): let notification finish or cancel.
			<-notifyDone
			notifyCancel()
		}

		s.mu.Lock()
		if s.graceHolds[turnID] == hold {
			delete(s.graceHolds, turnID)
		}
		s.mu.Unlock()

		if handle != nil {
			_ = handle.Release(context.Background())
		}
	}()
}

// notifyWithoutLease wakes the orchestrator after a cancelled or timed-out turn
// whose lease was already released on confirmed termination (preserving E04-05).
func (s *sidecar) notifyWithoutLease(turnID string, resultBytes []byte) {
	if s.deliverer == nil {
		return
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		_ = s.deliverer.Deliver(s.baseCtx, turnID, resultBytes)
	}()
}

func (s *sidecar) releaseGraceHold(turnID string) {
	s.mu.Lock()
	hold := s.graceHolds[turnID]
	if hold != nil {
		delete(s.graceHolds, turnID)
	}
	s.mu.Unlock()
	if hold != nil {
		hold.cancel()
		<-hold.done
	}
}

// acknowledgeTurn handles DELETE /internal/v1/turns/{turn_id}.
// It persists ack.json BEFORE removing result.json so duplicate dispatches
// continue returning 410 Gone, and releases ONLY the named turn's grace lease.
func (s *sidecar) acknowledgeTurn(turnID string) acceptOutcome {
	dir := s.turnDir(turnID)
	ackPath := filepath.Join(dir, ackFileName)
	resultPath := filepath.Join(dir, resultFileName)
	outcomePath := filepath.Join(dir, outcomeFileName)
	dispatchPath := filepath.Join(dir, dispatchFileName)
	progressPath := filepath.Join(dir, progressFileName)

	// Idempotent repeat DELETE: finish any interrupted cleanup and ensure grace lease is released.
	if _, ackExists, err := readOptionalFile(ackPath); err != nil {
		return acceptOutcome{status: http.StatusInternalServerError, errMsg: "cannot read acknowledgement state"}
	} else if ackExists {
		_ = os.Remove(resultPath)
		_ = os.Remove(outcomePath)
		_ = os.Remove(progressPath)
		_ = os.Remove(filepath.Join(dir, publicationFile))
		_ = os.Remove(dispatchPath)
		s.releaseGraceHold(turnID)
		return acceptOutcome{status: http.StatusNoContent}
	}

	// Only completed turns (with result.json) can be acknowledged.
	_, resultExists, err := readOptionalFile(resultPath)
	if err != nil {
		return acceptOutcome{status: http.StatusInternalServerError, errMsg: "cannot read stored result"}
	}
	if !resultExists {
		s.mu.Lock()
		activeMatch := s.active != nil && s.active.turnID == turnID
		s.mu.Unlock()
		if activeMatch {
			return acceptOutcome{status: http.StatusConflict, errMsg: "turn is still in progress"}
		}
		if _, dispatchExists, err := readOptionalFile(dispatchPath); err != nil {
			return acceptOutcome{status: http.StatusInternalServerError, errMsg: "cannot read turn state"}
		} else if dispatchExists {
			return acceptOutcome{status: http.StatusConflict, errMsg: "turn is still in progress"}
		}
		return acceptOutcome{status: http.StatusNotFound, errMsg: "turn not found"}
	}

	// Compute canonical dispatch digest before cleanup so conflicting retries still get 409.
	var dispatchHash string
	if rawDispatch, exists, err := readOptionalFile(dispatchPath); err == nil && exists {
		var stored dispatch
		if json.Unmarshal(rawDispatch, &stored) == nil {
			if canonical, err := canonicalDispatchBytes(stored); err == nil {
				dispatchHash = digestHex(canonical)
			}
		}
	}

	recBytes, err := json.Marshal(ackRecord{
		TurnID:         turnID,
		AcknowledgedAt: s.now().UTC(),
		DispatchSHA256: dispatchHash,
	})
	if err != nil {
		return acceptOutcome{status: http.StatusInternalServerError, errMsg: "cannot encode acknowledgement record"}
	}

	// Persist ack.json BEFORE removing result.json!
	if err := writeFileAtomic(ackPath, recBytes); err != nil {
		return acceptOutcome{status: http.StatusServiceUnavailable, errMsg: "cannot persist acknowledgement"}
	}

	// Remove only this turn's result and transient files; retain ack.json.
	_ = os.Remove(resultPath)
	_ = os.Remove(outcomePath)
	_ = os.Remove(progressPath)
	_ = os.Remove(filepath.Join(dir, publicationFile))
	_ = os.Remove(dispatchPath)

	// Release only this turn's completion grace lease (never another turn's lease).
	s.releaseGraceHold(turnID)

	return acceptOutcome{status: http.StatusNoContent}
}
