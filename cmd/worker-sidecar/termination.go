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
	"sync"
	"time"

	"github.com/dkh/mylca/internal/lease"
)

const (
	defaultAgentServerURL = "http://127.0.0.1:8000"
	contextDirName        = ".context"
	serverRestartFileName = "server_restart.json"
	contextStateFileName  = "state.json"

	reasonExpired   = "EXPIRED"
	reasonCancelled = "CANCELLED"
)

// ConversationInterrupter interrupts an active OpenHands conversation and
// confirms that OpenHands acknowledged the pause.
type ConversationInterrupter interface {
	Interrupt(ctx context.Context, conversationID string) error
}

// ProcessManager explicitly terminates a turn's tool processes and confirms
// they have exited. A cancelled Go context alone never establishes exit.
type ProcessManager interface {
	TerminateTools(ctx context.Context, turnID string) error
	VerifyToolsExited(ctx context.Context, turnID string) (bool, error)
}

// AgentServerController stops, confirms exit of, and restarts the local
// OpenHands Agent Server when pause is unconfirmed.
type AgentServerController interface {
	Stop(ctx context.Context) error
	VerifyExited(ctx context.Context) (bool, error)
	Restart(ctx context.Context, conversationID string) error
}

// openHandsInterrupter sends POST /api/conversations/{conversation_id}/interrupt
// to the loopback Agent Server without any credentials or secret headers.
type openHandsInterrupter struct {
	baseURL string
	client  *http.Client
}

func newOpenHandsInterrupter(baseURL string, client *http.Client) *openHandsInterrupter {
	if strings.TrimSpace(baseURL) == "" {
		baseURL = defaultAgentServerURL
	}
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	return &openHandsInterrupter{
		baseURL: strings.TrimRight(baseURL, "/"),
		client:  client,
	}
}

func (o *openHandsInterrupter) Interrupt(ctx context.Context, conversationID string) error {
	if strings.TrimSpace(conversationID) == "" {
		return errors.New("missing conversation_id")
	}
	endpoint := o.baseURL + "/api/conversations/" + url.PathEscape(conversationID) + "/interrupt"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, http.NoBody)
	if err != nil {
		return err
	}
	resp, err := o.client.Do(req)
	if err != nil {
		return fmt.Errorf("interrupt conversation: %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("agent server rejected interrupt with HTTP %d", resp.StatusCode)
	}
	if len(strings.TrimSpace(string(body))) > 0 {
		var ack struct {
			Status string `json:"status"`
			Paused *bool  `json:"paused"`
		}
		if json.Unmarshal(body, &ack) == nil {
			if ack.Paused != nil && !*ack.Paused {
				return errors.New("agent server did not confirm pause")
			}
			if ack.Status != "" && !strings.EqualFold(ack.Status, "paused") &&
				!strings.EqualFold(ack.Status, "stopped") && !strings.EqualFold(ack.Status, "interrupted") {
				return fmt.Errorf("conversation remains in state %q", ack.Status)
			}
		}
	}
	return nil
}

// serverRestartState persists whether Agent Server was forcibly stopped and
// must be restarted against the saved conversation before the next turn.
type serverRestartState struct {
	ConversationID string    `json:"conversation_id,omitempty"`
	StoppedAt      time.Time `json:"stopped_at"`
}

// activeRun tracks the single in-flight turn so deadline timers and private
// /cancel requests can stop renewal and trigger confirmed termination.
type activeRun struct {
	turnID      string
	turn        dispatch
	dir         string
	lease       *lease.Handle
	cancel      context.CancelFunc
	progress    turnProgress
	terminating bool
	reason      string
	uncertain   bool
	serverStop  bool // true if fallback Agent Server shutdown was used
}

type realSidecarClock struct{}

func (realSidecarClock) Now() time.Time                 { return time.Now() }
func (realSidecarClock) NewTimer(d time.Duration) lease.Timer { return realSidecarTimer{time.NewTimer(d)} }

type realSidecarTimer struct{ *time.Timer }

func (t realSidecarTimer) C() <-chan time.Time { return t.Timer.C }

type customNowClock struct {
	now func() time.Time
}

func (c customNowClock) Now() time.Time                 { return c.now() }
func (c customNowClock) NewTimer(d time.Duration) lease.Timer { return realSidecarTimer{time.NewTimer(d)} }

func (s *sidecar) restartMarkerPath() string {
	return filepath.Join(s.workspaceDir, contextDirName, serverRestartFileName)
}

func (s *sidecar) savedConversationID() string {
	data, exists, err := readOptionalFile(filepath.Join(s.workspaceDir, contextDirName, contextStateFileName))
	if err != nil || !exists {
		return ""
	}
	var state struct {
		ConversationID string `json:"conversation_id"`
	}
	if json.Unmarshal(data, &state) != nil {
		return ""
	}
	return strings.TrimSpace(state.ConversationID)
}

func (s *sidecar) readRestartState() (serverRestartState, bool, error) {
	data, exists, err := readOptionalFile(s.restartMarkerPath())
	if err != nil || !exists {
		return serverRestartState{}, exists, err
	}
	var st serverRestartState
	if err := json.Unmarshal(data, &st); err != nil {
		return serverRestartState{}, false, err
	}
	return st, true, nil
}

func (s *sidecar) recordServerStopped(conversationID string) error {
	if conversationID == "" {
		conversationID = s.savedConversationID()
	}
	data, err := json.Marshal(serverRestartState{
		ConversationID: conversationID,
		StoppedAt:      s.now().UTC(),
	})
	if err != nil {
		return err
	}
	return writeFileAtomic(s.restartMarkerPath(), data)
}

func (s *sidecar) clearServerStopped() {
	_ = os.Remove(s.restartMarkerPath())
}

// ensureAgentServerReady restarts Agent Server against the saved conversation
// if a previous turn had to stop it due to an unconfirmed pause.
func (s *sidecar) ensureAgentServerReady(ctx context.Context) error {
	st, needed, err := s.readRestartState()
	if err != nil {
		return err
	}
	if !needed {
		return nil
	}
	if s.agentServer == nil {
		return errors.New("agent server controller unavailable for restart")
	}
	convID := st.ConversationID
	if convID == "" {
		convID = s.savedConversationID()
	}
	if err := s.agentServer.Restart(ctx, convID); err != nil {
		return err
	}
	s.clearServerStopped()
	return nil
}

// startDeadlineWatcher schedules a timer against the turn's persisted absolute
// deadline. Calling the returned stop function cancels the watcher cleanly.
func (s *sidecar) startDeadlineWatcher(run *activeRun) func() {
	remaining := run.turn.DeadlineAt.Sub(s.now().UTC())
	if remaining <= 0 {
		s.requestStop(run, reasonExpired)
		return func() {}
	}
	timer := s.clock.NewTimer(remaining)
	done := make(chan struct{})
	var once sync.Once
	go func() {
		select {
		case <-timer.C():
			s.requestStop(run, reasonExpired)
		case <-done:
		case <-s.baseCtx.Done():
		}
		timer.Stop()
	}()
	return func() {
		once.Do(func() {
			close(done)
			timer.Stop()
		})
	}
}

// requestStop immediately stops lease renewal, prevents further phase advancement,
// persists CANCELLING progress, and cancels the turn's execution context so the
// turn goroutine enters explicit termination confirmation.
func (s *sidecar) requestStop(run *activeRun, reason string) {
	s.mu.Lock()
	if s.active != run || run.terminating {
		s.mu.Unlock()
		return
	}
	run.terminating = true
	run.reason = reason
	h := run.lease
	cancel := run.cancel
	p := run.progress
	p.Phase = phaseCancelling
	p.CancelReason = reason
	p.UpdatedAt = s.now().UTC()
	run.progress = p
	dir := run.dir
	s.mu.Unlock()

	if h != nil {
		h.StopRenewal()
	}
	_ = writeProgress(filepath.Join(dir, progressFileName), p)
	if cancel != nil {
		cancel()
	}
}

// cancelTurn handles POST /internal/v1/turns/{turn_id}/cancel without deleting
// completed results or affecting any other active turn.
func (s *sidecar) cancelTurn(turnID string) acceptOutcome {
	s.submitMu.Lock()
	defer s.submitMu.Unlock()

	s.mu.Lock()
	run := s.active
	var retryUncertain bool
	if run != nil && run.turnID == turnID {
		if run.uncertain {
			run.uncertain = false
			retryUncertain = true
		}
		s.mu.Unlock()

		if retryUncertain {
			// Retry termination confirmation after an earlier uncertain attempt.
			s.mu.Lock()
			p := run.progress
			reason := run.reason
			if reason == "" {
				reason = reasonCancelled
			}
			s.mu.Unlock()
			s.wg.Add(1)
			go func() {
				defer s.wg.Done()
				s.confirmTermination(s.baseCtx, run, p, reason)
			}()
			return acceptOutcome{status: http.StatusAccepted}
		}

		s.requestStop(run, reasonCancelled)
		return acceptOutcome{status: http.StatusAccepted}
	}
	s.mu.Unlock()

	// Not the currently active turn: inspect durable state for turnID without
	// ever touching another turn's active execution or lease.
	dir := s.turnDir(turnID)
	if _, ackExists, err := readOptionalFile(filepath.Join(dir, ackFileName)); err != nil {
		return acceptOutcome{status: http.StatusInternalServerError, errMsg: "cannot read acknowledgement state"}
	} else if ackExists {
		return acceptOutcome{status: http.StatusGone, errMsg: "turn already acknowledged"}
	}
	if resultBytes, resultExists, err := readOptionalFile(filepath.Join(dir, resultFileName)); err != nil {
		return acceptOutcome{status: http.StatusInternalServerError, errMsg: "cannot read stored result"}
	} else if resultExists {
		if !json.Valid(resultBytes) {
			return acceptOutcome{status: http.StatusInternalServerError, errMsg: "corrupt stored result"}
		}
		return acceptOutcome{status: http.StatusOK, body: resultBytes}
	}
	return acceptOutcome{status: http.StatusNotFound, errMsg: "turn not found"}
}

// executeTermination performs the explicit E04-05 termination protocol:
//  1. Interrupt any active OpenHands conversation via POST /api/conversations/{id}/interrupt.
//  2. If pause is unconfirmed, stop Agent Server, confirm its exit, and record
//     the restart marker so the next turn restarts it against the saved conversation.
//  3. Explicitly terminate the turn's tool processes and verify they have exited.
//
// Returns (serverStopped, err). A non-nil err means termination is uncertain.
func (s *sidecar) executeTermination(ctx context.Context, turn dispatch, progress turnProgress, reason string) (bool, error) {
	if s.terminator != nil {
		return false, s.terminator.Terminate(ctx, turn, progress, reason)
	}

	var serverStopped bool
	if turn.Mode != "NOTICE" {
		convID := progress.ConversationID
		if convID == "" {
			convID = s.savedConversationID()
		}

		// If Agent Server was already stopped in a prior uncertain attempt,
		// re-verify its exit instead of calling Interrupt on a stopped server.
		_, alreadyStopped, err := s.readRestartState()
		if err != nil {
			return false, err
		}
		if alreadyStopped {
			if s.agentServer == nil {
				return false, errors.New("agent server exit cannot be confirmed")
			}
			exited, err := s.agentServer.VerifyExited(ctx)
			if err != nil || !exited {
				return false, errors.New("agent server exit unconfirmed")
			}
			serverStopped = true
		} else if convID != "" && s.interrupter != nil {
			if err := s.interrupter.Interrupt(ctx, convID); err != nil {
				// Pause was not acknowledged: fall back to stopping Agent Server
				// and confirming its exit.
				if s.agentServer == nil {
					return false, fmt.Errorf("conversation pause unconfirmed and no agent server controller: %w", err)
				}
				if stopErr := s.agentServer.Stop(ctx); stopErr != nil {
					return false, fmt.Errorf("stop agent server: %w", stopErr)
				}
				exited, verifyErr := s.agentServer.VerifyExited(ctx)
				if verifyErr != nil || !exited {
					return false, errors.New("agent server exit unconfirmed")
				}
				if markErr := s.recordServerStopped(convID); markErr != nil {
					return false, fmt.Errorf("record agent server restart state: %w", markErr)
				}
				serverStopped = true
			}
		}
	}

	// Explicitly terminate tool processes and verify exit. A paused conversation
	// or cancelled Go context alone never proves tool termination.
	if s.processes != nil {
		if err := s.processes.TerminateTools(ctx, turn.TurnID); err != nil {
			return serverStopped, fmt.Errorf("terminate tool processes: %w", err)
		}
		exited, err := s.processes.VerifyToolsExited(ctx, turn.TurnID)
		if err != nil || !exited {
			return serverStopped, errors.New("tool process exit unconfirmed")
		}
	}

	return serverStopped, nil
}

// confirmTermination drives termination to confirmed completion or holds the
// workspace blocked while termination remains uncertain.
func (s *sidecar) confirmTermination(ctx context.Context, run *activeRun, progress turnProgress, reason string) {
	if run.lease != nil {
		run.lease.StopRenewal()
	}

	// Use a termination context bounded by sidecar shutdown (s.baseCtx), never
	// the already-cancelled turnCtx.
	serverStopped, err := s.executeTermination(ctx, run.turn, progress, reason)
	if err != nil {
		// Termination is uncertain: withhold result.json, keep active run set to
		// refuse further execution or workspace reuse, and keep renewal stopped.
		s.mu.Lock()
		if s.active == run {
			run.uncertain = true
			run.serverStop = run.serverStop || serverStopped
		}
		s.mu.Unlock()
		return
	}

	// Termination confirmed: record durable failure outcome, publish result.json,
	// deliver notification, release lease, and unlock the workspace.
	status := resultStatusCancelled
	errMsg := "turn cancelled"
	if reason == reasonExpired {
		status = resultStatusTimedOut
		errMsg = "turn deadline exceeded"
		if serverStopped || run.serverStop {
			errMsg = "turn deadline exceeded after agent server shutdown"
		}
	}
	outcomeBytes, err := marshalFailureResult(run.turn, status, errMsg)
	var published []byte
	var ok bool
	if err == nil {
		if writeFileAtomic(filepath.Join(run.dir, outcomeFileName), outcomeBytes) == nil {
			published, ok = s.publishDurableResult(run.turn, run.dir, outcomeBytes)
		}
	}

	// Preserve E04-05: release a cancelled or expired turn's lease immediately
	// upon confirmed termination (no 2-minute renewal grace period).
	if run.lease != nil {
		_ = run.lease.Release(context.Background())
	}
	s.clearActiveRun(run)

	if ok {
		s.notifyWithoutLease(run.turn.TurnID, published)
	}
}
