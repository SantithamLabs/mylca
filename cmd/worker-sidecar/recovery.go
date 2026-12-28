package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/gitwork"
	"github.com/dkh/mylca/internal/lease"
)

const (
	progressFileName = "progress.json"
	outcomeFileName  = "outcome.json"

	defaultReconcileRetryInterval = 2 * time.Second
)

type turnPhase string

const (
	phaseAccepted         turnPhase = "ACCEPTED"
	phasePromptSubmitting turnPhase = "PROMPT_SUBMITTING"
	phasePromptRunning    turnPhase = "PROMPT_RUNNING"
	phasePublishing       turnPhase = "PUBLISHING"
	phaseOutcomeStored    turnPhase = "OUTCOME_STORED"
	phaseCancelling       turnPhase = "CANCELLING"
)

// turnProgress records crash-safe execution progress inside /workspace/.turns/{turn_id}/progress.json.
// Never store credentials or gateway URLs here.
type turnProgress struct {
	SelectedModel string `json:"selected_model,omitempty"`
	gitwork.Pin
	Target         *github.TurnContext `json:"target,omitempty"`
	ReviewDiff     string              `json:"review_diff,omitempty"`
	Prompt         string              `json:"prompt,omitempty"` // Frozen while submission is uncertain.
	Phase          turnPhase           `json:"phase"`
	ConversationID string              `json:"conversation_id,omitempty"`
	RunID          string              `json:"run_id,omitempty"`
	AgentOutput    json.RawMessage     `json:"agent_output,omitempty"`
	CancelReason   string              `json:"cancel_reason,omitempty"`
	UpdatedAt      time.Time           `json:"updated_at"`
}

// PromptStatus reports whether a turn's prompt is confirmed present in the saved OpenHands conversation.
type PromptStatus uint8

const (
	PromptUncertain PromptStatus = iota
	PromptAbsent
	PromptRunning
	PromptCompleted
)

// PromptInspection describes the observed conversation state for a turn.
type PromptInspection struct {
	Status         PromptStatus
	ConversationID string
	RunID          string
	Output         json.RawMessage
}

// AgentClient coordinates with the local OpenHands Agent Server (E07).
type AgentClient interface {
	InspectPrompt(ctx context.Context, turn dispatch, progress turnProgress) (PromptInspection, error)
	SubmitPrompt(ctx context.Context, turn dispatch, progress turnProgress) (PromptInspection, error)
	WaitRun(ctx context.Context, turn dispatch, progress turnProgress) (json.RawMessage, error)
}

// PublishStatus reports whether an interrupted GitHub write is already confirmed upstream.
type PublishStatus uint8

const (
	PublishUncertain PublishStatus = iota
	PublishMissing
	PublishConfirmed
)

// PublishReconciliation describes the observed remote GitHub state for an interrupted write.
type PublishReconciliation struct {
	Status  PublishStatus
	Outcome json.RawMessage
}

// Publisher performs and reconciles GitHub publication operations (E06).
type Publisher interface {
	Reconcile(ctx context.Context, turn dispatch, access *github.WorkerAccess, progress turnProgress) (PublishReconciliation, error)
	Publish(ctx context.Context, turn dispatch, access *github.WorkerAccess, progress turnProgress) (json.RawMessage, error)
}

// ResultDeliverer notifies the orchestrator after result.json becomes durable (E04-07).
type ResultDeliverer interface {
	Deliver(ctx context.Context, turnID string, resultJSON []byte) error
}

// Terminator stops active agent/tool execution for expired or cancelled turns (E04-05).
type Terminator interface {
	Terminate(ctx context.Context, turn dispatch, progress turnProgress, reason string) error
}

// Recover reconciles durable turn state under /workspace/.turns/ on startup
// before the sidecar accepts new HTTP work.
func (s *sidecar) Recover(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.submitMu.Lock()
	defer s.submitMu.Unlock()

	entries, err := os.ReadDir(s.turnsDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read turns directory: %w", err)
	}

	type pendingTurn struct {
		turn          dispatch
		needsGit      bool
		progress      turnProgress
		outcomeBytes  []byte
		outcomeExists bool
		dir           string
	}

	var unfinished []pendingTurn
	for _, entry := range entries {
		name := entry.Name()
		if !entry.IsDir() || strings.HasPrefix(name, ".") || !validTurnID(name) {
			continue
		}
		dir := filepath.Join(s.turnsDir, name)

		// Remove any orphaned temporary files from interrupted writes before crash.
		cleanupTempFiles(dir)

		// Completed and acknowledged turns stay permanently finished.
		if _, exists, err := readOptionalFile(filepath.Join(dir, ackFileName)); err != nil {
			return fmt.Errorf("read ack for %s: %w", name, err)
		} else if exists {
			continue
		}
		if _, exists, err := readOptionalFile(filepath.Join(dir, resultFileName)); err != nil {
			return fmt.Errorf("read result for %s: %w", name, err)
		} else if exists {
			continue
		}

		dispatchBytes, exists, err := readOptionalFile(filepath.Join(dir, dispatchFileName))
		if err != nil {
			return fmt.Errorf("read dispatch for %s: %w", name, err)
		}
		if !exists {
			continue
		}
		var turn dispatch
		if err := json.Unmarshal(dispatchBytes, &turn); err != nil {
			return fmt.Errorf("decode dispatch for %s: %w", name, err)
		}
		needsGit, err := normalizeAndValidateDispatch(&turn)
		if err != nil || turn.TurnID != name {
			return fmt.Errorf("invalid stored dispatch for %s", name)
		}

		progress, err := readProgress(filepath.Join(dir, progressFileName))
		if err != nil {
			return fmt.Errorf("read progress for %s: %w", name, err)
		}

		outcomeBytes, outcomeExists, err := readOptionalFile(filepath.Join(dir, outcomeFileName))
		if err != nil {
			return fmt.Errorf("read outcome for %s: %w", name, err)
		}
		if outcomeExists {
			validated, err := validateAndMarshalResult(turn, outcomeBytes)
			if err != nil {
				return fmt.Errorf("invalid stored outcome for %s: %w", name, err)
			}
			outcomeBytes = validated
		}

		unfinished = append(unfinished, pendingTurn{
			turn:          turn,
			needsGit:      needsGit,
			progress:      progress,
			outcomeBytes:  outcomeBytes,
			outcomeExists: outcomeExists,
			dir:           dir,
		})
	}

	if len(unfinished) == 0 {
		return nil
	}
	if len(unfinished) > 1 {
		return fmt.Errorf("found %d concurrent unfinished turns on disk", len(unfinished))
	}

	p := unfinished[0]

	// Durable outcome already exists: resume result publication and delivery
	// without rerunning the agent or publishing on GitHub again.
	if p.outcomeExists {
		var handle *lease.Handle
		if p.turn.DeadlineAt.After(s.now().UTC()) {
			var err error
			handle, err = s.leases.Acquire(ctx)
			if err != nil {
				return fmt.Errorf("reacquire lease for %s: %w", p.turn.TurnID, err)
			}
		}
		run := &activeRun{
			turnID:   p.turn.TurnID,
			turn:     p.turn,
			dir:      p.dir,
			lease:    handle,
			progress: p.progress,
		}
		s.mu.Lock()
		s.active = run
		s.mu.Unlock()

		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			published, ok := s.publishDurableResult(p.turn, p.dir, p.outcomeBytes)
			if ok {
				s.startCompletionGrace(p.turn.TurnID, handle, published)
			} else if handle != nil {
				_ = handle.Release(context.Background())
			}
			s.clearActiveRun(run)
		}()
		return nil
	}

	// Route expired or cancelling unfinished turns directly to termination handling
	// without reacquiring a keep-awake lease for renewal.
	if p.progress.Phase == phaseCancelling || !p.turn.DeadlineAt.After(s.now().UTC()) {
		reason := p.progress.CancelReason
		if p.progress.Phase != phaseCancelling || reason == "" {
			if p.progress.Phase == phaseCancelling {
				reason = reasonCancelled
			} else {
				reason = reasonExpired
			}
		}
		if p.progress.Phase != phaseCancelling || p.progress.CancelReason != reason {
			p.progress.Phase = phaseCancelling
			p.progress.CancelReason = reason
			p.progress.UpdatedAt = s.now().UTC()
			if err := writeProgress(filepath.Join(p.dir, progressFileName), p.progress); err != nil {
				return fmt.Errorf("persist cancelling state for %s: %w", p.turn.TurnID, err)
			}
		}

		run := &activeRun{
			turnID:      p.turn.TurnID,
			turn:        p.turn,
			dir:         p.dir,
			progress:    p.progress,
			terminating: true,
			reason:      reason,
		}
		s.mu.Lock()
		s.active = run
		s.mu.Unlock()

		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.confirmTermination(s.baseCtx, run, p.progress, reason)
		}()
		return nil
	}

	// Unfinished turn still within its original deadline: reacquire local lease
	// synchronously before accepting new HTTP work, then resume from saved phase.
	handle, err := s.leases.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("reacquire lease for %s: %w", p.turn.TurnID, err)
	}

	turnCtx, turnCancel := context.WithCancel(s.baseCtx)
	run := &activeRun{
		turnID:   p.turn.TurnID,
		turn:     p.turn,
		dir:      p.dir,
		lease:    handle,
		cancel:   turnCancel,
		progress: p.progress,
	}
	s.mu.Lock()
	s.active = run
	s.mu.Unlock()

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer turnCancel()
		s.runWorkflow(turnCtx, run, p.needsGit, p.progress, nil, true)
	}()
	return nil
}

func (s *sidecar) clearActiveRun(run *activeRun) {
	s.mu.Lock()
	if s.active == run {
		s.active = nil
	}
	s.mu.Unlock()
}

func (s *sidecar) hasStructuredWorkflow() bool {
	return s.agent != nil || s.publisher != nil || s.deliverer != nil ||
		s.terminator != nil || s.interrupter != nil || s.processes != nil || s.agentServer != nil
}

// runWorkflow drives a turn from its current durable phase to completion or termination.
// When recovered is true, any prompt-submitting or publishing phase reconciles external
// state before issuing a write so neither prompts nor GitHub writes are duplicated.
func (s *sidecar) runWorkflow(
	ctx context.Context,
	run *activeRun,
	needsGit bool,
	progress turnProgress,
	access *github.WorkerAccess,
	recovered bool,
) {
	turn := run.turn
	handle := run.lease
	dir := run.dir

	releaseAtEnd := true
	clearAtEnd := true
	defer func() {
		if releaseAtEnd && handle != nil {
			_ = handle.Release(context.Background())
		}
		if clearAtEnd {
			s.clearActiveRun(run)
		}
	}()

	if s.runTurn != nil {
		stopWatcher := s.startDeadlineWatcher(run)
		defer stopWatcher()
		s.runTurn(ctx, turnExecution{
			Dispatch: turn,
			Access:   access,
			Lease:    handle,
			TurnDir:  dir,
			Progress: progress,
		})
		if s.runShouldTerminate(run) {
			stopWatcher()
			releaseAtEnd = false
			clearAtEnd = false
			s.finishRequestedStop(run)
		}
		return
	}
	if !s.hasStructuredWorkflow() {
		return
	}

	stopWatcher := s.startDeadlineWatcher(run)
	defer stopWatcher()

	progressPath := filepath.Join(dir, progressFileName)
	outcomePath := filepath.Join(dir, outcomeFileName)
	startedPhase := progress.Phase

	saveProgress := func(p turnProgress) error {
		if p.Phase != phasePromptSubmitting {
			p.Prompt = ""
		}
		s.mu.Lock()
		stopping := s.active == run && run.terminating
		s.mu.Unlock()
		if stopping {
			return context.Canceled
		}
		p.UpdatedAt = s.now().UTC()
		if err := writeProgress(progressPath, p); err != nil {
			return err
		}
		progress = p
		s.mu.Lock()
		if s.active == run && !run.terminating {
			run.progress = p
		}
		s.mu.Unlock()
		return nil
	}

	checkStopped := func() bool {
		if !turn.DeadlineAt.After(s.now().UTC()) {
			s.requestStop(run, reasonExpired)
		}
		if s.runShouldTerminate(run) {
			stopWatcher()
			releaseAtEnd = false
			clearAtEnd = false
			s.finishRequestedStop(run)
			return true
		}
		return false
	}

	defer func() {
		if s.runShouldTerminate(run) && releaseAtEnd {
			stopWatcher()
			releaseAtEnd = false
			clearAtEnd = false
			s.finishRequestedStop(run)
		}
	}()

	// Prepare only before first submission. Never reset a resumed agent's files.
	var outcomeBytes []byte
	if s.project != nil && needsGit && progress.Phase == phaseAccepted {
		for {
			if checkStopped() || ctx.Err() != nil {
				return
			}
			var err error
			if access == nil {
				access, err = github.ConnectWorker(ctx, s.gateway, s.cfg, true)
			}
			next := progress
			if err == nil {
				err = s.project.prepare(ctx, turn, access, &next)
			}
			if err == nil {
				progress = next
				break
			}
			if errors.Is(err, errBusy) {
				if !s.waitRetry(ctx) {
					return
				}
				continue
			}
			if checkStopped() || ctx.Err() != nil {
				return
			}
			if errors.Is(err, github.ErrSkipRepair) {
				outcomeBytes, err = json.Marshal(turnResult{TurnID: turn.TurnID, Mode: "CODE", Status: resultStatusCompleted, Outcome: "SKIPPED", PRNumber: turn.Event.PRNumber, Reason: github.ErrSkipRepair.Error()})
			} else {
				outcomeBytes, err = marshalFailureResult(turn, resultStatusFailed, "cannot verify or prepare GitHub target")
			}
			if err != nil || writeFileAtomic(outcomePath, outcomeBytes) != nil {
				return
			}
			next.Phase = phaseOutcomeStored
			if saveProgress(next) != nil {
				return
			}
			break
		}
	}

	// Step 1: Agent conversation phase (skipped for model-free NOTICE turns).
	if turn.Mode != "NOTICE" && (progress.Phase == phaseAccepted || progress.Phase == phasePromptSubmitting || progress.Phase == phasePromptRunning) {
		if s.agent == nil {
			return
		}

		// If a previous turn stopped Agent Server due to an unconfirmed pause,
		// restart it against the saved conversation before starting new work.
		for {
			if checkStopped() {
				return
			}
			if s.baseCtx.Err() != nil {
				return
			}
			if err := s.ensureAgentServerReady(ctx); err != nil {
				if checkStopped() {
					return
				}
				if s.baseCtx.Err() != nil {
					return
				}
				if !s.waitRetry(ctx) {
					if checkStopped() {
						return
					}
					return
				}
				continue
			}
			break
		}

		// Reconcile or submit prompt without ever appending a duplicate copy.
		for progress.Phase == phaseAccepted || progress.Phase == phasePromptSubmitting {
			if checkStopped() {
				return
			}
			if s.baseCtx.Err() != nil {
				return
			}

			if progress.Phase == phaseAccepted {
				next := progress
				if preparer, ok := s.agent.(interface {
					Prepare(context.Context, dispatch, *github.WorkerAccess, *turnProgress) error
				}); ok {
					if err := preparer.Prepare(ctx, turn, access, &next); err != nil {
						if checkStopped() || ctx.Err() != nil {
							return
						}
						outcomeBytes, err = marshalFailureResult(turn, resultStatusFailed, "cannot prepare prompt, Agent Server or selected model")
						if err != nil || writeFileAtomic(outcomePath, outcomeBytes) != nil {
							return
						}
						next.Phase = phaseOutcomeStored
						if saveProgress(next) != nil {
							return
						}
						break
					}
				}
				next.Phase = phasePromptSubmitting
				if err := saveProgress(next); err != nil {
					return
				}
				insp, err := s.agent.SubmitPrompt(ctx, turn, progress)
				if err != nil {
					if checkStopped() {
						return
					}
					if s.baseCtx.Err() != nil {
						return
					}
					// Response was ambiguous: stay in PROMPT_SUBMITTING and inspect
					// conversation state on the next iteration before deciding.
					if !s.waitRetry(ctx) {
						if checkStopped() {
							return
						}
						return
					}
					continue
				}
				if insp.ConversationID != "" {
					progress.ConversationID = insp.ConversationID
				}
				if insp.RunID != "" {
					progress.RunID = insp.RunID
				}
				if insp.Status == PromptCompleted {
					next := progress
					next.Phase = phasePublishing
					next.AgentOutput = insp.Output
					if err := saveProgress(next); err != nil {
						return
					}
					break
				}
				next = progress
				next.Phase = phasePromptRunning
				if err := saveProgress(next); err != nil {
					return
				}
				break
			}

			// phasePromptSubmitting: prompt MAY already have reached the saved conversation.
			insp, err := s.agent.InspectPrompt(ctx, turn, progress)
			if err != nil {
				if checkStopped() {
					return
				}
				if s.baseCtx.Err() != nil {
					return
				}
				if !s.waitRetry(ctx) {
					if checkStopped() {
						return
					}
					return
				}
				continue
			}
			if insp.ConversationID != "" {
				progress.ConversationID = insp.ConversationID
			}
			if insp.RunID != "" {
				progress.RunID = insp.RunID
			}
			switch insp.Status {
			case PromptAbsent:
				// Confirmed absent in conversation: safe to submit now.
				sub, err := s.agent.SubmitPrompt(ctx, turn, progress)
				if err != nil {
					if checkStopped() {
						return
					}
					if s.baseCtx.Err() != nil {
						return
					}
					if !s.waitRetry(ctx) {
						if checkStopped() {
							return
						}
						return
					}
					continue
				}
				if sub.ConversationID != "" {
					progress.ConversationID = sub.ConversationID
				}
				if sub.RunID != "" {
					progress.RunID = sub.RunID
				}
				if sub.Status == PromptCompleted {
					next := progress
					next.Phase = phasePublishing
					next.AgentOutput = sub.Output
					if err := saveProgress(next); err != nil {
						return
					}
				} else {
					next := progress
					next.Phase = phasePromptRunning
					if err := saveProgress(next); err != nil {
						return
					}
				}
			case PromptRunning:
				next := progress
				next.Phase = phasePromptRunning
				if err := saveProgress(next); err != nil {
					return
				}
			case PromptCompleted:
				next := progress
				next.Phase = phasePublishing
				next.AgentOutput = insp.Output
				if err := saveProgress(next); err != nil {
					return
				}
			default: // PromptUncertain: keep pending until reconciled, never resubmit.
				if !s.waitRetry(ctx) {
					if checkStopped() {
						return
					}
					return
				}
			}
		}

		// Wait for the confirmed active run to finish without ever resubmitting.
		needInspectRun := recovered && startedPhase == phasePromptRunning
		for progress.Phase == phasePromptRunning {
			if checkStopped() {
				return
			}
			if s.baseCtx.Err() != nil {
				return
			}

			if needInspectRun {
				insp, err := s.agent.InspectPrompt(ctx, turn, progress)
				if err != nil {
					if checkStopped() {
						return
					}
					if s.baseCtx.Err() != nil {
						return
					}
					if !s.waitRetry(ctx) {
						if checkStopped() {
							return
						}
						return
					}
					continue
				}
				if insp.ConversationID != "" {
					progress.ConversationID = insp.ConversationID
				}
				if insp.RunID != "" {
					progress.RunID = insp.RunID
				}
				switch insp.Status {
				case PromptCompleted:
					next := progress
					next.Phase = phasePublishing
					next.AgentOutput = insp.Output
					if err := saveProgress(next); err != nil {
						return
					}
					continue
				case PromptRunning:
					needInspectRun = false // Confirmed running; fall through to WaitRun.
				default:
					// PromptUncertain (or unexpected PromptAbsent after confirmation):
					// keep pending until reconciled, never append a second copy.
					if !s.waitRetry(ctx) {
						if checkStopped() {
							return
						}
						return
					}
					continue
				}
			}

			output, err := s.agent.WaitRun(ctx, turn, progress)
			if err != nil {
				if checkStopped() {
					return
				}
				if s.baseCtx.Err() != nil {
					return
				}
				needInspectRun = true // Re-inspect run status before waiting again.
				if !s.waitRetry(ctx) {
					if checkStopped() {
						return
					}
					return
				}
				continue
			}
			next := progress
			next.Phase = phasePublishing
			next.AgentOutput = output
			if err := saveProgress(next); err != nil {
				return
			}
		}
	} else if turn.Mode == "NOTICE" && progress.Phase == phaseAccepted {
		next := progress
		next.Phase = phasePublishing
		if err := saveProgress(next); err != nil {
			return
		}
	}

	// Step 2: GitHub publication phase with reconciliation before retry.
	if progress.Phase == phasePublishing {
		if s.project != nil && needsGit {
			for s.project.finish(ctx, turn) != nil {
				if checkStopped() || !s.waitRetry(ctx) {
					return
				}
			}
		}
		if s.publisher == nil {
			return
		}
		mustReconcile := recovered && startedPhase == phasePublishing
		for progress.Phase == phasePublishing {
			if checkStopped() {
				return
			}
			if s.baseCtx.Err() != nil {
				return
			}

			if access == nil {
				var err error
				access, err = github.ConnectWorker(ctx, s.gateway, s.cfg, needsGit)
				if err != nil {
					if checkStopped() {
						return
					}
					if s.baseCtx.Err() != nil {
						return
					}
					if !s.waitRetry(ctx) {
						if checkStopped() {
							return
						}
						return
					}
					continue
				}
			}

			if mustReconcile {
				rec, err := s.publisher.Reconcile(ctx, turn, access, progress)
				if err != nil {
					if checkStopped() {
						return
					}
					if s.baseCtx.Err() != nil {
						return
					}
					access = nil // Rediscover Connectors on retry in case of rotation/outage.
					if !s.waitRetry(ctx) {
						if checkStopped() {
							return
						}
						return
					}
					continue
				}
				switch rec.Status {
				case PublishConfirmed:
					validated, valErr := validateAndMarshalResult(turn, rec.Outcome)
					if valErr != nil {
						validated, valErr = failedExecution(turn, resultStatusFailed, "invalid turn outcome", progress)
						if valErr != nil {
							return
						}
					}
					outcomeBytes = validated
					if err := writeFileAtomic(outcomePath, outcomeBytes); err != nil {
						return
					}
					next := progress
					next.Phase = phaseOutcomeStored
					if err := saveProgress(next); err != nil {
						return
					}
					continue
				case PublishMissing:
					mustReconcile = false
				default: // PublishUncertain: keep pending until reconciled, do not repeat write.
					if !s.waitRetry(ctx) {
						if checkStopped() {
							return
						}
						return
					}
					continue
				}
			}

			out, err := s.publisher.Publish(ctx, turn, access, progress)
			if err != nil {
				if checkStopped() {
					return
				}
				if s.baseCtx.Err() != nil {
					return
				}
				// Ambiguous publication failure: reconcile on next iteration before retrying.
				mustReconcile = true
				access = nil
				if !s.waitRetry(ctx) {
					if checkStopped() {
						return
					}
					return
				}
				continue
			}

			validated, valErr := validateAndMarshalResult(turn, out)
			if valErr != nil {
				validated, valErr = failedExecution(turn, resultStatusFailed, "invalid turn outcome", progress)
				if valErr != nil {
					return
				}
			}
			outcomeBytes = validated
			if err := writeFileAtomic(outcomePath, outcomeBytes); err != nil {
				return
			}
			next := progress
			next.Phase = phaseOutcomeStored
			if err := saveProgress(next); err != nil {
				return
			}
		}
	}

	// Step 3: Outcome is durable -> atomically publish result.json, hand off
	// lease to the 2-minute acknowledgement grace window, and notify orchestrator.
	if progress.Phase == phaseOutcomeStored {
		if len(outcomeBytes) == 0 {
			var exists bool
			var err error
			outcomeBytes, exists, err = readOptionalFile(outcomePath)
			if err != nil || !exists || !json.Valid(outcomeBytes) {
				return
			}
		}
		if published, ok := s.publishDurableResult(turn, dir, outcomeBytes); ok {
			releaseAtEnd = false
			s.startCompletionGrace(turn.TurnID, handle, published)
		}
	}
}

func (s *sidecar) runShouldTerminate(run *activeRun) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.active == run && run.terminating
}

func (s *sidecar) finishRequestedStop(run *activeRun) {
	s.mu.Lock()
	p := run.progress
	reason := run.reason
	s.mu.Unlock()
	if reason == "" {
		reason = reasonCancelled
	}
	s.confirmTermination(s.baseCtx, run, p, reason)
}

func (s *sidecar) publishDurableResult(turn dispatch, dir string, outcomeBytes []byte) ([]byte, bool) {
	resultPath := filepath.Join(dir, resultFileName)
	existing, exists, err := readOptionalFile(resultPath)
	if err != nil {
		return nil, false
	}
	if !exists {
		validated, err := validateAndMarshalResult(turn, outcomeBytes)
		if err != nil {
			return nil, false
		}
		if err := writeFileAtomic(resultPath, validated); err != nil {
			return nil, false
		}
		existing = validated
	}
	return existing, true
}

func (s *sidecar) waitRetry(ctx context.Context) bool {
	timer := time.NewTimer(s.reconcileInterval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func readProgress(path string) (turnProgress, error) {
	data, exists, err := readOptionalFile(path)
	if err != nil {
		return turnProgress{}, err
	}
	if !exists {
		return turnProgress{Phase: phaseAccepted}, nil
	}
	var p turnProgress
	if err := json.Unmarshal(data, &p); err != nil {
		return turnProgress{}, err
	}
	if p.Phase == "" {
		p.Phase = phaseAccepted
	}
	return p, nil
}

func writeProgress(path string, p turnProgress) error {
	data, err := json.Marshal(p)
	if err != nil {
		return err
	}
	return writeFileAtomic(path, data)
}
