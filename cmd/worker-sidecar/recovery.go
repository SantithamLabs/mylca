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
	Phase          turnPhase       `json:"phase"`
	ConversationID string          `json:"conversation_id,omitempty"`
	RunID          string          `json:"run_id,omitempty"`
	AgentOutput    json.RawMessage `json:"agent_output,omitempty"`
	CancelReason   string          `json:"cancel_reason,omitempty"`
	UpdatedAt      time.Time       `json:"updated_at"`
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
		if outcomeExists && !json.Valid(outcomeBytes) {
			return fmt.Errorf("corrupt stored outcome for %s", name)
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
		s.mu.Lock()
		s.activeTurn = p.turn.TurnID
		s.mu.Unlock()

		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			defer func() {
				if handle != nil {
					_ = handle.Release(context.Background())
				}
				s.clearActiveTurn(p.turn.TurnID)
			}()
			s.deliverDurableOutcome(s.baseCtx, p.turn, p.dir, p.outcomeBytes)
		}()
		return nil
	}

	// Route expired or cancelling unfinished turns directly to termination handling
	// without reacquiring a keep-awake lease for renewal.
	if p.progress.Phase == phaseCancelling || !p.turn.DeadlineAt.After(s.now().UTC()) {
		reason := p.progress.CancelReason
		if p.progress.Phase != phaseCancelling || reason == "" {
			if p.progress.Phase == phaseCancelling {
				reason = "CANCELLED"
			} else {
				reason = "EXPIRED"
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

		s.mu.Lock()
		s.activeTurn = p.turn.TurnID
		s.mu.Unlock()

		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.runTermination(s.baseCtx, p.turn, p.progress, nil, reason)
		}()
		return nil
	}

	// Unfinished turn still within its original deadline: reacquire local lease
	// synchronously before accepting new HTTP work, then resume from saved phase.
	handle, err := s.leases.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("reacquire lease for %s: %w", p.turn.TurnID, err)
	}

	s.mu.Lock()
	s.activeTurn = p.turn.TurnID
	s.mu.Unlock()

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.runWorkflow(s.baseCtx, p.turn, p.needsGit, p.progress, nil, handle, p.dir, true)
	}()
	return nil
}

func (s *sidecar) clearActiveTurn(turnID string) {
	s.mu.Lock()
	if s.activeTurn == turnID {
		s.activeTurn = ""
	}
	s.mu.Unlock()
}

func (s *sidecar) hasStructuredWorkflow() bool {
	return s.agent != nil || s.publisher != nil || s.deliverer != nil || s.terminator != nil
}

// runWorkflow drives a turn from its current durable phase to completion or termination.
// When recovered is true, any prompt-submitting or publishing phase reconciles external
// state before issuing a write so neither prompts nor GitHub writes are duplicated.
func (s *sidecar) runWorkflow(
	ctx context.Context,
	turn dispatch,
	needsGit bool,
	progress turnProgress,
	access *github.WorkerAccess,
	handle *lease.Handle,
	dir string,
	recovered bool,
) {
	releaseAtEnd := true
	clearAtEnd := true
	defer func() {
		if releaseAtEnd && handle != nil {
			_ = handle.Release(context.Background())
		}
		if clearAtEnd {
			s.clearActiveTurn(turn.TurnID)
		}
	}()

	if s.runTurn != nil {
		s.runTurn(ctx, turnExecution{
			Dispatch: turn,
			Access:   access,
			Lease:    handle,
			TurnDir:  dir,
			Progress: progress,
		})
		return
	}
	if !s.hasStructuredWorkflow() {
		return
	}

	progressPath := filepath.Join(dir, progressFileName)
	outcomePath := filepath.Join(dir, outcomeFileName)
	startedPhase := progress.Phase

	saveProgress := func(p turnProgress) error {
		p.UpdatedAt = s.now().UTC()
		if err := writeProgress(progressPath, p); err != nil {
			return err
		}
		progress = p
		return nil
	}

	checkExpired := func() bool {
		if !turn.DeadlineAt.After(s.now().UTC()) {
			if handle != nil {
				handle.StopRenewal()
			}
			_ = saveProgress(turnProgress{
				Phase:          phaseCancelling,
				ConversationID: progress.ConversationID,
				RunID:          progress.RunID,
				AgentOutput:    progress.AgentOutput,
				CancelReason:   "EXPIRED",
			})
			releaseAtEnd = false
			clearAtEnd = false
			s.runTermination(ctx, turn, progress, handle, "EXPIRED")
			return true
		}
		return false
	}

	// Step 1: Agent conversation phase (skipped for model-free NOTICE turns).
	if turn.Mode != "NOTICE" && (progress.Phase == phaseAccepted || progress.Phase == phasePromptSubmitting || progress.Phase == phasePromptRunning) {
		if s.agent == nil {
			return
		}

		// Reconcile or submit prompt without ever appending a duplicate copy.
		for progress.Phase == phaseAccepted || progress.Phase == phasePromptSubmitting {
			if ctx.Err() != nil {
				return
			}
			if checkExpired() {
				return
			}

			if progress.Phase == phaseAccepted {
				next := progress
				next.Phase = phasePromptSubmitting
				if err := saveProgress(next); err != nil {
					return
				}
				insp, err := s.agent.SubmitPrompt(ctx, turn, progress)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					// Response was ambiguous: stay in PROMPT_SUBMITTING and inspect
					// conversation state on the next iteration before deciding.
					if !s.waitRetry(ctx) {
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
				if ctx.Err() != nil {
					return
				}
				if !s.waitRetry(ctx) {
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
					if ctx.Err() != nil {
						return
					}
					if !s.waitRetry(ctx) {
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
					return
				}
			}
		}

		// Wait for the confirmed active run to finish without ever resubmitting.
		needInspectRun := recovered && startedPhase == phasePromptRunning
		for progress.Phase == phasePromptRunning {
			if ctx.Err() != nil {
				return
			}
			if checkExpired() {
				return
			}

			if needInspectRun {
				insp, err := s.agent.InspectPrompt(ctx, turn, progress)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					if !s.waitRetry(ctx) {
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
						return
					}
					continue
				}
			}

			output, err := s.agent.WaitRun(ctx, turn, progress)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				needInspectRun = true // Re-inspect run status before waiting again.
				if !s.waitRetry(ctx) {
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
	var outcomeBytes []byte
	if progress.Phase == phasePublishing {
		if s.publisher == nil {
			return
		}
		mustReconcile := recovered && startedPhase == phasePublishing
		for progress.Phase == phasePublishing {
			if ctx.Err() != nil {
				return
			}
			if checkExpired() {
				return
			}

			if access == nil {
				var err error
				access, err = github.ConnectWorker(ctx, s.gateway, s.cfg, needsGit)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					if !s.waitRetry(ctx) {
						return
					}
					continue
				}
			}

			if mustReconcile {
				rec, err := s.publisher.Reconcile(ctx, turn, access, progress)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					access = nil // Rediscover Connectors on retry in case of rotation/outage.
					if !s.waitRetry(ctx) {
						return
					}
					continue
				}
				switch rec.Status {
				case PublishConfirmed:
					if !json.Valid(rec.Outcome) {
						if !s.waitRetry(ctx) {
							return
						}
						continue
					}
					outcomeBytes = rec.Outcome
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
						return
					}
					continue
				}
			}

			out, err := s.publisher.Publish(ctx, turn, access, progress)
			if err != nil || !json.Valid(out) {
				if ctx.Err() != nil {
					return
				}
				// Ambiguous publication failure: reconcile on next iteration before retrying.
				mustReconcile = true
				access = nil
				if !s.waitRetry(ctx) {
					return
				}
				continue
			}

			outcomeBytes = out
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

	// Step 3: Outcome is durable -> atomically publish result.json and deliver.
	if progress.Phase == phaseOutcomeStored {
		if len(outcomeBytes) == 0 {
			var exists bool
			var err error
			outcomeBytes, exists, err = readOptionalFile(outcomePath)
			if err != nil || !exists || !json.Valid(outcomeBytes) {
				return
			}
		}
		s.deliverDurableOutcome(ctx, turn, dir, outcomeBytes)
	}
}

func (s *sidecar) deliverDurableOutcome(ctx context.Context, turn dispatch, dir string, outcomeBytes []byte) {
	resultPath := filepath.Join(dir, resultFileName)
	existing, exists, err := readOptionalFile(resultPath)
	if err != nil {
		return
	}
	if !exists {
		if err := writeFileAtomic(resultPath, outcomeBytes); err != nil {
			return
		}
		existing = outcomeBytes
	}
	if s.deliverer != nil && ctx.Err() == nil {
		_ = s.deliverer.Deliver(ctx, turn.TurnID, existing)
	}
}

func (s *sidecar) runTermination(ctx context.Context, turn dispatch, progress turnProgress, handle *lease.Handle, reason string) {
	if s.terminator != nil {
		if err := s.terminator.Terminate(ctx, turn, progress, reason); err != nil {
			// Termination is uncertain: keep activeTurn set to block workspace reuse
			// and stop lease renewal without releasing until recovery confirms exit.
			if handle != nil {
				handle.StopRenewal()
			}
			return
		}
	}
	if handle != nil {
		_ = handle.Release(context.Background())
	}
	s.clearActiveTurn(turn.TurnID)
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
