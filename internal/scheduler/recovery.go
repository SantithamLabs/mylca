package scheduler

import (
	"context"
	"errors"
	"fmt"

	"github.com/dkh/mylca/internal/sidecar"
	"github.com/dkh/mylca/internal/store"
)

// Recover rebuilds occupancy from SQLite and reconciles pending acks,
// unfinished reservations/forks/readiness checks, uncertain dispatches, lost
// callbacks, and expired or closed work under the single scheduler owner.
// Retrieval, cancellation, and cleanup proceed even when billing or GitHub
// access is unavailable.
func (s *Scheduler) Recover(ctx context.Context) error {
	select {
	case s.active <- struct{}{}:
		defer func() { <-s.active }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if s.leases != nil {
		handle, err := s.leases.Acquire(ctx)
		if err == nil {
			defer func() { _ = handle.Release(context.Background()) }()
		}
	}
	return s.recoverLocked(ctx, false)
}

func (s *Scheduler) recoverLocked(ctx context.Context, sweep bool) error {
	var failures []error

	// Always drain pending DELETE acknowledgements first (independent of billing/GitHub).
	if err := s.drainPendingAcksLocked(ctx); err != nil {
		failures = append(failures, err)
	}

	running, err := s.state.RunningTurns(ctx)
	if err != nil {
		return errors.Join(append(failures, err)...)
	}

	for _, ct := range running {
		if ctx.Err() != nil {
			break
		}
		if err := s.recoverTurnLocked(ctx, ct); err != nil {
			failures = append(failures, err)
		}
	}
	if sweep {
		now := s.now()
		if err := s.state.MarkInactiveWorkersDormant(ctx, now.Add(-s.cfg.InactiveWorkerTTL), now); err != nil {
			failures = append(failures, err)
		}
	}
	if err := s.deletePendingWorkersLocked(ctx); err != nil {
		failures = append(failures, err)
	}
	return errors.Join(failures...)
}

func (s *Scheduler) deletePendingWorkersLocked(ctx context.Context) error {
	if s.destroyWorker == nil {
		return nil
	}
	pending, err := s.state.PendingWorkerDeletions(ctx, s.now())
	if err != nil {
		return err
	}
	var failures []error
	for _, d := range pending {
		if ctx.Err() != nil {
			return errors.Join(append(failures, ctx.Err())...)
		}
		if err := s.destroyWorker(ctx, d.SpriteName); err != nil {
			failures = append(failures, fmt.Errorf("destroy worker %q: %w", d.SpriteName, err))
			continue
		}
		if _, err := s.state.ClearSpriteName(ctx, d.TaskID, d.SpriteName, d.Generation, s.now()); err != nil {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}

func (s *Scheduler) recoverTurnLocked(ctx context.Context, ct store.ClaimedTurn) error {
	now := s.now().UTC()

	// 1. PR closure or a notice invalidated while provisioning or running.
	if ct.Task.State == "DESTROYED" || ct.Turn.ErrorMessage == "PR_CLOSED" || ct.Turn.ErrorMessage == "CI_RESET" {
		reason := "PR_CLOSED"
		if ct.Turn.ErrorMessage == "CI_RESET" {
			reason = "CI_RESET"
		}
		if ct.Turn.DispatchedAt.IsZero() {
			// Never dispatched to any sidecar: supersede locally. If the destroyed
			// task retains a sprite_name, that pending deletion continues to hold 1 slot.
			_, err := s.state.FinalizeTurn(ctx, ct.Turn.ID, "SUPERSEDED", reason, now)
			if err == nil {
				s.NotifySlotReleased()
			}
			return err
		}
		if ct.Task.SpriteName == "" {
			// Sprite already deleted; finalize locally.
			_, err := s.state.FinalizeTurn(ctx, ct.Turn.ID, "SUPERSEDED", reason, now)
			if err == nil {
				s.NotifySlotReleased()
			}
			return err
		}
		if s.sidecar == nil {
			return nil
		}
		// Retrieve stored result first (independent of billing/GitHub).
		resp, err := s.sidecar.GetResult(ctx, ct.Task.SpriteName, ct.Turn.ID, ct.Turn.Mode)
		if err != nil {
			return errors.Join(err, s.requestCancelLocked(ctx, ct, "SUPERSEDED", reason))
		}
		switch resp.Status {
		case sidecar.ResultReady:
			_, err := s.commitAndAckResultLocked(ctx, ct.Turn.ID, ct.Task.SpriteName, *resp.Result)
			return err
		case sidecar.ResultNotFound, sidecar.ResultAcknowledged:
			_, err := s.state.FinalizeTurn(ctx, ct.Turn.ID, "SUPERSEDED", reason, now)
			if err == nil {
				s.NotifySlotReleased()
			}
			return err
		case sidecar.ResultPending:
			return s.requestCancelLocked(ctx, ct, "SUPERSEDED", reason)
		default:
			return nil
		}
	}

	// 2. Claimed turn interrupted before first dispatch (unfinished reservation, fork, or readiness).
	if ct.Turn.DispatchedAt.IsZero() {
		if s.provisioner == nil || s.sidecar == nil {
			return nil
		}
		// Recheck live bot access and stored fork before resuming provisioning/dispatch.
		if _, reason, err := s.verifyTurnEligibility(ctx, ct.Task, ct.Turn.Mode); err != nil {
			if reason == DeferralGitHubAccessDenied || reason == DeferralGitHubForkDenied || reason == DeferralGitHubPRDenied {
				if requeued, rerr := s.state.RequeueUndispatchedTurn(ctx, ct.Turn.ID); rerr == nil && requeued {
					_ = s.state.RecordTurnDeferral(ctx, store.TurnDeferral{
						TurnID:     ct.Turn.ID,
						Reason:     reason,
						Detail:     err.Error(),
						ObservedAt: now,
					})
					s.NotifySlotReleased()
				}
			}
			return nil
		}
		_, err := s.provisionAndDispatchLocked(ctx, ct)
		return err
	}

	// 3. Dispatched or uncertain turn: ALWAYS retrieve stored results BEFORE resending or cancelling,
	//    even if billing is unavailable or GitHub access was revoked.
	if s.sidecar == nil || ct.Task.SpriteName == "" {
		return nil
	}

	expired := !ct.Turn.DeadlineAt.IsZero() && !now.Before(ct.Turn.DeadlineAt)

	resp, err := s.sidecar.GetResult(ctx, ct.Task.SpriteName, ct.Turn.ID, ct.Turn.Mode)
	if err != nil {
		// Worker unreachable: retain the slot! If expired, also attempt cancel best-effort.
		if expired {
			_ = s.requestCancelLocked(ctx, ct, "FAILED", "turn deadline exceeded")
		}
		return err
	}

	switch resp.Status {
	case sidecar.ResultReady:
		// Completed work (including lost callback or confirmed cancellation/timeout): commit and ack!
		_, err := s.commitAndAckResultLocked(ctx, ct.Turn.ID, ct.Task.SpriteName, *resp.Result)
		return err

	case sidecar.ResultAcknowledged:
		_, err := s.handleAlreadyAcknowledgedLocked(ctx, ct.Turn.ID, ct.Task.SpriteName)
		return err

	case sidecar.ResultPending:
		// Worker already accepted and is running (or terminating): NEVER resend.
		if expired {
			return s.requestCancelLocked(ctx, ct, "FAILED", "turn deadline exceeded")
		}
		return nil

	case sidecar.ResultNotFound:
		// Worker is reachable and confirms it never persisted this turn.
		if expired {
			updated, err := s.state.FinalizeTurn(ctx, ct.Turn.ID, "FAILED", "turn deadline exceeded before worker acceptance", now)
			if err == nil && updated {
				s.NotifySlotReleased()
			}
			return err
		}
		// Unexpired uncertain dispatch: verify live GitHub bot access and stored fork
		// before retrying with the exact original turn ID, Worker, and deadline.
		if _, _, err := s.verifyTurnEligibility(ctx, ct.Task, ct.Turn.Mode); err != nil {
			// Do not resend while GitHub access/fork is revoked or unverifiable.
			return nil
		}
		_, err := s.sendDispatchLocked(ctx, ct.Turn.ID, ct.Task.SpriteName)
		return err

	default:
		return nil
	}
}

func (s *Scheduler) requestCancelLocked(ctx context.Context, ct store.ClaimedTurn, notFoundStatus, notFoundMsg string) error {
	cresp, err := s.sidecar.Cancel(ctx, ct.Task.SpriteName, ct.Turn.ID, ct.Turn.Mode)
	if err != nil {
		// Unconfirmed cancellation: retain RUNNING status and slot.
		return err
	}
	switch cresp.Status {
	case sidecar.CancelCompleted:
		_, err := s.commitAndAckResultLocked(ctx, ct.Turn.ID, ct.Task.SpriteName, *cresp.Result)
		return err
	case sidecar.CancelAcknowledged:
		if notFoundStatus != "SUPERSEDED" {
			_, err := s.handleAlreadyAcknowledgedLocked(ctx, ct.Turn.ID, ct.Task.SpriteName)
			return err
		}
		fallthrough
	case sidecar.CancelNotFound:
		updated, err := s.state.FinalizeTurn(ctx, ct.Turn.ID, notFoundStatus, notFoundMsg, s.now().UTC())
		if err == nil && updated {
			s.NotifySlotReleased()
		}
		return err
	case sidecar.CancelAccepted:
		// Termination requested but not yet confirmed: keep RUNNING and retain slot!
		return nil
	default:
		return nil
	}
}
