package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/dkh/mylca/internal/billing"
	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/store"
)

const (
	DeferralConcurrencyFull       = "concurrency_full"
	DeferralDormantCleanupPending = "dormant_cleanup_pending"
	DeferralGitHubAccessDenied    = "github_access_denied"
	DeferralGitHubForkDenied      = "github_fork_denied"
	DeferralGitHubPRDenied        = "github_pr_denied"
	DeferralGitHubTransient       = "github_transient_error"

	BillingObservationKey = "last_billing_observation"
)

var defaultBillingBackoff = []time.Duration{
	1 * time.Second,
	2 * time.Second,
	4 * time.Second,
	8 * time.Second,
}

// Admit runs one admission pass under the single scheduler owner, acquiring
// and releasing the local keep-awake lease for the duration of the pass.
func (s *Scheduler) Admit(ctx context.Context) error {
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
	_, err := s.admitLocked(ctx, true)
	return err
}

func (s *Scheduler) admitLocked(ctx context.Context, bypassBillingBackoff bool) (time.Time, error) {
	now := s.now().UTC()
	var nextRetry time.Time

	ready, err := s.state.ReadyTurns(ctx, now)
	if err != nil {
		return time.Time{}, err
	}
	if len(ready) == 0 {
		return s.state.NextReadyAt(ctx, now)
	}

	occupied, err := s.state.OccupiedSlots(ctx)
	if err != nil {
		return time.Time{}, err
	}
	limit := s.cfg.MaxConcurrentWorkers
	if limit <= 0 {
		limit = store.DefaultMaxConcurrentWorkers
	}
	if occupied >= limit {
		obsJSON := encodeJSON(map[string]any{
			"occupied_slots":         occupied,
			"max_concurrent_workers": limit,
		})
		for _, cand := range ready {
			_ = s.state.RecordTurnDeferral(ctx, store.TurnDeferral{
				TurnID:          cand.Turn.ID,
				Reason:          DeferralConcurrencyFull,
				Detail:          fmt.Sprintf("%d of %d worker slots occupied", occupied, limit),
				ObservedAt:      now,
				ObservationJSON: obsJSON,
			})
		}
		return time.Time{}, nil
	}

	var failures []error
	for i, cand := range ready {
		if ctx.Err() != nil {
			break
		}
		if occupied >= limit {
			obsJSON := encodeJSON(map[string]any{
				"occupied_slots":         occupied,
				"max_concurrent_workers": limit,
			})
			for _, rem := range ready[i:] {
				_ = s.state.RecordTurnDeferral(ctx, store.TurnDeferral{
					TurnID:          rem.Turn.ID,
					Reason:          DeferralConcurrencyFull,
					Detail:          fmt.Sprintf("%d of %d worker slots occupied", occupied, limit),
					ObservedAt:      now,
					ObservationJSON: obsJSON,
				})
			}
			break
		}

		// Wait for pending dormant cleanup before claiming or reserving a replacement.
		if cand.Task.State == "DORMANT" && cand.Task.SpriteName != "" {
			_ = s.state.RecordTurnDeferral(ctx, store.TurnDeferral{
				TurnID:     cand.Turn.ID,
				Reason:     DeferralDormantCleanupPending,
				Detail:     "waiting for prior dormant worker cleanup",
				ObservedAt: now,
			})
			continue
		}

		// 1. Live GitHub bot access and stored fork verification outside SQLite transactions.
		up, reason, err := s.verifyTurnEligibility(ctx, cand.Task, cand.Turn.Mode)
		if err != nil {
			_ = s.state.RecordTurnDeferral(ctx, store.TurnDeferral{
				TurnID:     cand.Turn.ID,
				Reason:     reason,
				Detail:     err.Error(),
				ObservedAt: now,
			})
			continue
		}

		// 2. Fresh Fly organization usage check outside SQLite transactions.
		if !bypassBillingBackoff && !s.billingRetryAt.IsZero() && now.Before(s.billingRetryAt) {
			nextRetry = earliestTime(nextRetry, s.billingRetryAt)
			break
		}
		billDec := s.checkBilling(ctx, now)
		obsJSON := encodeJSON(billDec.Observation)
		_ = s.state.RecordSchedulerObservation(ctx, BillingObservationKey, encodeJSON(billDec), now)
		if !billDec.Admitted {
			if billDec.Transient {
				delay := s.billingBackoff[min(s.billingFailures, len(s.billingBackoff)-1)]
				s.billingFailures++
				s.billingRetryAt = now.Add(delay)
				nextRetry = earliestTime(nextRetry, s.billingRetryAt)
			} else {
				// Confirmed budget threshold pause: no backoff polling loop.
				s.billingFailures = 0
				s.billingRetryAt = time.Time{}
			}
			for _, rem := range ready[i:] {
				_ = s.state.RecordTurnDeferral(ctx, store.TurnDeferral{
					TurnID:          rem.Turn.ID,
					Reason:          billDec.Reason,
					Detail:          billingDetail(billDec),
					ObservedAt:      now,
					ObservationJSON: obsJSON,
				})
			}
			break
		}
		s.billingFailures = 0
		s.billingRetryAt = time.Time{}

		// 3. Atomic SQLite claim rechecking task state, recorded identities, turn
		// eligibility, and concurrency limit in one write transaction.
		claimed, err := s.state.ClaimTurn(ctx, cand.Turn.ID, cand.Task, up.FullName(), limit, now)
		if errors.Is(err, store.ErrCapacityFull) {
			occupied = limit
			_ = s.state.RecordTurnDeferral(ctx, store.TurnDeferral{
				TurnID:     cand.Turn.ID,
				Reason:     DeferralConcurrencyFull,
				Detail:     "worker concurrency limit reached during claim",
				ObservedAt: now,
			})
			break
		}
		if errors.Is(err, store.ErrTurnNotClaimable) {
			// Task closed, renamed, or another turn started concurrently; skip safely.
			continue
		}
		if err != nil {
			failures = append(failures, err)
			continue
		}
		occupied++

		if s.onAdmitted != nil {
			if err := s.onAdmitted(ctx, claimed); err != nil {
				failures = append(failures, err)
			}
		} else if s.provisioner != nil && s.sidecar != nil {
			if _, err := s.provisionAndDispatchLocked(ctx, claimed); err != nil {
				failures = append(failures, err)
			}
		}
	}

	if future, err := s.state.NextReadyAt(ctx, now); err == nil {
		nextRetry = earliestTime(nextRetry, future)
	}
	return nextRetry, errors.Join(failures...)
}

func (s *Scheduler) verifyTurnEligibility(ctx context.Context, task store.Task, mode string) (github.Repository, string, error) {
	checkCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	api, err := github.Connect(checkCtx, s.gateway, s.cfg)
	if err != nil {
		return github.Repository{}, DeferralGitHubTransient, err
	}
	up, err := api.VerifyUpstream(checkCtx, task.RepoID)
	if err != nil {
		var denied github.Denied
		if errors.As(err, &denied) {
			return github.Repository{}, DeferralGitHubAccessDenied, err
		}
		return github.Repository{}, DeferralGitHubTransient, err
	}
	reactivatingPR := task.PRNumber > 0 && (task.State == "DORMANT" || task.State == "PROVISIONING" && task.Generation > 1)
	if mode == "CODE" || reactivatingPR && task.ForkRepoID > 0 {
		if task.ForkRepoID <= 0 {
			return github.Repository{}, DeferralGitHubForkDenied, github.Denied("missing stored fork identity")
		}
		if _, err := api.VerifyFork(checkCtx, up, task.ForkRepoID, ""); err != nil {
			var denied github.Denied
			if errors.As(err, &denied) {
				return github.Repository{}, DeferralGitHubForkDenied, err
			}
			return github.Repository{}, DeferralGitHubTransient, err
		}
	}
	if reactivatingPR {
		if err := api.VerifyOpenPR(checkCtx, up, task.PRNumber, task.ForkRepoID, task.BranchName); err != nil {
			var denied github.Denied
			if errors.As(err, &denied) {
				return github.Repository{}, DeferralGitHubPRDenied, err
			}
			return github.Repository{}, DeferralGitHubTransient, err
		}
	}
	return up, "", nil
}

func (s *Scheduler) checkBilling(ctx context.Context, now time.Time) billing.Decision {
	if s.billing == nil {
		return billing.Decision{
			Admitted:  false,
			Reason:    billing.ReasonBillingUnconfigured,
			Transient: true,
			Observation: billing.Observation{
				Organization:   s.cfg.FlyOrg,
				ThresholdCents: s.cfg.FlyMonthlyBudgetCents,
				ObservedAt:     now,
			},
		}
	}
	return s.billing.Check(ctx)
}

func billingDetail(d billing.Decision) string {
	switch d.Reason {
	case billing.ReasonBudgetReached:
		if d.Observation.UsageCents != nil {
			return fmt.Sprintf("organization usage %d cents reached threshold %d cents",
				*d.Observation.UsageCents, d.Observation.ThresholdCents)
		}
		return "organization usage reached configured threshold"
	case billing.ReasonBillingUnconfigured:
		return "Fly organization billing adapter not configured"
	case billing.ReasonBillingUnavailable:
		return "Fly organization billing usage unavailable"
	case billing.ReasonOrganizationMismatch:
		return "Fly billing usage organization mismatch"
	case billing.ReasonInvalidPeriod:
		return "Fly billing usage period invalid or expired"
	default:
		return "Fly billing usage response invalid"
	}
}

func encodeJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func earliestTime(a, b time.Time) time.Time {
	if a.IsZero() {
		return b
	}
	if b.IsZero() {
		return a
	}
	if b.Before(a) {
		return b
	}
	return a
}
