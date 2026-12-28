package scheduler

import (
	"context"
	"errors"

	"github.com/dkh/mylca/internal/sidecar"
	"github.com/dkh/mylca/internal/store"
)

// WorkerProvisioner prepares a reserved Worker Sprite before dispatch.
type WorkerProvisioner interface {
	EnsureReady(ctx context.Context, st *store.Store, res store.WorkerReservation) error
}

// DispatchTurn provisions (or verifies) the task's Worker, persists the frozen
// first-dispatch timestamp and absolute deadline, and sends the turn over
// .sprite.internal.
func (s *Scheduler) DispatchTurn(ctx context.Context, turnID string) (sidecar.DispatchOutcome, error) {
	select {
	case s.active <- struct{}{}:
		defer func() { <-s.active }()
	case <-ctx.Done():
		return sidecar.DispatchOutcome{}, ctx.Err()
	}
	if s.leases != nil {
		handle, err := s.leases.Acquire(ctx)
		if err == nil {
			defer func() { _ = handle.Release(context.Background()) }()
		}
	}
	ct, err := s.state.TurnWithTask(ctx, turnID)
	if err != nil {
		return sidecar.DispatchOutcome{}, err
	}
	return s.provisionAndDispatchLocked(ctx, ct)
}

func (s *Scheduler) provisionAndDispatchLocked(ctx context.Context, ct store.ClaimedTurn) (sidecar.DispatchOutcome, error) {
	if s.provisioner == nil || s.sidecar == nil {
		return sidecar.DispatchOutcome{}, errors.New("worker provisioner and sidecar client are required for dispatch")
	}

	now := s.now().UTC()
	res, err := s.state.ReserveWorker(ctx, ct.Task.ID, now)
	if err != nil {
		return sidecar.DispatchOutcome{}, err
	}
	if err := s.provisioner.EnsureReady(ctx, s.state, res); err != nil {
		return sidecar.DispatchOutcome{}, err
	}

	return s.sendDispatchLocked(ctx, ct.Turn.ID, res.SpriteName)
}

func (s *Scheduler) sendDispatchLocked(ctx context.Context, turnID, spriteName string) (sidecar.DispatchOutcome, error) {
	ready, err := s.state.PrepareDispatch(ctx, turnID, spriteName, s.cfg.TurnTimeout, s.now().UTC())
	if err != nil {
		return sidecar.DispatchOutcome{}, err
	}

	model := ready.Task.ModelAlias
	if ready.Turn.Mode == "NOTICE" {
		model = ""
	}
	req := sidecar.DispatchRequest{
		TurnID:     ready.Turn.ID,
		Mode:       ready.Turn.Mode,
		Model:      model,
		Event:      ready.Turn.Event,
		DeadlineAt: ready.Turn.DeadlineAt,
	}

	outcome, err := s.sidecar.Dispatch(ctx, spriteName, req)
	if err != nil {
		// Ambiguous send: keep turn RUNNING under its original ID, deadline and slot.
		return sidecar.DispatchOutcome{}, err
	}
	switch outcome.Status {
	case sidecar.DispatchAccepted:
		return outcome, nil
	case sidecar.DispatchCompleted:
		if s.onCompletedResult != nil && outcome.Result != nil {
			if err := s.onCompletedResult(ctx, ready.Turn.ID, spriteName, *outcome.Result); err != nil {
				return outcome, err
			}
		}
		return outcome, nil
	case sidecar.DispatchAcknowledged:
		if s.onAlreadyAcked != nil {
			if err := s.onAlreadyAcked(ctx, ready.Turn.ID, spriteName); err != nil {
				return outcome, err
			}
		}
		return outcome, nil
	default:
		return outcome, errors.New("worker rejected turn dispatch with conflict")
	}
}
