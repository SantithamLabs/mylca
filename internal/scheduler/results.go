package scheduler

import (
	"context"
	"database/sql"
	"errors"

	"github.com/dkh/mylca/internal/sidecar"
	"github.com/dkh/mylca/internal/store"
)

// NotifyTurn records a private callback wake hint for turnID and wakes the
// scheduler loop. The callback is treated as a wake signal only.
func (s *Scheduler) NotifyTurn(turnID string) {
	if !sidecar.ValidTurnID(turnID) {
		return
	}
	s.notifyMu.Lock()
	if s.pendingNotifies == nil {
		s.pendingNotifies = make(map[string]struct{})
	}
	s.pendingNotifies[turnID] = struct{}{}
	s.notifyMu.Unlock()
	s.Wake()
}

func (s *Scheduler) takePendingNotifies() []string {
	s.notifyMu.Lock()
	defer s.notifyMu.Unlock()
	if len(s.pendingNotifies) == 0 {
		return nil
	}
	ids := make([]string, 0, len(s.pendingNotifies))
	for id := range s.pendingNotifies {
		ids = append(ids, id)
	}
	clear(s.pendingNotifies)
	return ids
}

// HandleTurnNotify resolves the turn's recorded Worker generation from SQLite,
// fetches GET /internal/v1/turns/{turn_id}/result, commits validated results
// once, and sends DELETE only after commit.
func (s *Scheduler) HandleTurnNotify(ctx context.Context, turnID string) error {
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
	_, err := s.reconcileTurnResultLocked(ctx, turnID)
	return err
}

// DrainPendingAcks retries DELETE acknowledgements for committed turns without
// reapplying their results. Always runs even when billing or GitHub is paused.
func (s *Scheduler) DrainPendingAcks(ctx context.Context) error {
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
	return s.drainPendingAcksLocked(ctx)
}

func (s *Scheduler) drainPendingAcksLocked(ctx context.Context) error {
	if s.sidecar == nil {
		return nil
	}
	acks, err := s.state.ListPendingAcks(ctx)
	if err != nil {
		return err
	}
	var failures []error
	for _, ack := range acks {
		if ctx.Err() != nil {
			break
		}
		if err := s.ackPendingLocked(ctx, ack.TurnID, ack.SpriteName); err != nil {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}

func (s *Scheduler) reconcileTurnResultLocked(ctx context.Context, turnID string) (bool, error) {
	if s.sidecar == nil {
		return false, nil
	}

	// If already committed with an unconfirmed DELETE, retry DELETE directly
	// without refetching or reapplying the result.
	if ack, err := s.state.PendingAckForTurn(ctx, turnID); err == nil {
		return false, s.ackPendingLocked(ctx, ack.TurnID, ack.SpriteName)
	} else if !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}

	ct, err := s.state.TurnWithTask(ctx, turnID)
	if errors.Is(err, store.ErrTurnNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if ct.Turn.Status != "RUNNING" || ct.Task.SpriteName == "" {
		return false, nil
	}

	resp, err := s.sidecar.GetResult(ctx, ct.Task.SpriteName, ct.Turn.ID, ct.Turn.Mode)
	if err != nil {
		return false, err
	}
	switch resp.Status {
	case sidecar.ResultPending, sidecar.ResultNotFound:
		// Still pending or unaccepted: keep RUNNING and do not release slot or send DELETE.
		return false, nil
	case sidecar.ResultAcknowledged:
		return s.handleAlreadyAcknowledgedLocked(ctx, ct.Turn.ID, ct.Task.SpriteName)
	case sidecar.ResultReady:
		return s.commitAndAckResultLocked(ctx, ct.Turn.ID, ct.Task.SpriteName, *resp.Result)
	default:
		return false, nil
	}
}

func (s *Scheduler) commitAndAckResultLocked(ctx context.Context, turnID, spriteName string, res sidecar.TurnResult) (bool, error) {
	applied, err := s.state.CommitTurnResultWithLimit(ctx, turnID, spriteName, store.TurnOutcome{
		TurnID:        res.TurnID,
		Mode:          res.Mode,
		Status:        res.Status,
		Outcome:       res.Outcome,
		PRNumber:      res.PRNumber,
		PushedSHA:     res.PushedSHA,
		SelectedModel: res.SelectedModel,
		CIRepairRan:   res.CIRepairRan,
		Reason:        res.Reason,
		Error:         res.Error,
	}, s.now().UTC(), s.cfg.MaxCIFixAttempts)
	if err != nil {
		// Commit failed: NEVER send DELETE so the Worker preserves result.json.
		if errors.Is(err, store.ErrStaleGeneration) {
			return false, nil
		}
		return false, err
	}
	if applied {
		s.NotifySlotReleased()
	}
	// Only send DELETE after commit succeeded.
	if err := s.ackPendingLocked(ctx, turnID, spriteName); err != nil {
		return applied, err
	}
	return applied, nil
}

func (s *Scheduler) ackPendingLocked(ctx context.Context, turnID, spriteName string) error {
	if s.sidecar == nil {
		return nil
	}
	if err := s.sidecar.Acknowledge(ctx, spriteName, turnID); err != nil {
		return err
	}
	return s.state.DeletePendingAck(ctx, turnID)
}

func (s *Scheduler) handleAlreadyAcknowledgedLocked(ctx context.Context, turnID, spriteName string) (bool, error) {
	_ = spriteName
	updated, err := s.state.FinalizeTurn(ctx, turnID, "FAILED", "turn already acknowledged on worker without committed result", s.now().UTC())
	if err != nil {
		return false, err
	}
	if updated {
		s.NotifySlotReleased()
	}
	return updated, nil
}
