package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

var (
	ErrStaleGeneration = errors.New("result does not match the task's recorded worker generation")
	ErrResultMismatch  = errors.New("turn result conflicts with durable turn or task state")
)

// TurnOutcome contains the validated fields applied atomically to SQLite when
// a Worker turn completes or fails.
type TurnOutcome struct {
	TurnID        string
	Mode          string
	Status        string // COMPLETED | FAILED | TIMED_OUT | CANCELLED
	Outcome       string
	PRNumber      int
	PushedSHA     string
	SelectedModel string
	CIRepairRan   bool
	Reason        string
	Error         string
}

// PendingAck records a committed turn whose DELETE acknowledgement still needs
// to be confirmed on its recorded Worker generation.
type PendingAck struct {
	TurnID     string
	SpriteName string
	CreatedAt  time.Time
}

// CommitTurnResult atomically applies a validated Worker outcome once and
// records a pending DELETE acknowledgement in the same SQLite write transaction.
//
// Invariants:
//   - Already terminal turns return applied=false, nil without reapplying changes.
//   - Mismatched sprite names return ErrStaleGeneration.
//   - Late results on DESTROYED tasks finalize the RUNNING turn and queue the
//     acknowledgement WITHOUT reviving or mutating the destroyed task.
//   - Original issue_number is always preserved when linking a PR.
func (s *Store) CommitTurnResult(ctx context.Context, turnID, spriteName string, out TurnOutcome, now time.Time) (bool, error) {
	return s.CommitTurnResultWithLimit(ctx, turnID, spriteName, out, now, 3)
}

// CommitTurnResultWithLimit uses the scheduler's configured per-PR attempt limit.
func (s *Store) CommitTurnResultWithLimit(ctx context.Context, turnID, spriteName string, out TurnOutcome, now time.Time, limit int64) (bool, error) {
	if turnID == "" || spriteName == "" || out.TurnID != turnID {
		return false, ErrResultMismatch
	}
	var dbStatus, errMsg string
	switch out.Status {
	case "COMPLETED":
		dbStatus = "COMPLETED"
	case "FAILED", "TIMED_OUT", "CANCELLED":
		dbStatus = "FAILED"
		errMsg = strings.TrimSpace(out.Error)
		if errMsg == "" {
			errMsg = out.Status
		}
	default:
		return false, fmt.Errorf("%w: invalid status %q", ErrResultMismatch, out.Status)
	}

	var applied bool
	nowTS := timestamp(now)
	err := s.WithWriteTx(ctx, func(tx *Tx) error {
		ct, err := scanTurnAndTask(tx.sql.QueryRowContext(ctx,
			`SELECT `+turnColumns+`, `+joinedTaskColumns+`
			 FROM turns t JOIN tasks tk ON tk.id = t.task_id
			 WHERE t.id = ?`, turnID))
		if errors.Is(err, sql.ErrNoRows) {
			return ErrTurnNotFound
		}
		if err != nil {
			return err
		}
		if ct.Turn.Mode != out.Mode {
			return fmt.Errorf("%w: mode %q != %q", ErrResultMismatch, out.Mode, ct.Turn.Mode)
		}
		// Already finalized: idempotent no-op (never reapply CI or task mutations).
		if ct.Turn.Status != "RUNNING" {
			applied = false
			return nil
		}
		// Enforce exact recorded Worker generation.
		if ct.Task.SpriteName == "" || ct.Task.SpriteName != spriteName {
			return ErrStaleGeneration
		}

		if ct.Task.State == "DESTROYED" {
			// Finalize the turn and record pending DELETE, but NEVER revive or
			// mutate the destroyed task's state, PR linkage, model, SHA or CI fields.
			finalErr := errMsg
			if ct.Turn.ErrorMessage == "PR_CLOSED" {
				finalErr = "PR_CLOSED"
			}
			res, err := tx.sql.ExecContext(ctx, `UPDATE turns
				SET status = ?, finished_at = ?, error_message = NULLIF(?, '')
				WHERE id = ? AND status = 'RUNNING'`,
				dbStatus, nowTS, finalErr, turnID)
			if err != nil {
				return fmt.Errorf("finalize turn on destroyed task: %w", err)
			}
			if n, err := res.RowsAffected(); err != nil || n != 1 {
				applied = false
				return nil
			}
			if _, err := tx.sql.ExecContext(ctx, `INSERT INTO pending_acks (turn_id, sprite_name, created_at)
				VALUES (?, ?, ?) ON CONFLICT(turn_id) DO NOTHING`, turnID, spriteName, nowTS); err != nil {
				return fmt.Errorf("record pending ack for destroyed task: %w", err)
			}
			if _, err := tx.sql.ExecContext(ctx, `DELETE FROM turn_deferrals WHERE turn_id = ?`, turnID); err != nil {
				return err
			}
			applied = true
			return nil
		}

		// Validate PR linkage before mutating anything.
		newPR := ct.Task.PRNumber
		isBotPR := ct.Task.IsBotAuthoredPR
		if out.PRNumber > 0 && ct.Task.IssueNumber > 0 {
			if ct.Task.PRNumber != 0 && ct.Task.PRNumber != out.PRNumber {
				return fmt.Errorf("%w: conflicting PR %d vs %d", ErrResultMismatch, out.PRNumber, ct.Task.PRNumber)
			}
			newPR = out.PRNumber
			isBotPR = true
		}

		newSHA := ct.Task.LastPushedSHA
		if out.Status == "COMPLETED" && out.Mode == "CODE" && out.Outcome == "PUSHED" {
			newSHA = out.PushedSHA
		}

		newModel := ct.Task.ModelAlias
		if out.SelectedModel != "" && out.Mode != "NOTICE" {
			newModel = out.SelectedModel
		}

		ciDelta := 0
		if out.CIRepairRan && out.Mode == "CODE" {
			ciDelta = 1
		}
		ciNotified := 0
		if out.Status == "COMPLETED" && out.Mode == "NOTICE" && out.Outcome == "NOTIFIED" {
			ciNotified = 1
		}

		res, err := tx.sql.ExecContext(ctx, `UPDATE turns
			SET status = ?, finished_at = ?, error_message = NULLIF(?, '')
			WHERE id = ? AND status = 'RUNNING'`,
			dbStatus, nowTS, errMsg, turnID)
		if err != nil {
			return fmt.Errorf("commit turn status: %w", err)
		}
		if n, err := res.RowsAffected(); err != nil || n != 1 {
			applied = false
			return nil
		}

		// Preserve issue_number untouched while updating activity, PR, SHA, model and CI state.
		if _, err := tx.sql.ExecContext(ctx, `UPDATE tasks
			SET pr_number = NULLIF(?1, 0),
			    is_bot_authored_pr = ?2,
			    last_pushed_sha = NULLIF(?3, ''),
			    model_alias = ?4,
			    ci_fix_attempts = ci_fix_attempts + ?5,
			    ci_pause_notified = CASE WHEN ?6 = 1 AND EXISTS (SELECT 1 FROM ci_pauses WHERE task_id=?8 AND notice_id=?10) THEN 1 ELSE ci_pause_notified END,
			    last_active_at = ?7,
			    updated_at = ?7
			WHERE id = ?8 AND state != 'DESTROYED' AND sprite_name = ?9`,
			newPR, isBotPR, newSHA, newModel, ciDelta, ciNotified, nowTS, ct.Task.ID, spriteName, turnID); err != nil {
			return fmt.Errorf("apply turn outcome to task: %w", err)
		}

		if ciDelta != 0 {
			if err := tx.AdvanceCI(ctx, ct.Task.ID); err != nil {
				return err
			}
			ct.Task.PRNumber = newPR
			if err := tx.pauseCI(ctx, ct.Task, turnID, limit, now); err != nil {
				return err
			}
		}
		if newSHA != "" && newSHA != ct.Task.LastPushedSHA {
			if err := tx.scheduleCI(ctx, ct.Task.ID, now); err != nil {
				return err
			}
		}
		if _, err := tx.sql.ExecContext(ctx, `INSERT INTO pending_acks (turn_id, sprite_name, created_at)
			VALUES (?, ?, ?) ON CONFLICT(turn_id) DO NOTHING`, turnID, spriteName, nowTS); err != nil {
			return fmt.Errorf("record pending ack: %w", err)
		}
		if _, err := tx.sql.ExecContext(ctx, `DELETE FROM turn_deferrals WHERE turn_id = ?`, turnID); err != nil {
			return err
		}

		applied = true
		return nil
	})
	if err != nil {
		return false, err
	}
	return applied, nil
}

// PendingAckForTurn reads any pending DELETE acknowledgement for turnID.
func (s *Store) PendingAckForTurn(ctx context.Context, turnID string) (PendingAck, error) {
	var ack PendingAck
	var created string
	err := s.db.QueryRowContext(ctx,
		`SELECT turn_id, sprite_name, created_at FROM pending_acks WHERE turn_id = ?`, turnID).
		Scan(&ack.TurnID, &ack.SpriteName, &created)
	if err != nil {
		return PendingAck{}, err
	}
	ack.CreatedAt, err = parseRequiredTimestamp(created)
	return ack, err
}

// ListPendingAcks returns all committed turns waiting for Worker DELETE acknowledgement.
func (s *Store) ListPendingAcks(ctx context.Context) ([]PendingAck, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT turn_id, sprite_name, created_at FROM pending_acks ORDER BY created_at ASC, rowid ASC`)
	if err != nil {
		return nil, fmt.Errorf("list pending acks: %w", err)
	}
	defer rows.Close()

	var out []PendingAck
	for rows.Next() {
		var ack PendingAck
		var created string
		if err := rows.Scan(&ack.TurnID, &ack.SpriteName, &created); err != nil {
			return nil, err
		}
		ack.CreatedAt, err = parseRequiredTimestamp(created)
		if err != nil {
			return nil, err
		}
		out = append(out, ack)
	}
	return out, rows.Err()
}

// DeletePendingAck removes a pending acknowledgement after confirmed DELETE.
func (s *Store) DeletePendingAck(ctx context.Context, turnID string) error {
	return s.WithWriteTx(ctx, func(tx *Tx) error {
		_, err := tx.sql.ExecContext(ctx, `DELETE FROM pending_acks WHERE turn_id = ?`, turnID)
		return err
	})
}

// FinalizeTurn marks a still-RUNNING turn terminal (e.g. after 410 Gone,
// confirmed non-acceptance past deadline, or PR closure before dispatch) and
// removes any pending acknowledgement.
func (s *Store) FinalizeTurn(ctx context.Context, turnID, status, errMsg string, now time.Time) (bool, error) {
	if status != "FAILED" && status != "SUPERSEDED" {
		return false, fmt.Errorf("invalid finalize status %q", status)
	}
	var updated bool
	err := s.WithWriteTx(ctx, func(tx *Tx) error {
		res, err := tx.sql.ExecContext(ctx, `UPDATE turns
			SET status = ?, finished_at = ?, error_message = NULLIF(?, '')
			WHERE id = ? AND status = 'RUNNING'`,
			status, timestamp(now), errMsg, turnID)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		updated = n == 1
		if _, err := tx.sql.ExecContext(ctx, `DELETE FROM pending_acks WHERE turn_id = ?`, turnID); err != nil {
			return err
		}
		_, err = tx.sql.ExecContext(ctx, `DELETE FROM turn_deferrals WHERE turn_id = ?`, turnID)
		return err
	})
	return updated, err
}

// TaskCIState returns the durable CI repair counter and pause notice flag for taskID.
func (s *Store) TaskCIState(ctx context.Context, taskID string) (attempts int, pauseNotified bool, err error) {
	err = s.db.QueryRowContext(ctx,
		`SELECT ci_fix_attempts, ci_pause_notified FROM tasks WHERE id = ?`, taskID).
		Scan(&attempts, &pauseNotified)
	return attempts, pauseNotified, err
}
