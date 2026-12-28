package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

const DefaultTurnTimeout = 20 * time.Minute

var (
	ErrTurnNotFound      = errors.New("turn not found")
	ErrDispatchCancelled = errors.New("turn cancelled or worker changed before dispatch")
)

// PrepareDispatch rechecks that turnID is still RUNNING on expectedSpriteName
// and has not been cancelled. Before the first dispatch attempt, it freezes
// dispatched_at, deadline_at (using timeout or the 20m default), and canonical
// target IDs in payload_json. Subsequent retries preserve the original
// dispatched_at, deadline_at, and payload unchanged even if timeout changes.
func (s *Store) PrepareDispatch(ctx context.Context, turnID, expectedSpriteName string, timeout time.Duration, now time.Time) (ClaimedTurn, error) {
	if turnID == "" || expectedSpriteName == "" {
		return ClaimedTurn{}, ErrDispatchCancelled
	}
	if timeout <= 0 {
		timeout = DefaultTurnTimeout
	}

	var prepared ClaimedTurn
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

		if ct.Turn.Status != "RUNNING" || ct.Turn.ErrorMessage == "PR_CLOSED" || ct.Turn.ErrorMessage == "CI_RESET" {
			return ErrDispatchCancelled
		}
		if ct.Task.State != "ACTIVE" || ct.Task.SpriteName != expectedSpriteName {
			return ErrDispatchCancelled
		}

		// Preserve original dispatched_at, deadline_at, and frozen payload across retries.
		if !ct.Turn.DispatchedAt.IsZero() && !ct.Turn.DeadlineAt.IsZero() {
			prepared = ct
			return nil
		}

		dispatchedAt := now.UTC()
		deadlineAt := dispatchedAt.Add(timeout)

		ev := ct.Turn.Event
		ev.RepoID = ct.Task.RepoID
		ev.RepoFullName = ct.Task.RepoFullName
		if ct.Task.BaseRef != "" && len(ev.CIFailures) == 0 {
			ev.BaseRef = ct.Task.BaseRef
		}
		switch ct.Turn.Mode {
		case "CODE":
			if ct.Task.ForkRepoID <= 0 {
				return errors.New("coding turn missing stored fork_repo_id")
			}
			ev.ForkRepoID = ct.Task.ForkRepoID
			if ct.Task.IssueNumber > 0 {
				ev.IssueNumber = ct.Task.IssueNumber
			}
			if ct.Task.PRNumber > 0 {
				ev.PRNumber = ct.Task.PRNumber
			}
		case "REVIEW", "REPLY":
			ev.PRNumber = ct.Task.PRNumber
			ev.IssueNumber = 0
			ev.ForkRepoID = 0
		case "NOTICE":
			ev.IssueNumber = ct.Task.IssueNumber
			ev.ForkRepoID = ct.Task.ForkRepoID
			ev.PRNumber = ct.Task.PRNumber
		}
		if len(ev.ReviewCommentIDs) == 0 {
			ev.ReviewCommentIDs = nil
		}

		payload, err := json.Marshal(ev)
		if err != nil {
			return fmt.Errorf("encode frozen dispatch payload: %w", err)
		}

		res, err := tx.sql.ExecContext(ctx, `UPDATE turns
			SET dispatched_at = ?, deadline_at = ?, payload_json = ?
			WHERE id = ? AND status = 'RUNNING' AND dispatched_at IS NULL`,
			timestamp(dispatchedAt), timestamp(deadlineAt), string(payload), turnID)
		if err != nil {
			return fmt.Errorf("persist turn dispatch timestamps: %w", err)
		}
		if n, err := res.RowsAffected(); err != nil || n != 1 {
			return ErrDispatchCancelled
		}

		ct.Turn.DispatchedAt = dispatchedAt
		ct.Turn.DeadlineAt = deadlineAt
		ct.Turn.Event = ev
		prepared = ct
		return nil
	})
	if err != nil {
		return ClaimedTurn{}, err
	}
	return prepared, nil
}

// TurnWithTask reads a single turn and its current task snapshot by turn ID.
func (s *Store) TurnWithTask(ctx context.Context, turnID string) (ClaimedTurn, error) {
	ct, err := scanTurnAndTask(s.db.QueryRowContext(ctx,
		`SELECT `+turnColumns+`, `+joinedTaskColumns+`
		 FROM turns t JOIN tasks tk ON tk.id = t.task_id
		 WHERE t.id = ?`, turnID))
	if errors.Is(err, sql.ErrNoRows) {
		return ClaimedTurn{}, ErrTurnNotFound
	}
	return ct, err
}
