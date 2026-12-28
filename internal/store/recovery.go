package store

import (
	"context"
	"fmt"
)

// RunningTurns lists all currently RUNNING turns with their task snapshots in
// chronological order for startup and sweep recovery (including destroyed tasks
// whose cancellation has not yet been confirmed).
func (s *Store) RunningTurns(ctx context.Context) ([]ClaimedTurn, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+turnColumns+`, `+joinedTaskColumns+`
		FROM turns t
		JOIN tasks tk ON tk.id = t.task_id
		WHERE t.status = 'RUNNING'
		ORDER BY COALESCE(t.started_at, t.queued_at) ASC, t.rowid ASC`)
	if err != nil {
		return nil, fmt.Errorf("list running turns for recovery: %w", err)
	}
	defer rows.Close()

	var out []ClaimedTurn
	for rows.Next() {
		ct, err := scanTurnAndTask(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, ct)
	}
	return out, rows.Err()
}

// RequeueUndispatchedTurn returns a RUNNING turn that was never dispatched
// (dispatched_at IS NULL) back to QUEUED in its original queue order, releasing
// its slot without starting a deadline.
func (s *Store) RequeueUndispatchedTurn(ctx context.Context, turnID string) (bool, error) {
	var requeued bool
	err := s.WithWriteTx(ctx, func(tx *Tx) error {
		res, err := tx.sql.ExecContext(ctx, `UPDATE turns
			SET status = 'QUEUED', started_at = NULL
			WHERE id = ? AND status = 'RUNNING' AND dispatched_at IS NULL`,
			turnID)
		if err != nil {
			return fmt.Errorf("requeue undispatched turn: %w", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		requeued = n == 1
		return nil
	})
	return requeued, err
}
