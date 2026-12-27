package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/dkh/mylca/internal/github"
)

// RecordDelivery commits an accepted webhook and any PR closure together.
// It returns true only after a new delivery commits. A duplicate returns false, nil.
func (s *Store) RecordDelivery(ctx context.Context, event github.Event, receivedAt time.Time) (bool, error) {
	if event.DeliveryID == "" {
		return false, errors.New("missing GitHub delivery ID")
	}
	payload, err := json.Marshal(event)
	if err != nil {
		return false, fmt.Errorf("encode normalized delivery: %w", err)
	}
	received := timestamp(receivedAt)

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin delivery transaction: %w", err)
	}
	defer tx.Rollback()

	// Claim the delivery before looking up a task. A replay may arrive after a
	// replacement task has acquired the same PR number.
	result, err := tx.ExecContext(ctx, `INSERT INTO inbox
		(delivery_id, repo_id, event_type, payload_json, received_at)
		VALUES (?, ?, ?, ?, ?) ON CONFLICT(delivery_id) DO NOTHING`,
		event.DeliveryID, event.RepoID, event.EventType, string(payload), received)
	if err != nil {
		return false, fmt.Errorf("insert inbox delivery: %w", err)
	}
	inserted, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("check inbox insert: %w", err)
	}
	if inserted == 0 {
		return false, nil
	}

	if event.EventType == "pull_request" && event.Action == "closed" {
		if err := closePR(ctx, tx, event, received); err != nil {
			return false, err
		}
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit delivery: %w", err)
	}
	return true, nil
}

func closePR(ctx context.Context, tx *sql.Tx, event github.Event, received string) error {
	var taskID string
	err := tx.QueryRowContext(ctx, `UPDATE tasks
		SET state = 'DESTROYED', destroy_reason = 'PR_CLOSED', updated_at = ?
		WHERE repo_id = ? AND pr_number = ? AND state != 'DESTROYED'
		RETURNING id`, received, event.RepoID, event.PRNumber).Scan(&taskID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("invalidate closed PR task: %w", err)
	}

	// PR_CLOSED requests cancellation. Running turns remain unfinished until
	// termination is confirmed, and the task retains its Sprite for cleanup.
	_, err = tx.ExecContext(ctx, `UPDATE turns
		SET status = CASE WHEN status = 'QUEUED' THEN 'SUPERSEDED' ELSE status END,
		    finished_at = CASE WHEN status = 'QUEUED' THEN ? ELSE finished_at END,
		    error_message = 'PR_CLOSED'
		WHERE task_id = ? AND status IN ('QUEUED', 'RUNNING')`, received, taskID)
	if err != nil {
		return fmt.Errorf("invalidate closed PR turns: %w", err)
	}
	return nil
}
