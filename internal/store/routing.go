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

// Delivery is one pending inbox row. Sequence is a cursor within a drain.
type Delivery struct {
	Sequence    int64
	Event       github.Event
	RetryAfter  time.Time
	RoutingJSON string
}

// NextPending reads one row in SQLite insertion order and releases the reader
// before routing. A later commit gets a higher rowid even if its HTTP request
// arrived earlier. A new pass starts at zero to revisit deferred deliveries.
func (s *Store) NextPending(ctx context.Context, after int64) (Delivery, error) {
	var d Delivery
	var id, payload, retry string
	err := s.db.QueryRowContext(ctx, `SELECT rowid, delivery_id, payload_json,
		COALESCE(retry_after, ''), COALESCE(routing_json, '') FROM inbox
		WHERE processed_at IS NULL AND rowid > ? ORDER BY rowid LIMIT 1`, after).
		Scan(&d.Sequence, &id, &payload, &retry, &d.RoutingJSON)
	if err != nil {
		return Delivery{}, err
	}
	if err := json.Unmarshal([]byte(payload), &d.Event); err != nil || d.Event.DeliveryID != id {
		return d, fmt.Errorf("invalid inbox payload for %q", id)
	}
	if retry != "" {
		d.RetryAfter, err = time.Parse(time.RFC3339Nano, retry)
		if err != nil {
			return d, fmt.Errorf("invalid retry time for %q", id)
		}
	}
	return d, nil
}

// RoutingTask snapshots the live task without refreshing its name or holding a
// transaction across GitHub calls. An untracked target has a zero Task.
func (s *Store) RoutingTask(ctx context.Context, event github.Event) (Task, error) {
	return routingTask(ctx, s.db, event)
}

func routingTask(ctx context.Context, db taskReader, event github.Event) (Task, error) {
	if event.EventType == "workflow_run" || (event.EventType == "pull_request" && event.Action == "closed") {
		// Workflows have no issue/PR number. Closures were applied at intake.
		return Task{}, nil
	}
	task, err := lookupTask(ctx, db, event)
	if errors.Is(err, sql.ErrNoRows) {
		return Task{}, nil
	}
	return task, err
}

// ClaimDelivery is the first write of a routing transaction. Mark the row
// processed or schedule a retry, then verify the exact task snapshot under
// the write lock. The caller must roll back on any error.
func (tx *Tx) ClaimDelivery(ctx context.Context, d Delivery, expected Task, now, retryAfter time.Time, routingJSON string) error {
	var processed, retry, previousRetry any
	if retryAfter.IsZero() {
		processed = timestamp(now)
	} else {
		retry = timestamp(retryAfter)
	}
	if !d.RetryAfter.IsZero() {
		previousRetry = timestamp(d.RetryAfter)
	}
	result, err := tx.sql.ExecContext(ctx, `UPDATE inbox
		SET processed_at = ?, retry_after = ?, routing_json = NULLIF(?, '')
		WHERE rowid = ? AND delivery_id = ? AND processed_at IS NULL
		AND retry_after IS ? AND (retry_after IS NULL OR retry_after <= ?)
		AND COALESCE(routing_json, '') = ?`,
		processed, retry, routingJSON, d.Sequence, d.Event.DeliveryID, previousRetry, timestamp(now), d.RoutingJSON)
	if err != nil {
		return fmt.Errorf("claim pending delivery: %w", err)
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return errors.New("delivery is no longer pending with the expected retry state")
	}
	current, err := routingTask(ctx, tx.sql, d.Event)
	if err != nil {
		return err
	}
	if current != expected {
		return errors.New("task changed during routing")
	}
	return nil
}
