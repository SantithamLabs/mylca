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
	ReceivedAt  time.Time
	RetryAfter  time.Time
	RoutingJSON string
}

// PendingInboxEnd snapshots the last pending row of a bounded sweep.
func (s *Store) PendingInboxEnd(ctx context.Context) (int64, error) {
	var end int64
	err := s.db.QueryRowContext(ctx, `SELECT COALESCE(MAX(rowid), 0) FROM inbox WHERE processed_at IS NULL`).Scan(&end)
	return end, err
}

// NextPending reads one row in SQLite insertion order and releases the reader
// before routing. A later commit gets a higher rowid even if its HTTP request
// arrived earlier. A new pass starts at zero to revisit deferred deliveries.
func (s *Store) NextPending(ctx context.Context, after int64) (Delivery, error) {
	var d Delivery
	var id, payload, received, retry string
	err := s.db.QueryRowContext(ctx, `SELECT rowid, delivery_id, payload_json, received_at,
		COALESCE(retry_after, ''), COALESCE(routing_json, '') FROM inbox
		WHERE processed_at IS NULL AND rowid > ? ORDER BY rowid LIMIT 1`, after).
		Scan(&d.Sequence, &id, &payload, &received, &retry, &d.RoutingJSON)
	if err != nil {
		return Delivery{}, err
	}
	if err := json.Unmarshal([]byte(payload), &d.Event); err != nil || d.Event.DeliveryID != id {
		return d, fmt.Errorf("invalid inbox payload for %q", id)
	}
	d.ReceivedAt, err = time.Parse(time.RFC3339Nano, received)
	if err != nil {
		return d, fmt.Errorf("invalid receipt time for %q", id)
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
	if event.EventType == "workflow_run" || event.EventType == "ci" {
		w := event.WorkflowRun
		if w == nil || w.HeadRepoID <= 0 || w.HeadBranch == "" {
			return Task{}, nil
		}
		task, err := scanTask(db.QueryRowContext(ctx, `SELECT `+taskColumns+` FROM tasks WHERE repo_id=? AND fork_repo_id=? AND branch_name=? AND is_bot_authored_pr=1 AND state!='DESTROYED'`, event.RepoID, w.HeadRepoID, w.HeadBranch))
		if errors.Is(err, sql.ErrNoRows) {
			return Task{}, nil
		}
		if err == nil {
			err = db.QueryRowContext(ctx, "SELECT COALESCE((SELECT revision FROM ci_revisions WHERE task_id=?),0)", task.ID).Scan(&task.ciRevision)
		}
		return task, err
	}
	if event.EventType == "pull_request" && event.Action == "closed" {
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

// PendingFork shares an in-flight creation across assignments for an upstream.
// An acknowledgement takes priority over an earlier uncertain outcome.
func (s *Store) PendingFork(ctx context.Context, repoID int64) (string, time.Time, error) {
	var info, retry string
	err := s.db.QueryRowContext(ctx, `SELECT routing_json, retry_after FROM inbox
		WHERE processed_at IS NULL AND repo_id = ? AND event_type = 'issues'
		AND retry_after IS NOT NULL AND json_valid(routing_json)
		AND json_extract(routing_json, '$.destination') IS NOT NULL
		ORDER BY json_extract(routing_json, '$.phase') = 'accepted' DESC, retry_after DESC
		LIMIT 1`, repoID).Scan(&info, &retry)
	if errors.Is(err, sql.ErrNoRows) {
		return "", time.Time{}, nil
	}
	if err != nil {
		return "", time.Time{}, err
	}
	due, err := time.Parse(time.RFC3339Nano, retry)
	return info, due, err
}

// RecordForkResult replaces only the outstanding request intent. Losing this
// write leaves an ambiguous request, so recovery looks up the destination.
func (s *Store) RecordForkResult(ctx context.Context, id, intent, outcome string, retryAt time.Time) error {
	var retry, processed any
	if retryAt.IsZero() {
		processed = timestamp(time.Now())
	} else {
		retry = timestamp(retryAt)
	}
	var saved string
	return s.db.QueryRowContext(ctx, `UPDATE inbox SET routing_json = ?, retry_after = ?, processed_at = ?
		WHERE delivery_id = ? AND routing_json = ? AND processed_at IS NULL RETURNING delivery_id`,
		outcome, retry, processed, id, intent).Scan(&saved)
}
