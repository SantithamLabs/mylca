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

// TurnRequest describes work routed from one normalized GitHub event.
type TurnRequest struct {
	Event      github.Event
	Mode       string
	DedupKey   string    // Defaults to the delivery ID.
	ReadyAfter time.Time // Defaults to the queue time.
}

// QueueTurn returns the stable turn ID and whether this call inserted it.
// A replay never updates the original turn, even while it is still queued.
func (tx *Tx) QueueTurn(ctx context.Context, taskID string, request TurnRequest, queuedAt time.Time) (string, bool, error) {
	event := request.Event
	match, number, err := taskTarget(event)
	if err != nil {
		return "", false, err
	}
	if request.DedupKey == "" {
		request.DedupKey = event.DeliveryID
	}
	if request.DedupKey == "" || event.EventType == "" || event.Action == "" {
		return "", false, errors.New("turn requires a deduplication key and trigger")
	}
	if request.ReadyAfter.IsZero() {
		request.ReadyAfter = queuedAt
	}
	payload, err := json.Marshal(event)
	if err != nil {
		return "", false, fmt.Errorf("encode turn payload: %w", err)
	}
	id, err := newID()
	if err != nil {
		return "", false, fmt.Errorf("generate turn ID: %w", err)
	}

	// Check the durable target even if the caller obtained its ID before a
	// closure or replacement. Queueing leaves dormant Workers untouched.
	err = tx.sql.QueryRowContext(ctx, `INSERT INTO turns
		(id, task_id, dedup_key, trigger_type, mode, payload_json, status, queued_at, ready_after)
		SELECT ?, id, ?, ?, ?, ?, 'QUEUED', ?, ? FROM tasks WHERE id = ? AND `+match+`
		ON CONFLICT(task_id, dedup_key) DO NOTHING RETURNING id`,
		id, request.DedupKey, event.EventType+"."+event.Action, request.Mode, string(payload),
		timestamp(queuedAt), timestamp(request.ReadyAfter), taskID, event.RepoID, number).Scan(&id)
	if err == nil {
		return id, true, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return "", false, fmt.Errorf("queue turn: %w", err)
	}

	err = tx.sql.QueryRowContext(ctx, `SELECT turns.id FROM turns JOIN tasks ON tasks.id = turns.task_id
		WHERE task_id = ? AND dedup_key = ? AND `+match,
		taskID, request.DedupKey, event.RepoID, number).Scan(&id)
	if err != nil {
		return "", false, fmt.Errorf("resolve existing turn: %w", err)
	}
	return id, false, nil
}
