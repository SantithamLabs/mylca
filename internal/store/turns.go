package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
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

// QueueFeedback groups a bot PR review and its inline comments. The first
// delivery owns the trigger, queue position and readiness time for the group.
func (tx *Tx) QueueFeedback(ctx context.Context, taskID string, event github.Event, queuedAt, readyAfter time.Time) error {
	if event.ReviewID == 0 {
		if event.Comment == nil || event.Comment.ID <= 0 {
			return errors.New("feedback requires a review or comment ID")
		}
		_, _, err := tx.QueueTurn(ctx, taskID, TurnRequest{Event: event, Mode: "CODE",
			DedupKey: fmt.Sprintf("comment:%d", event.Comment.ID)}, queuedAt)
		return err
	}

	if event.Comment != nil {
		event.ReviewCommentIDs = []int64{event.Comment.ID}
	}
	id, inserted, err := tx.QueueTurn(ctx, taskID, TurnRequest{Event: event, Mode: "CODE",
		DedupKey: fmt.Sprintf("review:%d", event.ReviewID), ReadyAfter: readyAfter}, queuedAt)
	if err != nil || inserted {
		return err
	}

	// QueueTurn already holds the write lock. A late delivery consumes its
	// inbox row without changing feedback that a Worker may have seen.
	const mergeable = `id = ? AND status = 'QUEUED' AND dispatched_at IS NULL`
	var payload []byte
	err = tx.sql.QueryRowContext(ctx, "SELECT payload_json FROM turns WHERE "+mergeable, id).Scan(&payload)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read queued feedback: %w", err)
	}
	var first github.Event
	if err := json.Unmarshal(payload, &first); err != nil {
		return fmt.Errorf("decode queued feedback: %w", err)
	}
	if event.Comment != nil && !slices.Contains(first.ReviewCommentIDs, event.Comment.ID) {
		first.ReviewCommentIDs = append(first.ReviewCommentIDs, event.Comment.ID)
	} else if event.ReviewState != "" && first.ReviewState == "" {
		first.ReviewState = event.ReviewState
	} else {
		return nil
	}
	payload, err = json.Marshal(first)
	if err != nil {
		return fmt.Errorf("encode merged feedback: %w", err)
	}
	_, err = tx.sql.ExecContext(ctx, "UPDATE turns SET payload_json = ? WHERE "+mergeable, string(payload), id)
	return err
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
		// Intake already excludes the deployment bot. Reset only on the first
		// insertion, never on a duplicate delivery or another part of a review.
		if request.Mode == "CODE" && humanInstruction(event) {
			if err := tx.ResetCI(ctx, taskID, queuedAt); err != nil {
				return "", false, err
			}
		}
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

func humanInstruction(e github.Event) bool {
	switch e.EventType {
	case "issues", "issue_comment", "pull_request_review", "pull_request_review_comment":
	default:
		return false
	}
	author := e.Sender
	if e.Comment != nil && e.Comment.Author != nil {
		author = e.Comment.Author
	}
	return author != nil && author.Login != "" && !strings.HasSuffix(strings.ToLower(author.Login), "[bot]") && (author.Type == "" || strings.EqualFold(author.Type, "User"))
}
