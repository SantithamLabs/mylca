//go:build integration

package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/dkh/mylca/internal/github"
	"github.com/google/uuid"
)

func queueTurn(t *testing.T, tx *Tx, taskID string, request TurnRequest, now time.Time, wantInserted bool) string {
	t.Helper()
	id, inserted, err := tx.QueueTurn(t.Context(), taskID, request, now)
	if err != nil || inserted != wantInserted {
		t.Fatalf("QueueTurn = %q, %v, %v, want inserted = %v", id, inserted, err, wantInserted)
	}
	if parsed, err := uuid.Parse(id); err != nil || parsed.Version() != 7 {
		t.Fatalf("turn ID %q is not UUIDv7", id)
	}
	return id
}

func TestQueueTurnReplay(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.db")
	state := openTestStore(t, path)
	now := time.Date(2026, 12, 27, 13, 0, 0, 123, time.FixedZone("local", 3600))
	request := TurnRequest{Event: assignment(), Mode: "CODE"}
	var task Task
	var first string
	inTransaction(t, state, func(tx *Tx) {
		task = createTask(t, tx, request.Event, 101, now)
		first = queueTurn(t, tx, task.ID, request, now, true)
	})
	payload, err := json.Marshal(request.Event)
	if err != nil {
		t.Fatal(err)
	}
	requireCount(t, state.db, 1, `SELECT count(*) FROM turns WHERE id = ?1 AND task_id = ?2
		AND dedup_key = ?3 AND trigger_type = 'issues.assigned' AND mode = 'CODE'
		AND status = 'QUEUED' AND payload_json = ?4 AND queued_at = ?5 AND ready_after = ?5
		AND started_at IS NULL AND dispatched_at IS NULL AND deadline_at IS NULL`,
		first, task.ID, request.Event.DeliveryID, string(payload), timestamp(now))

	exec(t, state.db, "UPDATE turns SET status = 'RUNNING' WHERE id = ?", first)
	inTransaction(t, state, func(tx *Tx) {
		next := request
		next.Event.DeliveryID = "reassigned"
		queueTurn(t, tx, task.ID, next, now.Add(time.Second), true)
	})
	exec(t, state.db, "UPDATE turns SET status = 'COMPLETED', finished_at = ? WHERE id = ?", timestamp(now.Add(time.Minute)), first)
	if err := state.Close(); err != nil {
		t.Fatal(err)
	}
	state = openTestStore(t, path)
	inTransaction(t, state, func(tx *Tx) {
		if got := queueTurn(t, tx, task.ID, request, now.Add(time.Hour), false); got != first {
			t.Fatalf("replayed turn ID = %q, want %q", got, first)
		}
	})
	requireCount(t, state.db, 2, "SELECT count(*) FROM turns")
	requireCount(t, state.db, 1, `SELECT count(*) FROM turns WHERE id = ? AND status = 'COMPLETED'
		AND queued_at = ? AND ready_after = ?`, first, timestamp(now), timestamp(now))
	requireCount(t, state.db, 1, "SELECT count(*) FROM turns WHERE dedup_key = 'reassigned' AND status = 'QUEUED'")
}

func TestQueueTurnCustomKey(t *testing.T) {
	state := openTestStore(t, filepath.Join(t.TempDir(), "state.db"))
	now := time.Now()
	ready := now.Add(5 * time.Second)
	event := github.Event{DeliveryID: "first", EventType: "pull_request_review", Action: "submitted",
		RepoID: 1, RepoFullName: "org/repo", PRNumber: 11, ReviewID: 123}
	request := TurnRequest{Event: event, Mode: "CODE", DedupKey: "review:123", ReadyAfter: ready}
	inTransaction(t, state, func(tx *Tx) {
		for _, repoID := range []int64{1, 2} {
			issue := assignment()
			issue.RepoID = repoID
			task := createTask(t, tx, issue, 100+repoID, now)
			if err := tx.LinkPR(t.Context(), task.ID, 11, now); err != nil {
				t.Fatal(err)
			}
			request.Event.RepoID = repoID
			first := queueTurn(t, tx, task.ID, request, now, true)
			replay := request
			replay.Event.DeliveryID = "second"
			replay.ReadyAfter = ready.Add(time.Minute)
			if got := queueTurn(t, tx, task.ID, replay, now.Add(time.Minute), false); got != first {
				t.Fatalf("duplicate custom key returned %q, want %q", got, first)
			}
		}
	})
	requireCount(t, state.db, 2, `SELECT count(*) FROM turns WHERE dedup_key = 'review:123'
		AND queued_at = ? AND ready_after = ? AND json_extract(payload_json, '$.delivery_id') = 'first'`,
		timestamp(now), timestamp(ready))
}

func TestRoutingRollback(t *testing.T) {
	state := openTestStore(t, filepath.Join(t.TempDir(), "state.db"))
	now := time.Now()
	err := state.WithTx(t.Context(), func(tx *Tx) error {
		task := createTask(t, tx, assignment(), 101, now)
		queueTurn(t, tx, task.ID, TurnRequest{Event: assignment(), Mode: "CODE"}, now, true)
		_, _, err := tx.QueueTurn(t.Context(), task.ID, TurnRequest{Event: reviewRequest(), Mode: "REVIEW"}, now)
		return err
	})
	if !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("queue on wrong target = %v", err)
	}
	requireCount(t, state.db, 0, "SELECT count(*) FROM tasks")
	requireCount(t, state.db, 0, "SELECT count(*) FROM turns")
}
