//go:build integration

package store

import (
	"database/sql"
	"encoding/json"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/dkh/mylca/internal/github"
)

func closedPR() github.Event {
	return github.Event{
		DeliveryID:   "pr-closure",
		EventType:    "pull_request",
		Action:       "closed",
		RepoID:       1,
		RepoFullName: "org/renamed",
		PRNumber:     11,
	}
}

func TestRecordDelivery(t *testing.T) {
	state := openTestStore(t, filepath.Join(t.TempDir(), "state.db"))
	received := time.Date(2026, 12, 27, 10, 0, 0, 123, time.FixedZone("local", 3600))
	event := closedPR()
	event.Action = "review_requested"
	event.RequestedReviewer = &github.User{ID: 456, Login: "dev-helper"}
	exec(t, state.db, insertTask, testID(t), 1, 7, 11, nil, "ACTIVE", timestamp(received))

	requireDelivery(t, state, event, received, true)
	requireDelivery(t, state, event, received.Add(time.Hour), false)
	requireCount(t, state.db, 1, "SELECT count(*) FROM tasks WHERE state = 'ACTIVE'")

	var repoID int64
	var eventType, payload, receivedAt string
	err := state.db.QueryRowContext(t.Context(), `SELECT repo_id, event_type, payload_json, received_at
		FROM inbox WHERE delivery_id = ? AND processed_at IS NULL AND retry_after IS NULL AND routing_json IS NULL`,
		event.DeliveryID).Scan(&repoID, &eventType, &payload, &receivedAt)
	if err != nil {
		t.Fatal(err)
	}
	if repoID != event.RepoID || eventType != event.EventType || receivedAt != timestamp(received) {
		t.Errorf("unexpected inbox metadata: repo %d, event %q, received %q", repoID, eventType, receivedAt)
	}
	var saved github.Event
	if err := json.Unmarshal([]byte(payload), &saved); err != nil || !reflect.DeepEqual(saved, event) {
		t.Errorf("saved event = %+v, want %+v, err = %v", saved, event, err)
	}
}

func TestConcurrentClosureAndReplayAfterReplacement(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.db")
	state := openTestStore(t, path)
	event := closedPR()
	received := time.Now()
	before := timestamp(received.Add(-time.Hour))
	taskID := testID(t)
	otherRepoTask := testID(t)
	exec(t, state.db, insertTask, taskID, 1, 7, 11, "wk-1-7-g1", "ACTIVE", before)
	exec(t, state.db, insertTask, otherRepoTask, 2, 7, 11, nil, "ACTIVE", before)
	exec(t, state.db, insertTurn, testID(t), otherRepoTask, "other-work", "REVIEW", "QUEUED", before)
	exec(t, state.db, insertTask, testID(t), 1, 8, 12, nil, "ACTIVE", before)
	for _, status := range []string{"QUEUED", "QUEUED", "RUNNING", "COMPLETED", "FAILED", "SUPERSEDED"} {
		exec(t, state.db, insertTurn, testID(t), taskID, testID(t), "CODE", status, before)
	}
	exec(t, state.db, `UPDATE turns SET finished_at = ?, error_message = 'original'
		WHERE status IN ('COMPLETED', 'FAILED', 'SUPERSEDED')`, before)
	exec(t, state.db, `UPDATE turns SET started_at = ?, deadline_at = ? WHERE status = 'RUNNING'`,
		before, timestamp(received.Add(time.Minute)))

	const copies = 12
	start := make(chan struct{})
	results := make(chan bool, copies)
	for range copies {
		go func() {
			<-start
			inserted, err := state.RecordDelivery(t.Context(), event, received)
			if err != nil {
				t.Errorf("concurrent delivery: %v", err)
			}
			results <- inserted
		}()
	}
	close(start)
	newDeliveries := 0
	for range copies {
		if <-results {
			newDeliveries++
		}
	}
	if newDeliveries != 1 {
		t.Fatalf("got %d new deliveries, want 1", newDeliveries)
	}
	if err := state.Close(); err != nil {
		t.Fatal(err)
	}
	state = openTestStore(t, path)
	db := state.db
	requireCount(t, db, 1, "SELECT count(*) FROM inbox WHERE delivery_id = ? AND processed_at IS NULL", event.DeliveryID)
	requireCount(t, db, 1, `SELECT count(*) FROM tasks WHERE id = ? AND state = 'DESTROYED'
		AND destroy_reason = 'PR_CLOSED' AND sprite_name = 'wk-1-7-g1' AND updated_at = ?`, taskID, timestamp(received))
	requireCount(t, db, 2, "SELECT count(*) FROM tasks WHERE state = 'ACTIVE' AND updated_at = ?", before)
	requireCount(t, db, 1, `SELECT count(*) FROM turns WHERE task_id = ? AND status = 'QUEUED'
		AND finished_at IS NULL AND error_message IS NULL`, otherRepoTask)
	requireCount(t, db, 2, `SELECT count(*) FROM turns WHERE status = 'SUPERSEDED'
		AND finished_at = ? AND error_message = 'PR_CLOSED'`, timestamp(received))
	requireCount(t, db, 1, `SELECT count(*) FROM turns WHERE status = 'RUNNING' AND error_message = 'PR_CLOSED'
		AND finished_at IS NULL AND started_at = ? AND deadline_at = ?`, before, timestamp(received.Add(time.Minute)))
	requireCount(t, db, 3, `SELECT count(*) FROM turns WHERE finished_at = ? AND error_message = 'original'`, before)

	replacementID := testID(t)
	exec(t, db, insertTask, replacementID, 1, 7, 11, "wk-1-7-g2", "ACTIVE", timestamp(received))
	exec(t, db, insertTurn, testID(t), replacementID, "new-work", "CODE", "QUEUED", timestamp(received))
	requireDelivery(t, state, event, received.Add(time.Hour), false)
	requireCount(t, db, 1, "SELECT count(*) FROM tasks WHERE id = ? AND state = 'ACTIVE'", replacementID)
	requireCount(t, db, 1, "SELECT count(*) FROM turns WHERE task_id = ? AND status = 'QUEUED'", replacementID)
}

func TestClosureWithoutWorker(t *testing.T) {
	state := openTestStore(t, filepath.Join(t.TempDir(), "state.db"))
	event := closedPR()
	now := time.Now()
	requireDelivery(t, state, event, now, true)
	requireCount(t, state.db, 1, "SELECT count(*) FROM inbox WHERE processed_at IS NULL")
	requireCount(t, state.db, 0, "SELECT count(*) FROM tasks")

	exec(t, state.db, insertTask, testID(t), event.RepoID, nil, event.PRNumber, nil, "DORMANT", timestamp(now))
	event.DeliveryID = "dormant-closure"
	requireDelivery(t, state, event, now, true)
	requireCount(t, state.db, 1, `SELECT count(*) FROM tasks WHERE state = 'DESTROYED'
		AND destroy_reason = 'PR_CLOSED' AND sprite_name IS NULL AND generation = 0`)
	requireCount(t, state.db, 0, "SELECT count(*) FROM turns")
}

func TestClosureRollbackAndRedelivery(t *testing.T) {
	for _, failure := range []string{"BEFORE UPDATE ON tasks", "AFTER UPDATE ON turns"} {
		t.Run(failure, func(t *testing.T) {
			state := openTestStore(t, filepath.Join(t.TempDir(), "state.db"))
			db := state.db
			event := closedPR()
			now := time.Now()
			taskID := testID(t)
			exec(t, db, insertTask, taskID, 1, 7, 11, "wk-1-7-g1", "PROVISIONING", timestamp(now))
			exec(t, db, insertTurn, testID(t), taskID, "work", "CODE", "QUEUED", timestamp(now))
			exec(t, db, `CREATE TRIGGER fail_closure `+failure+`
				WHEN EXISTS (SELECT 1 FROM inbox)
				BEGIN SELECT RAISE(ABORT, 'injected failure'); END`)

			inserted, err := state.RecordDelivery(t.Context(), event, now)
			if inserted || err == nil || !strings.Contains(err.Error(), "injected failure") {
				t.Fatalf("RecordDelivery = %v, %v, want false and injected failure", inserted, err)
			}
			requireCount(t, db, 0, "SELECT count(*) FROM inbox")
			requireCount(t, db, 1, "SELECT count(*) FROM tasks WHERE state = 'PROVISIONING' AND destroy_reason IS NULL")
			requireCount(t, db, 1, "SELECT count(*) FROM turns WHERE status = 'QUEUED' AND finished_at IS NULL")

			exec(t, db, "DROP TRIGGER fail_closure")
			requireDelivery(t, state, event, now, true)
			requireCount(t, db, 1, "SELECT count(*) FROM tasks WHERE state = 'DESTROYED'")
			requireCount(t, db, 1, "SELECT count(*) FROM turns WHERE status = 'SUPERSEDED'")
		})
	}
}

func requireDelivery(t *testing.T, state *Store, event github.Event, received time.Time, wantInserted bool) {
	t.Helper()
	inserted, err := state.RecordDelivery(t.Context(), event, received)
	if err != nil || inserted != wantInserted {
		t.Fatalf("RecordDelivery = %v, %v, want %v, nil", inserted, err, wantInserted)
	}
}

func requireCount(t *testing.T, db *sql.DB, want int, query string, args ...any) {
	t.Helper()
	var count int
	if err := db.QueryRowContext(t.Context(), query, args...).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != want {
		t.Errorf("%s returned %d, want %d", query, count, want)
	}
}
