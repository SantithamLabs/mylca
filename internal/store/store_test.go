package store

import (
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

const (
	insertTask = `INSERT INTO tasks (id, repo_id, repo_full_name, issue_number, pr_number, sprite_name,
		state, pr_base_ref, model_alias, last_active_at, created_at, updated_at)
		VALUES (?1, ?2, 'org/repo', ?3, ?4, ?5, ?6, 'main', 'test-model', ?7, ?7, ?7)`
	insertTurn = `INSERT INTO turns (id, task_id, dedup_key, trigger_type, mode, payload_json, status,
		queued_at, ready_after) VALUES (?1, ?2, ?3, 'issue_assigned', ?4, '{}', ?5, ?6, ?6)`
	insertDelivery = `INSERT INTO inbox (delivery_id, repo_id, event_type, payload_json, received_at)
		VALUES (?, 1, 'issues', '{}', ?)`
)

func TestConnectionPragmas(t *testing.T) {
	state := openTestStore(t, filepath.Join(t.TempDir(), "state.db"))
	for connection := range 3 {
		// Keep each connection checked out so the next call opens another one.
		conn, err := state.db.Conn(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })

		for pragma, want := range map[string]string{
			"journal_mode": "wal",
			"busy_timeout": "5000",
			"foreign_keys": "1",
		} {
			var got string
			if err := conn.QueryRowContext(t.Context(), "PRAGMA "+pragma).Scan(&got); err != nil {
				t.Fatal(err)
			}
			if got != want {
				t.Errorf("connection %d: %s = %q, want %q", connection, pragma, got, want)
			}
		}
	}
}

func TestReopenPreservesRows(t *testing.T) {
	path := filepath.Join(t.TempDir(), "router state #1?.db")
	state := openTestStore(t, path)
	if _, err := os.Stat(path); err != nil {
		t.Fatal(err)
	}
	taskID, turnID := testID(t), testID(t)
	now := time.Date(2026, time.December, 1, 0, 0, 0, 0, time.UTC)
	receivedAt, retryAfter := timestamp(now), timestamp(now.Add(time.Minute))

	exec(t, state.db, insertTask, taskID, 1, 7, nil, nil, "PROVISIONING", receivedAt)
	var defaults [4]int
	var forkID sql.NullInt64
	err := state.db.QueryRowContext(t.Context(), `SELECT is_bot_authored_pr, generation, ci_fix_attempts,
		ci_pause_notified, fork_repo_id FROM tasks WHERE id = ?`, taskID).
		Scan(&defaults[0], &defaults[1], &defaults[2], &defaults[3], &forkID)
	if err != nil || defaults != [4]int{} || forkID.Valid {
		t.Fatalf("task defaults = %v, fork ID = %v, err = %v", defaults, forkID, err)
	}

	const deliveryID = "github-delivery-1"
	const routing = `{"phase":"fork_requested"}`
	exec(t, state.db, "UPDATE tasks SET fork_repo_id = ? WHERE id = ?", 321, taskID)
	exec(t, state.db, insertTurn, turnID, taskID, deliveryID, "CODE", "QUEUED", receivedAt)
	exec(t, state.db, insertDelivery, deliveryID, receivedAt)
	exec(t, state.db, "UPDATE inbox SET retry_after = ?, routing_json = ? WHERE delivery_id = ?", retryAfter, routing, deliveryID)

	if err := state.Close(); err != nil {
		t.Fatal(err)
	}
	state = openTestStore(t, path)

	var savedForkID int64
	var savedState, savedStatus, savedQueueTime string
	err = state.db.QueryRowContext(t.Context(), `SELECT tasks.fork_repo_id, tasks.state, turns.status, turns.queued_at
		FROM tasks JOIN turns ON turns.task_id = tasks.id WHERE tasks.id = ? AND turns.id = ?`, taskID, turnID).
		Scan(&savedForkID, &savedState, &savedStatus, &savedQueueTime)
	if err != nil || savedForkID != 321 || savedState != "PROVISIONING" || savedStatus != "QUEUED" || savedQueueTime != receivedAt {
		t.Fatalf("reopened task and turn = %d, %q, %q, %q, err = %v", savedForkID, savedState, savedStatus, savedQueueTime, err)
	}

	var savedReceivedAt, savedRetryAfter, savedRouting string
	var processedAt sql.NullString
	err = state.db.QueryRowContext(t.Context(), `SELECT received_at, retry_after, routing_json, processed_at
		FROM inbox WHERE delivery_id = ?`, deliveryID).
		Scan(&savedReceivedAt, &savedRetryAfter, &savedRouting, &processedAt)
	if err != nil || savedReceivedAt != receivedAt || savedRetryAfter != retryAfter || savedRouting != routing || processedAt.Valid {
		t.Fatalf("reopened delivery = %q, %q, %q, %v, err = %v", savedReceivedAt, savedRetryAfter, savedRouting, processedAt, err)
	}
}

func TestInboxAndTurnConstraints(t *testing.T) {
	db := openTestStore(t, filepath.Join(t.TempDir(), "state.db")).db
	now := timestamp(time.Now())
	taskID, otherTaskID := testID(t), testID(t)
	exec(t, db, insertTask, taskID, 1, 7, nil, nil, "ACTIVE", now)
	exec(t, db, insertTask, otherTaskID, 1, 8, nil, nil, "ACTIVE", now)

	exec(t, db, insertDelivery, "delivery-1", now)
	requireConstraint(t, db, sqlite3.SQLITE_CONSTRAINT_PRIMARYKEY, insertDelivery, "delivery-1", now)

	turnID, queuedID := testID(t), testID(t)
	exec(t, db, insertTurn, turnID, taskID, "delivery-1", "CODE", "RUNNING", now)
	exec(t, db, insertTurn, testID(t), otherTaskID, "delivery-1", "CODE", "RUNNING", now)
	exec(t, db, insertTurn, queuedID, taskID, "delivery-2", "CODE", "QUEUED", now)

	requireConstraint(t, db, sqlite3.SQLITE_CONSTRAINT_FOREIGNKEY, insertTurn, testID(t), testID(t), "orphan", "CODE", "QUEUED", now)
	requireConstraint(t, db, sqlite3.SQLITE_CONSTRAINT_PRIMARYKEY, insertTurn, turnID, taskID, "duplicate-id", "CODE", "QUEUED", now)
	requireConstraint(t, db, sqlite3.SQLITE_CONSTRAINT_UNIQUE, insertTurn, testID(t), taskID, "delivery-1", "CODE", "QUEUED", now)
	requireConstraint(t, db, sqlite3.SQLITE_CONSTRAINT_UNIQUE, insertTurn, testID(t), taskID, "delivery-3", "CODE", "RUNNING", now)
	requireConstraint(t, db, sqlite3.SQLITE_CONSTRAINT_UNIQUE, "UPDATE turns SET status = 'RUNNING' WHERE id = ?", queuedID)
	requireConstraint(t, db, sqlite3.SQLITE_CONSTRAINT_CHECK, insertTurn, testID(t), taskID, "bad-mode", "UNKNOWN", "QUEUED", now)
	requireConstraint(t, db, sqlite3.SQLITE_CONSTRAINT_CHECK, insertTurn, testID(t), taskID, "bad-status", "CODE", "UNKNOWN", now)

	exec(t, db, "UPDATE turns SET status = 'COMPLETED' WHERE id = ?", turnID)
	exec(t, db, "UPDATE turns SET status = 'RUNNING' WHERE id = ?", queuedID)
}

func TestTaskConstraints(t *testing.T) {
	db := openTestStore(t, filepath.Join(t.TempDir(), "state.db")).db
	now := timestamp(time.Now())
	taskID := testID(t)
	const spriteName = "wk-1-7-g1"
	exec(t, db, insertTask, taskID, 1, 7, 11, spriteName, "DORMANT", now)
	exec(t, db, insertTask, testID(t), 2, 7, 11, nil, "ACTIVE", now)

	requireConstraint(t, db, sqlite3.SQLITE_CONSTRAINT_PRIMARYKEY, insertTask, taskID, 1, nil, nil, nil, "ACTIVE", now)
	requireConstraint(t, db, sqlite3.SQLITE_CONSTRAINT_UNIQUE, insertTask, testID(t), 1, 7, nil, nil, "PROVISIONING", now)
	requireConstraint(t, db, sqlite3.SQLITE_CONSTRAINT_UNIQUE, insertTask, testID(t), 1, nil, 11, nil, "PROVISIONING", now)
	requireConstraint(t, db, sqlite3.SQLITE_CONSTRAINT_UNIQUE, insertTask, testID(t), 1, 8, nil, spriteName, "ACTIVE", now)
	requireConstraint(t, db, sqlite3.SQLITE_CONSTRAINT_CHECK, insertTask, testID(t), 1, nil, nil, nil, "UNKNOWN", now)

	exec(t, db, "UPDATE tasks SET state = 'DESTROYED' WHERE id = ?", taskID)
	exec(t, db, insertTask, testID(t), 1, 7, 11, nil, "PROVISIONING", now)
	requireConstraint(t, db, sqlite3.SQLITE_CONSTRAINT_UNIQUE, insertTask, testID(t), 1, 8, nil, spriteName, "ACTIVE", now)
}

func TestRecordFormats(t *testing.T) {
	first, second := testID(t), testID(t)
	if first == second {
		t.Error("task and turn ID generator returned the same value twice")
	}
	for _, id := range []string{first, second} {
		parsed, err := uuid.Parse(id)
		if err != nil || parsed.Version() != 7 || parsed.Variant() != uuid.RFC4122 || parsed.String() != id {
			t.Errorf("%q is not a canonical UUIDv7", id)
		}
	}

	local := time.Date(2026, time.December, 1, 23, 59, 59, 0, time.FixedZone("test", -8*60*60))
	earlier, later := timestamp(local), timestamp(local.Add(time.Nanosecond))
	if earlier != "2026-12-02T07:59:59.000000000Z" || later != "2026-12-02T07:59:59.000000001Z" || earlier >= later {
		t.Errorf("timestamps should be fixed-width UTC in time order, got %q and %q", earlier, later)
	}
}

func openTestStore(t *testing.T, path string) *Store {
	t.Helper()
	state, err := Open(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := state.Close(); err != nil {
			t.Error(err)
		}
	})
	return state
}

func testID(t *testing.T) string {
	t.Helper()
	id, err := newID()
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func exec(t *testing.T, db *sql.DB, query string, args ...any) {
	t.Helper()
	if _, err := db.ExecContext(t.Context(), query, args...); err != nil {
		t.Fatal(err)
	}
}

func requireConstraint(t *testing.T, db *sql.DB, code int, query string, args ...any) {
	t.Helper()
	_, err := db.ExecContext(t.Context(), query, args...)
	var sqliteErr *sqlite.Error
	if !errors.As(err, &sqliteErr) || sqliteErr.Code() != code {
		t.Errorf("expected SQLite constraint %d, got %v", code, err)
	}
}
