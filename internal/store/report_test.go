package store

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
)

func seedReportState(t *testing.T, path string) {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, stmt := range []string{
		`INSERT INTO tasks (id, repo_id, repo_full_name, issue_number, pr_number, branch_name,
		 pr_base_ref, is_bot_authored_pr, model_alias, state, last_active_at, created_at, updated_at)
		 VALUES ('t1', 1, 'o/r', 12, 20, 'mylca/issue-12', 'main', 1, 'fast', 'ACTIVE', 't', 't', 't')`,
		`INSERT INTO tasks (id, repo_id, repo_full_name, pr_number, pr_base_ref, is_bot_authored_pr,
		 model_alias, state, last_active_at, created_at, updated_at)
		 VALUES ('t2', 1, 'o/r', 9, 'main', 0, 'fast', 'DORMANT', 't', 't', 't')`,
		`INSERT INTO turns (id, task_id, dedup_key, trigger_type, mode, payload_json, status, queued_at, ready_after)
		 VALUES ('u1', 't1', 'd1', 'issues.assigned', 'CODE', '{}', 'COMPLETED', '2026-12-30T20:00:01.000000000Z', 't')`,
		`INSERT INTO turns (id, task_id, dedup_key, trigger_type, mode, payload_json, status, queued_at, ready_after, finished_at, error_message)
		 VALUES ('u2', 't1', 'd2', 'issue_comment.created', 'REPLY', '{}', 'FAILED', '2026-12-30T20:00:02.000000000Z', 't', 't', 'boom')`,
		`INSERT INTO turns (id, task_id, dedup_key, trigger_type, mode, payload_json, status, queued_at, ready_after)
		 VALUES ('u3', 't2', 'd3', 'pull_request.review_requested', 'REVIEW', '{}', 'COMPLETED', '2026-12-30T20:00:03.000000000Z', 't')`,
		`INSERT INTO inbox (delivery_id, repo_id, event_type, payload_json, received_at) VALUES ('x1', 1, 'issues', '{}', 't')`,
		`INSERT INTO inbox (delivery_id, repo_id, event_type, payload_json, received_at, processed_at) VALUES ('x2', 1, 'issues', '{}', 't', 't')`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
}

// TestCollectReport reads a populated database both while the router holds it
// open (WAL with a live writer) and after a clean shutdown removes the -wal.
func TestCollectReport(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "state.db")
	live, err := Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	seedReportState(t, path)

	for _, tc := range []struct {
		name string
		stop func()
	}{
		{"live", func() {}},
		{"stopped", func() { live.Close() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.stop()
			conn, err := OpenReadOnly(ctx, path)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()

			r, err := CollectReport(ctx, conn, 2)
			if err != nil {
				t.Fatal(err)
			}
			if r.TasksTotal != 2 || r.TurnsTotal != 3 {
				t.Fatalf("wrong totals: %+v", r)
			}
			if r.TasksByState["ACTIVE"] != 1 || r.TasksByState["DORMANT"] != 1 ||
				r.TasksByKind["issue-with-pr"] != 1 || r.TasksByKind["review"] != 1 {
				t.Fatalf("wrong task breakdown: %+v", r)
			}
			if r.TurnsByStatus["COMPLETED"] != 2 || r.TurnsByStatus["FAILED"] != 1 ||
				r.TurnsByMode["REPLY"] != 1 || r.TurnsByTrigger["issues.assigned"] != 1 {
				t.Fatalf("wrong turn breakdown: %+v", r)
			}
			if r.DeliveriesTotal != 2 || r.DeliveriesProcessed != 1 || r.DeliveriesPending != 1 {
				t.Fatalf("wrong delivery totals: %+v", r)
			}
			if len(r.LongestTasks) != 2 || r.LongestTasks[0].TaskID != "t1" || r.LongestTasks[0].Turns != 2 {
				t.Fatalf("wrong task ranking: %+v", r.LongestTasks)
			}
			if len(r.RecentTurns) != 2 || r.RecentTurns[0].ID != "u3" {
				t.Fatalf("wrong recent turns: %+v", r.RecentTurns)
			}
			if r.RecentTurns[1].Error != "boom" || r.RecentTurns[1].TaskID != "t1" || r.RecentTurns[1].PR != 20 {
				t.Fatalf("recent turn lost its context: %+v", r.RecentTurns[1])
			}
		})
	}
}

func TestCollectReportRejectsNonPositiveLimit(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "state.db")
	if _, err := Open(ctx, path); err != nil {
		t.Fatal(err)
	}
	conn, err := OpenReadOnly(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := CollectReport(ctx, conn, 0); err == nil {
		t.Fatal("accepted a non-positive recent turn limit")
	}
}

func TestOpenReadOnlyRejectsMissingDatabase(t *testing.T) {
	if _, err := OpenReadOnly(context.Background(), ""); err == nil {
		t.Fatal("accepted an empty path")
	}
	missing := filepath.Join(t.TempDir(), "absent.db")
	if _, err := OpenReadOnly(context.Background(), missing); err == nil {
		t.Fatal("opened a missing database")
	}
}
