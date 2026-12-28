//go:build integration

package store

import (
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/dkh/mylca/internal/github"
	"github.com/google/uuid"
)

func assignment() github.Event {
	return github.Event{
		DeliveryID: "assignment", EventType: "issues", Action: "assigned",
		RepoID: 1, RepoFullName: "org/repo", IssueNumber: 7, BaseRef: "trunk",
		Assignee: &github.User{ID: 12, Login: "helper"},
	}
}

func reviewRequest() github.Event {
	return github.Event{
		DeliveryID: "review", EventType: "pull_request", Action: "review_requested",
		RepoID: 2, RepoFullName: "org/other", PRNumber: 11, BaseRef: "release",
	}
}

func inTransaction(t *testing.T, state *Store, fn func(*Tx)) {
	t.Helper()
	err := state.WithTx(t.Context(), func(tx *Tx) error {
		fn(tx)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func createTask(t *testing.T, tx *Tx, event github.Event, forkID int64, now time.Time) Task {
	t.Helper()
	task, err := tx.CreateTask(t.Context(), event, forkID, "custom-default", now)
	if err != nil {
		t.Fatal(err)
	}
	if id, err := uuid.Parse(task.ID); err != nil || id.Version() != 7 {
		t.Fatalf("task ID %q is not UUIDv7", task.ID)
	}
	return task
}

func requireTask(t *testing.T, tx *Tx, event github.Event, now time.Time, want Task) {
	t.Helper()
	got, err := tx.FindTask(t.Context(), event, now)
	if err != nil || got != want {
		t.Fatalf("FindTask = %+v, %v, want %+v", got, err, want)
	}
}

func TestTaskIdentityAndLinkage(t *testing.T) {
	state := openTestStore(t, filepath.Join(t.TempDir(), "state.db"))
	ctx := t.Context()
	now := time.Date(2026, 12, 27, 13, 0, 0, 123, time.FixedZone("local", 3600))
	issue, review := assignment(), reviewRequest()
	otherIssue := issue
	otherIssue.RepoID, otherIssue.RepoFullName = review.RepoID, review.RepoFullName
	pr := review
	pr.RepoID, pr.RepoFullName = issue.RepoID, issue.RepoFullName
	var coding, human Task
	inTransaction(t, state, func(tx *Tx) {
		coding = createTask(t, tx, issue, 101, now)
		human = createTask(t, tx, review, 0, now)
		other := createTask(t, tx, otherIssue, 102, now)
		if _, err := tx.FindTask(ctx, pr, now); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("unlinked PR lookup = %v", err)
		}
		sameNumber := pr
		sameNumber.PRNumber = issue.IssueNumber
		if _, err := tx.FindTask(ctx, sameNumber, now); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("PR lookup matched an issue number: %v", err)
		}
		if err := tx.LinkPR(ctx, coding.ID, pr.PRNumber, now); err != nil {
			t.Fatal(err)
		}
		if err := tx.LinkPR(ctx, coding.ID, 99, now); err == nil {
			t.Fatal("replaced a linked PR")
		}
		coding.PRNumber = pr.PRNumber
		requireTask(t, tx, issue, now, coding)
		requireTask(t, tx, pr, now, coding)
		requireTask(t, tx, review, now, human)
		requireTask(t, tx, otherIssue, now, other)
	})
	requireCount(t, state.db, 3, `SELECT count(*) FROM tasks WHERE state = 'PROVISIONING'
		AND generation = 0 AND sprite_name IS NULL AND model_alias = 'custom-default'
		AND last_active_at = ?1 AND created_at = ?1 AND updated_at = ?1`, timestamp(now))
	requireCount(t, state.db, 1, `SELECT count(*) FROM tasks WHERE id = ? AND repo_id = 1
		AND issue_number = 7 AND pr_number = 11 AND branch_name = 'mylca/issue-7'
		AND pr_base_ref = 'trunk' AND fork_repo_id = 101 AND is_bot_authored_pr = 1`, coding.ID)
	requireCount(t, state.db, 1, `SELECT count(*) FROM tasks WHERE id = ? AND repo_id = 2
		AND pr_number = 11 AND issue_number IS NULL AND branch_name IS NULL
		AND pr_base_ref = 'release' AND fork_repo_id IS NULL AND is_bot_authored_pr = 0`, human.ID)
}

func TestDormantRenameClosureAndReplacement(t *testing.T) {
	state := openTestStore(t, filepath.Join(t.TempDir(), "state.db"))
	ctx := t.Context()
	now := time.Now()
	issue, pr := assignment(), closedPR()
	var task Task
	inTransaction(t, state, func(tx *Tx) {
		task = createTask(t, tx, issue, 101, now)
		if err := tx.LinkPR(ctx, task.ID, pr.PRNumber, now); err != nil {
			t.Fatal(err)
		}
	})
	exec(t, state.db, "UPDATE tasks SET state = 'ACTIVE', generation = 3, model_alias = 'chosen'")
	task.PRNumber, task.State, task.ModelAlias = pr.PRNumber, "ACTIVE", "chosen"
	task.Generation = 3
	inTransaction(t, state, func(tx *Tx) {
		requireTask(t, tx, issue, now, task)
	})
	exec(t, state.db, "UPDATE tasks SET state = 'DORMANT'")
	now = now.Add(time.Hour)
	comment := pr
	comment.EventType, comment.Action, comment.DeliveryID = "issue_comment", "created", "mention"
	task.State, task.RepoFullName = "DORMANT", comment.RepoFullName
	issue.RepoFullName = comment.RepoFullName
	request := TurnRequest{Event: comment, Mode: "CODE"}
	inTransaction(t, state, func(tx *Tx) {
		requireTask(t, tx, comment, now, task)
		requireTask(t, tx, issue, now, task)
		queueTurn(t, tx, task.ID, request, now, true)
	})
	requireCount(t, state.db, 1, `SELECT count(*) FROM tasks WHERE id = ? AND repo_full_name = ?
		AND updated_at = ? AND generation = 3 AND sprite_name IS NULL AND state = 'DORMANT'
		AND model_alias = 'chosen' AND fork_repo_id = 101`, task.ID, comment.RepoFullName, timestamp(now))

	requireDelivery(t, state, pr, now, true)
	inTransaction(t, state, func(tx *Tx) {
		for _, target := range []github.Event{issue, comment} {
			if _, err := tx.FindTask(ctx, target, now); !errors.Is(err, sql.ErrNoRows) {
				t.Fatalf("destroyed task lookup = %v", err)
			}
		}
		replacement := createTask(t, tx, issue, 101, now)
		if err := tx.LinkPR(ctx, replacement.ID, pr.PRNumber, now); err != nil {
			t.Fatal(err)
		}
		replacement.PRNumber = pr.PRNumber
		requireTask(t, tx, issue, now, replacement)
		requireTask(t, tx, comment, now, replacement)
		request.Event.DeliveryID = "late"
		if _, _, err := tx.QueueTurn(ctx, task.ID, request, now); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("queue on destroyed task = %v", err)
		}
	})
	requireCount(t, state.db, 1, "SELECT count(*) FROM turns WHERE status = 'SUPERSEDED'")
	requireCount(t, state.db, 0, "SELECT count(*) FROM turns WHERE status = 'QUEUED'")
}

func TestTaskCreationGuards(t *testing.T) {
	state := openTestStore(t, filepath.Join(t.TempDir(), "state.db"))
	now := time.Now()
	inTransaction(t, state, func(tx *Tx) {
		comment := reviewRequest()
		comment.EventType, comment.Action = "issue_comment", "created"
		if _, err := tx.FindTask(t.Context(), comment, now); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("untracked comment lookup = %v", err)
		}
		if _, err := tx.CreateTask(t.Context(), comment, 0, "model", now); err == nil {
			t.Fatal("created task from comment")
		}
		if _, err := tx.CreateTask(t.Context(), assignment(), 0, "model", now); err == nil {
			t.Fatal("created coding task without fork")
		}
	})
	requireCount(t, state.db, 0, "SELECT count(*) FROM tasks")
}
