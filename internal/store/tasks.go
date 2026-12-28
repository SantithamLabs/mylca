package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/dkh/mylca/internal/github"
)

// Task contains the identity and lifecycle fields needed for routing.
// A zero number or empty branch represents a missing association.
type Task struct {
	ID              string
	RepoID          int64
	RepoFullName    string
	ForkRepoID      int64
	IssueNumber     int
	PRNumber        int
	BranchName      string
	BaseRef         string
	IsBotAuthoredPR bool
	ModelAlias      string
	State           string
	Generation      int
	SpriteName      string
	LastPushedSHA   string
	ciRevision      int64 // Compared by ClaimDelivery for CI reads only.
}

const taskColumns = `id, repo_id, repo_full_name, COALESCE(fork_repo_id, 0),
	COALESCE(issue_number, 0), COALESCE(pr_number, 0), COALESCE(branch_name, ''),
	pr_base_ref, is_bot_authored_pr, model_alias, state, generation,
	COALESCE(sprite_name, ''), COALESCE(last_pushed_sha, '')`

func scanTask(row *sql.Row) (Task, error) {
	var task Task
	err := row.Scan(&task.ID, &task.RepoID, &task.RepoFullName, &task.ForkRepoID,
		&task.IssueNumber, &task.PRNumber, &task.BranchName, &task.BaseRef,
		&task.IsBotAuthoredPR, &task.ModelAlias, &task.State, &task.Generation,
		&task.SpriteName, &task.LastPushedSHA)
	return task, err
}

// Match the same live identity on lookup and enqueue. Keep the two predicates
// separate so SQLite can use the corresponding partial unique index.
func taskTarget(event github.Event) (string, int, error) {
	const live = "repo_id = ? AND state != 'DESTROYED' AND "
	switch {
	case event.IssueNumber > 0 && event.PRNumber == 0:
		return live + "issue_number = ?", event.IssueNumber, nil
	case event.PRNumber > 0 && event.IssueNumber == 0:
		return live + "pr_number = ?", event.PRNumber, nil
	default:
		return "", 0, errors.New("expected one issue or PR number")
	}
}

type taskReader interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func lookupTask(ctx context.Context, db taskReader, event github.Event) (Task, error) {
	match, number, err := taskTarget(event)
	if err != nil {
		return Task{}, err
	}
	return scanTask(db.QueryRowContext(ctx, `SELECT `+taskColumns+` FROM tasks WHERE `+match,
		event.RepoID, number))
}

// FindTask resolves a normalized event without creating work. It returns
// sql.ErrNoRows for an untracked target. Pass the current upstream name so a
// rename is recorded in the same transaction as routing.
func (tx *Tx) FindTask(ctx context.Context, event github.Event, now time.Time) (Task, error) {
	task, err := lookupTask(ctx, tx.sql, event)
	if err != nil {
		return Task{}, err
	}
	if event.RepoFullName != "" && event.RepoFullName != task.RepoFullName {
		_, err := tx.sql.ExecContext(ctx, `UPDATE tasks SET repo_full_name = ?, updated_at = ?
			WHERE id = ?`, event.RepoFullName, timestamp(now), task.ID)
		if err != nil {
			return Task{}, fmt.Errorf("refresh repository name: %w", err)
		}
		task.RepoFullName = event.RepoFullName
	}
	return task, nil
}

// CreateTask records a verified assignment or human PR review request.
// The caller checks eligibility and supplies the verified fork ID for coding
// tasks (zero for reviews) and the deployment's default model alias.
func (tx *Tx) CreateTask(ctx context.Context, event github.Event, forkRepoID int64, defaultModel string, now time.Time) (Task, error) {
	if event.RepoID <= 0 || strings.TrimSpace(event.RepoFullName) == "" ||
		strings.TrimSpace(event.BaseRef) == "" || strings.TrimSpace(defaultModel) == "" {
		return Task{}, errors.New("task requires repository, base ref and default model")
	}

	var branch string
	switch event.EventType + "." + event.Action {
	case "issues.assigned":
		if event.IssueNumber <= 0 || event.PRNumber != 0 || forkRepoID <= 0 || forkRepoID == event.RepoID {
			return Task{}, errors.New("assignment requires an issue and verified fork")
		}
		branch = fmt.Sprintf("mylca/issue-%d", event.IssueNumber)
	case "pull_request.review_requested":
		if event.PRNumber <= 0 || event.IssueNumber != 0 || forkRepoID != 0 {
			return Task{}, errors.New("review requires a PR without a bot fork")
		}
	default:
		return Task{}, errors.New("event cannot create a task")
	}

	id, err := newID()
	if err != nil {
		return Task{}, fmt.Errorf("generate task ID: %w", err)
	}
	task, err := scanTask(tx.sql.QueryRowContext(ctx, `INSERT INTO tasks
		(id, repo_id, repo_full_name, fork_repo_id, issue_number, pr_number, branch_name,
		 pr_base_ref, is_bot_authored_pr, model_alias, state, last_active_at, created_at, updated_at)
		VALUES (?1, ?2, ?3, NULLIF(?4, 0), NULLIF(?5, 0), NULLIF(?6, 0), NULLIF(?7, ''),
		        ?8, ?9, ?10, 'PROVISIONING', ?11, ?11, ?11) RETURNING `+taskColumns,
		id, event.RepoID, event.RepoFullName, forkRepoID, event.IssueNumber, event.PRNumber,
		branch, event.BaseRef, event.IssueNumber > 0, defaultModel, timestamp(now)))
	if err != nil {
		return Task{}, fmt.Errorf("create task: %w", err)
	}
	return task, nil
}

// LinkPR attaches a published PR to its issue task. Replaying the same
// publication is safe, but a different PR cannot replace the original.
func (tx *Tx) LinkPR(ctx context.Context, taskID string, prNumber int, now time.Time) error {
	if prNumber <= 0 {
		return errors.New("invalid PR number")
	}
	var id string
	err := tx.sql.QueryRowContext(ctx, `UPDATE tasks SET pr_number = ?1, is_bot_authored_pr = 1, updated_at = ?2
		WHERE id = ?3 AND state != 'DESTROYED' AND issue_number IS NOT NULL
		AND (pr_number IS NULL OR pr_number = ?1) RETURNING id`, prNumber, timestamp(now), taskID).Scan(&id)
	if err != nil {
		return fmt.Errorf("link task PR: %w", err)
	}
	return nil
}
