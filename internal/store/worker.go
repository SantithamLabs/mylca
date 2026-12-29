package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

var (
	ErrTaskNotFound          = errors.New("task not found")
	ErrTaskDestroyed         = errors.New("task is destroyed")
	ErrDormantCleanupPending = errors.New("dormant worker cleanup is still pending")
	ErrWorkerStateChanged    = errors.New("worker state changed")
)

// WorkerReservation is the durable Worker Sprite identity assigned to a task.
type WorkerReservation struct {
	TaskID     string
	SpriteName string
	Generation int
	NeedsFork  bool
}

// WorkerName formats the canonical Worker Sprite name for a task identity.
func WorkerName(repoID int64, issueNumber, prNumber, generation int) (string, error) {
	num := taskNumber(issueNumber, prNumber)
	if repoID <= 0 || num <= 0 || generation <= 0 {
		return "", errors.New("invalid worker identity components")
	}
	return fmt.Sprintf("wk-%d-%d-g%d", repoID, num, generation), nil
}

func taskNumber(issueNumber, prNumber int) int {
	if issueNumber > 0 {
		return issueNumber
	}
	return prNumber
}

// ReserveWorker atomically resolves or allocates a unique Worker generation
// for taskID before any external fork call:
//   - ACTIVE task with a Sprite: reuses the active Worker (NeedsFork=false).
//   - PROVISIONING task with a Sprite: reuses the pending reservation on retry (NeedsFork=true).
//   - DORMANT task with a retained Sprite: returns ErrDormantCleanupPending.
//   - PROVISIONING or DORMANT task with no Sprite: allocates MAX(generation)+1
//     across all rows (including DESTROYED) for (repo_id, num), persists the
//     name in PROVISIONING, and returns NeedsFork=true.
func (s *Store) ReserveWorker(ctx context.Context, taskID string, now time.Time) (WorkerReservation, error) {
	if taskID == "" {
		return WorkerReservation{}, ErrTaskNotFound
	}
	var res WorkerReservation
	err := s.WithWriteTx(ctx, func(tx *Tx) error {
		task, err := scanTask(tx.sql.QueryRowContext(ctx,
			`SELECT `+taskColumns+` FROM tasks WHERE id = ?`, taskID))
		if errors.Is(err, sql.ErrNoRows) {
			return ErrTaskNotFound
		}
		if err != nil {
			return fmt.Errorf("read task for worker reservation: %w", err)
		}

		switch task.State {
		case "DESTROYED":
			return ErrTaskDestroyed
		case "ACTIVE":
			if task.SpriteName == "" || task.Generation <= 0 {
				return errors.New("active task missing worker sprite identity")
			}
			res = WorkerReservation{
				TaskID:     task.ID,
				SpriteName: task.SpriteName,
				Generation: task.Generation,
				NeedsFork:  false,
			}
			return nil
		case "PROVISIONING":
			if task.SpriteName != "" {
				res = WorkerReservation{
					TaskID:     task.ID,
					SpriteName: task.SpriteName,
					Generation: task.Generation,
					NeedsFork:  true,
				}
				return nil
			}
		case "DORMANT":
			if task.SpriteName != "" {
				return ErrDormantCleanupPending
			}
		default:
			return fmt.Errorf("unsupported task state %q", task.State)
		}

		num := taskNumber(task.IssueNumber, task.PRNumber)
		if task.RepoID <= 0 || num <= 0 {
			return errors.New("task requires repository and issue or PR number")
		}

		var maxGen int
		if err := tx.sql.QueryRowContext(ctx, `SELECT COALESCE(MAX(generation), 0)
			FROM tasks
			WHERE repo_id = ? AND COALESCE(issue_number, pr_number) = ?`,
			task.RepoID, num).Scan(&maxGen); err != nil {
			return fmt.Errorf("query max worker generation: %w", err)
		}

		nextGen := maxGen + 1
		spriteName, err := WorkerName(task.RepoID, task.IssueNumber, task.PRNumber, nextGen)
		if err != nil {
			return err
		}

		r, err := tx.sql.ExecContext(ctx, `UPDATE tasks
			SET state = 'PROVISIONING', generation = ?, sprite_name = ?, updated_at = ?
			WHERE id = ? AND state IN ('PROVISIONING', 'DORMANT') AND sprite_name IS NULL`,
			nextGen, spriteName, timestamp(now), task.ID)
		if err != nil {
			return fmt.Errorf("persist worker reservation: %w", err)
		}
		if n, err := r.RowsAffected(); err != nil || n != 1 {
			return ErrWorkerStateChanged
		}

		res = WorkerReservation{
			TaskID:     task.ID,
			SpriteName: spriteName,
			Generation: nextGen,
			NeedsFork:  true,
		}
		return nil
	})
	if err != nil {
		return WorkerReservation{}, err
	}
	return res, nil
}

// ActivateWorker transitions a PROVISIONING task to ACTIVE only if its exact
// reserved sprite name and generation remain current (preventing activation
// after concurrent PR closure).
func (s *Store) ActivateWorker(ctx context.Context, taskID, spriteName string, generation int, now time.Time) error {
	return s.WithWriteTx(ctx, func(tx *Tx) error {
		r, err := tx.sql.ExecContext(ctx, `UPDATE tasks
			SET state = 'ACTIVE', updated_at = ?
			WHERE id = ? AND state = 'PROVISIONING' AND sprite_name = ? AND generation = ?`,
			timestamp(now), taskID, spriteName, generation)
		if err != nil {
			return fmt.Errorf("activate worker: %w", err)
		}
		if n, err := r.RowsAffected(); err != nil || n != 1 {
			return ErrWorkerStateChanged
		}
		return nil
	})
}

// MarkInactiveWorkersDormant checks inactivity and the absence of work at the
// same write that retires the Worker. Its identity remains until deletion.
func (s *Store) MarkInactiveWorkersDormant(ctx context.Context, cutoff, now time.Time) error {
	return s.WithWriteTx(ctx, func(tx *Tx) error {
		_, err := tx.sql.ExecContext(ctx, `UPDATE tasks SET state = 'DORMANT', updated_at = ?
			WHERE state = 'ACTIVE' AND last_active_at < ?
			AND NOT EXISTS (SELECT 1 FROM turns WHERE task_id = tasks.id
				AND status IN ('QUEUED', 'RUNNING'))`, timestamp(now), timestamp(cutoff))
		if err != nil {
			return fmt.Errorf("mark inactive Workers dormant: %w", err)
		}
		return nil
	})
}

// WorkerDeletion is a snapshot of the exact generation pending deletion.
type WorkerDeletion struct {
	TaskID     string
	SpriteName string
	Generation int
}

// PendingWorkerDeletions gives dispatched work until its original deadline
// to report the outcome of any GitHub request already in flight at closure.
func (s *Store) PendingWorkerDeletions(ctx context.Context, now time.Time) ([]WorkerDeletion, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, sprite_name, generation FROM tasks
		WHERE state IN ('DORMANT', 'DESTROYED') AND sprite_name IS NOT NULL
		AND NOT EXISTS (SELECT 1 FROM turns WHERE task_id = tasks.id
			AND status = 'RUNNING' AND deadline_at > ?)
		ORDER BY id`, timestamp(now))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var pending []WorkerDeletion
	for rows.Next() {
		var d WorkerDeletion
		if err := rows.Scan(&d.TaskID, &d.SpriteName, &d.Generation); err != nil {
			return nil, err
		}
		pending = append(pending, d)
	}
	return pending, rows.Err()
}

// ClearSpriteName clears only the generation whose deletion was confirmed.
func (s *Store) ClearSpriteName(ctx context.Context, taskID, spriteName string, generation int, now time.Time) (bool, error) {
	if taskID == "" || spriteName == "" {
		return false, nil
	}
	var cleared bool
	err := s.WithWriteTx(ctx, func(tx *Tx) error {
		r, err := tx.sql.ExecContext(ctx, `UPDATE tasks
			SET sprite_name = NULL, updated_at = ?
			WHERE id = ? AND state IN ('DORMANT', 'DESTROYED') AND sprite_name = ? AND generation = ?`,
			timestamp(now), taskID, spriteName, generation)
		if err != nil {
			return fmt.Errorf("clear sprite name: %w", err)
		}
		n, err := r.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			return nil
		}
		// Destruction confirms termination even if the sidecar was unreachable.
		// Retire any unacknowledged result on this generation in the same commit.
		if _, err := tx.sql.ExecContext(ctx, `DELETE FROM pending_acks WHERE sprite_name = ?`, spriteName); err != nil {
			return err
		}
		if _, err := tx.sql.ExecContext(ctx, `DELETE FROM turn_deferrals WHERE turn_id IN (
			SELECT id FROM turns WHERE task_id = ? AND status = 'RUNNING')`, taskID); err != nil {
			return err
		}
		if _, err := tx.sql.ExecContext(ctx, `UPDATE turns
			SET status = 'SUPERSEDED', finished_at = ?, error_message = 'PR_CLOSED'
			WHERE task_id = ? AND status = 'RUNNING'`, timestamp(now), taskID); err != nil {
			return err
		}
		cleared = true
		return nil
	})
	return cleared && err == nil, err
}

// TaskByID reads the current durable task snapshot by ID.
func (s *Store) TaskByID(ctx context.Context, taskID string) (Task, error) {
	task, err := scanTask(s.db.QueryRowContext(ctx, `SELECT `+taskColumns+` FROM tasks WHERE id = ?`, taskID))
	if errors.Is(err, sql.ErrNoRows) {
		return Task{}, ErrTaskNotFound
	}
	return task, err
}
