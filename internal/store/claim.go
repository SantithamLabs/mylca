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

const DefaultMaxConcurrentWorkers int64 = 2

var (
	ErrNoReadyTurn      = errors.New("no eligible ready turn")
	ErrCapacityFull     = errors.New("worker concurrency limit reached")
	ErrTurnNotClaimable = errors.New("turn is no longer claimable")
)

// Turn holds durable turn state needed for admission, dispatch and recovery.
type Turn struct {
	ID           string
	TaskID       string
	DedupKey     string
	TriggerType  string
	Mode         string
	Event        github.Event
	Status       string
	QueuedAt     time.Time
	ReadyAfter   time.Time
	StartedAt    time.Time
	DispatchedAt time.Time
	DeadlineAt   time.Time
	FinishedAt   time.Time
	ErrorMessage string
}

// ClaimedTurn pairs a turn with its task snapshot from the same read or transaction.
type ClaimedTurn struct {
	Turn Turn
	Task Task
}

const turnColumns = `t.id, t.task_id, t.dedup_key, t.trigger_type, t.mode, t.payload_json,
	t.status, t.queued_at, t.ready_after, COALESCE(t.started_at, ''),
	COALESCE(t.dispatched_at, ''), COALESCE(t.deadline_at, ''),
	COALESCE(t.finished_at, ''), COALESCE(t.error_message, '')`

const joinedTaskColumns = `tk.id, tk.repo_id, tk.repo_full_name, COALESCE(tk.fork_repo_id, 0),
	COALESCE(tk.issue_number, 0), COALESCE(tk.pr_number, 0), COALESCE(tk.branch_name, ''),
	tk.pr_base_ref, tk.is_bot_authored_pr, tk.model_alias, tk.state, tk.generation,
	COALESCE(tk.sprite_name, ''), COALESCE(tk.last_pushed_sha, '')`

type rowScanner interface {
	Scan(dest ...any) error
}

func scanTurnAndTask(sc rowScanner) (ClaimedTurn, error) {
	var ct ClaimedTurn
	var payload, queuedAt, readyAfter, startedAt, dispatchedAt, deadlineAt, finishedAt string
	err := sc.Scan(
		&ct.Turn.ID, &ct.Turn.TaskID, &ct.Turn.DedupKey, &ct.Turn.TriggerType,
		&ct.Turn.Mode, &payload, &ct.Turn.Status, &queuedAt, &readyAfter,
		&startedAt, &dispatchedAt, &deadlineAt, &finishedAt, &ct.Turn.ErrorMessage,
		&ct.Task.ID, &ct.Task.RepoID, &ct.Task.RepoFullName, &ct.Task.ForkRepoID,
		&ct.Task.IssueNumber, &ct.Task.PRNumber, &ct.Task.BranchName, &ct.Task.BaseRef,
		&ct.Task.IsBotAuthoredPR, &ct.Task.ModelAlias, &ct.Task.State, &ct.Task.Generation,
		&ct.Task.SpriteName, &ct.Task.LastPushedSHA,
	)
	if err != nil {
		return ClaimedTurn{}, err
	}
	if err := json.Unmarshal([]byte(payload), &ct.Turn.Event); err != nil {
		return ClaimedTurn{}, fmt.Errorf("decode turn %q payload: %w", ct.Turn.ID, err)
	}
	if ct.Turn.QueuedAt, err = parseRequiredTimestamp(queuedAt); err != nil {
		return ClaimedTurn{}, fmt.Errorf("parse turn %q queued_at: %w", ct.Turn.ID, err)
	}
	if ct.Turn.ReadyAfter, err = parseRequiredTimestamp(readyAfter); err != nil {
		return ClaimedTurn{}, fmt.Errorf("parse turn %q ready_after: %w", ct.Turn.ID, err)
	}
	if ct.Turn.StartedAt, err = parseOptionalTimestamp(startedAt); err != nil {
		return ClaimedTurn{}, fmt.Errorf("parse turn %q started_at: %w", ct.Turn.ID, err)
	}
	if ct.Turn.DispatchedAt, err = parseOptionalTimestamp(dispatchedAt); err != nil {
		return ClaimedTurn{}, fmt.Errorf("parse turn %q dispatched_at: %w", ct.Turn.ID, err)
	}
	if ct.Turn.DeadlineAt, err = parseOptionalTimestamp(deadlineAt); err != nil {
		return ClaimedTurn{}, fmt.Errorf("parse turn %q deadline_at: %w", ct.Turn.ID, err)
	}
	if ct.Turn.FinishedAt, err = parseOptionalTimestamp(finishedAt); err != nil {
		return ClaimedTurn{}, fmt.Errorf("parse turn %q finished_at: %w", ct.Turn.ID, err)
	}
	return ct, nil
}

func parseRequiredTimestamp(raw string) (time.Time, error) {
	return time.Parse(time.RFC3339Nano, raw)
}

func parseOptionalTimestamp(raw string) (time.Time, error) {
	if raw == "" {
		return time.Time{}, nil
	}
	return time.Parse(time.RFC3339Nano, raw)
}

// occupiedSlotsQuery counts every distinct task consuming a concurrency slot:
//   - any task with a RUNNING turn (provisioning, uncertain dispatch, active
//     execution, or unconfirmed cancellation), OR
//   - any DESTROYED task with a retained sprite_name (pending terminal cleanup),
//     counted once in place of its cancelled work.
//
// Idle ACTIVE and DORMANT Workers without a RUNNING turn consume zero slots.
const occupiedSlotsQuery = `SELECT COUNT(*) FROM tasks
WHERE (state = 'DESTROYED' AND sprite_name IS NOT NULL AND sprite_name != '')
   OR EXISTS (
       SELECT 1 FROM turns
       WHERE turns.task_id = tasks.id AND turns.status = 'RUNNING'
   )`

// OccupiedSlots reconstructs current Worker concurrency occupancy from SQLite.
func (s *Store) OccupiedSlots(ctx context.Context) (int64, error) {
	var count int64
	if err := s.db.QueryRowContext(ctx, occupiedSlotsQuery).Scan(&count); err != nil {
		return 0, fmt.Errorf("count occupied worker slots: %w", err)
	}
	return count, nil
}

// OccupiedSlots counts occupied Worker slots inside an active transaction.
func (tx *Tx) OccupiedSlots(ctx context.Context) (int64, error) {
	var count int64
	if err := tx.sql.QueryRowContext(ctx, occupiedSlotsQuery).Scan(&count); err != nil {
		return 0, fmt.Errorf("count occupied worker slots: %w", err)
	}
	return count, nil
}

// ReadyTurns returns eligible ready QUEUED turns in FIFO queue order for
// external admission checks outside SQLite transactions.
func (s *Store) ReadyTurns(ctx context.Context, now time.Time) ([]ClaimedTurn, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+turnColumns+`, `+joinedTaskColumns+`
		FROM turns t
		JOIN tasks tk ON tk.id = t.task_id
		WHERE t.status = 'QUEUED'
		  AND t.ready_after <= ?
		  AND tk.state != 'DESTROYED'
		  AND NOT EXISTS (
		      SELECT 1 FROM turns r
		      WHERE r.task_id = t.task_id AND r.status = 'RUNNING'
		  )
		ORDER BY t.queued_at ASC, t.rowid ASC`, timestamp(now))
	if err != nil {
		return nil, fmt.Errorf("list ready turns: %w", err)
	}
	defer rows.Close()

	var turns []ClaimedTurn
	for rows.Next() {
		ct, err := scanTurnAndTask(rows)
		if err != nil {
			return nil, err
		}
		turns = append(turns, ct)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return turns, nil
}

// NextReadyAt returns the earliest future ready_after among QUEUED turns on
// eligible tasks without an active turn, or zero time when none exist.
func (s *Store) NextReadyAt(ctx context.Context, now time.Time) (time.Time, error) {
	var raw string
	err := s.db.QueryRowContext(ctx, `SELECT COALESCE(MIN(t.ready_after), '')
		FROM turns t
		JOIN tasks tk ON tk.id = t.task_id
		WHERE t.status = 'QUEUED'
		  AND t.ready_after > ?
		  AND tk.state != 'DESTROYED'
		  AND NOT EXISTS (
		      SELECT 1 FROM turns r
		      WHERE r.task_id = t.task_id AND r.status = 'RUNNING'
		  )`, timestamp(now)).Scan(&raw)
	if err != nil {
		return time.Time{}, fmt.Errorf("query next ready turn: %w", err)
	}
	return parseOptionalTimestamp(raw)
}

// ClaimNextTurn atomically selects the first eligible ready QUEUED turn and
// transitions it to RUNNING within maxConcurrent (default 2) and one running
// turn per task.
func (s *Store) ClaimNextTurn(ctx context.Context, maxConcurrent int64, now time.Time) (ClaimedTurn, error) {
	limit, err := normalizeConcurrencyLimit(maxConcurrent)
	if err != nil {
		return ClaimedTurn{}, err
	}
	var claimed ClaimedTurn
	err = s.WithWriteTx(ctx, func(tx *Tx) error {
		occupied, err := tx.OccupiedSlots(ctx)
		if err != nil {
			return err
		}
		if occupied >= limit {
			return ErrCapacityFull
		}

		nowTS := timestamp(now)
		var turnID string
		err = tx.sql.QueryRowContext(ctx, `SELECT t.id
			FROM turns t
			JOIN tasks tk ON tk.id = t.task_id
			WHERE t.status = 'QUEUED'
			  AND t.ready_after <= ?
			  AND tk.state != 'DESTROYED'
			  AND NOT (tk.state = 'DORMANT' AND tk.sprite_name IS NOT NULL AND tk.sprite_name != '')
			  AND NOT EXISTS (
			      SELECT 1 FROM turns r
			      WHERE r.task_id = t.task_id AND r.status = 'RUNNING'
			  )
			ORDER BY t.queued_at ASC, t.rowid ASC
			LIMIT 1`, nowTS).Scan(&turnID)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNoReadyTurn
		}
		if err != nil {
			return fmt.Errorf("select ready turn: %w", err)
		}

		res, err := tx.sql.ExecContext(ctx, `UPDATE turns
			SET status = 'RUNNING', started_at = ?
			WHERE id = ? AND status = 'QUEUED' AND ready_after <= ?`,
			nowTS, turnID, nowTS)
		if err != nil {
			return fmt.Errorf("transition turn to RUNNING: %w", err)
		}
		if n, err := res.RowsAffected(); err != nil || n != 1 {
			return ErrTurnNotClaimable
		}
		if _, err := tx.sql.ExecContext(ctx, `DELETE FROM turn_deferrals WHERE turn_id = ?`, turnID); err != nil {
			return fmt.Errorf("clear turn deferral: %w", err)
		}

		claimed, err = scanTurnAndTask(tx.sql.QueryRowContext(ctx,
			`SELECT `+turnColumns+`, `+joinedTaskColumns+`
			 FROM turns t JOIN tasks tk ON tk.id = t.task_id
			 WHERE t.id = ?`, turnID))
		return err
	})
	if err != nil {
		return ClaimedTurn{}, err
	}
	return claimed, nil
}

// ClaimTurn rechecks task state, recorded identities, turn readiness and global
// capacity in one write transaction before transitioning turnID to RUNNING.
func (s *Store) ClaimTurn(ctx context.Context, turnID string, expected Task, updatedRepoFullName string, maxConcurrent int64, now time.Time) (ClaimedTurn, error) {
	if turnID == "" {
		return ClaimedTurn{}, ErrTurnNotClaimable
	}
	limit, err := normalizeConcurrencyLimit(maxConcurrent)
	if err != nil {
		return ClaimedTurn{}, err
	}
	var claimed ClaimedTurn
	err = s.WithWriteTx(ctx, func(tx *Tx) error {
		occupied, err := tx.OccupiedSlots(ctx)
		if err != nil {
			return err
		}
		if occupied >= limit {
			return ErrCapacityFull
		}

		current, err := scanTurnAndTask(tx.sql.QueryRowContext(ctx,
			`SELECT `+turnColumns+`, `+joinedTaskColumns+`
			 FROM turns t JOIN tasks tk ON tk.id = t.task_id
			 WHERE t.id = ?`, turnID))
		if errors.Is(err, sql.ErrNoRows) {
			return ErrTurnNotClaimable
		}
		if err != nil {
			return err
		}

		nowUTC := now.UTC()
		if current.Turn.Status != "QUEUED" || current.Turn.ReadyAfter.After(nowUTC) {
			return ErrTurnNotClaimable
		}
		if current.Task.State == "DESTROYED" || current.Task != expected {
			return ErrTurnNotClaimable
		}
		if current.Task.State == "DORMANT" && current.Task.SpriteName != "" {
			return ErrTurnNotClaimable
		}

		var running int
		if err := tx.sql.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM turns WHERE task_id = ? AND status = 'RUNNING'`,
			current.Task.ID).Scan(&running); err != nil {
			return err
		}
		if running > 0 {
			return ErrTurnNotClaimable
		}

		nowTS := timestamp(nowUTC)
		if updatedRepoFullName != "" && updatedRepoFullName != current.Task.RepoFullName {
			if _, err := tx.sql.ExecContext(ctx,
				`UPDATE tasks SET repo_full_name = ?, updated_at = ? WHERE id = ?`,
				updatedRepoFullName, nowTS, current.Task.ID); err != nil {
				return fmt.Errorf("refresh task repo name during claim: %w", err)
			}
			current.Task.RepoFullName = updatedRepoFullName
		}

		res, err := tx.sql.ExecContext(ctx, `UPDATE turns
			SET status = 'RUNNING', started_at = ?
			WHERE id = ? AND status = 'QUEUED' AND ready_after <= ?`,
			nowTS, turnID, nowTS)
		if err != nil {
			return fmt.Errorf("claim turn %q: %w", turnID, err)
		}
		if n, err := res.RowsAffected(); err != nil || n != 1 {
			return ErrTurnNotClaimable
		}
		if _, err := tx.sql.ExecContext(ctx, `DELETE FROM turn_deferrals WHERE turn_id = ?`, turnID); err != nil {
			return fmt.Errorf("clear turn deferral: %w", err)
		}

		current.Turn.Status = "RUNNING"
		current.Turn.StartedAt = nowUTC
		claimed = current
		return nil
	})
	if err != nil {
		return ClaimedTurn{}, err
	}
	return claimed, nil
}

func normalizeConcurrencyLimit(maxConcurrent int64) (int64, error) {
	if maxConcurrent == 0 {
		return DefaultMaxConcurrentWorkers, nil
	}
	if maxConcurrent < 0 {
		return 0, errors.New("max_concurrent_workers must be positive")
	}
	return maxConcurrent, nil
}
