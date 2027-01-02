package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
)

// Report is a read-only summary of the durable state: task and turn totals,
// their breakdowns, the most recent turns and the tasks with the most turns.
// It is the wire format of `glue-router dbdump`, which `mylca status` reads
// over a remote exec, and the same shape that command prints as JSON.
type Report struct {
	TasksTotal     int64            `json:"tasks_total"`
	TasksByState   map[string]int64 `json:"tasks_by_state"`
	TasksByKind    map[string]int64 `json:"tasks_by_kind"`
	TurnsTotal     int64            `json:"turns_total"`
	TurnsByStatus  map[string]int64 `json:"turns_by_status"`
	TurnsByMode    map[string]int64 `json:"turns_by_mode"`
	TurnsByTrigger map[string]int64 `json:"turns_by_trigger"`

	DeliveriesTotal     int64 `json:"deliveries_total"`
	DeliveriesProcessed int64 `json:"deliveries_processed"`
	DeliveriesPending   int64 `json:"deliveries_pending"`

	LongestTasks []TaskRank   `json:"longest_tasks"`
	RecentTurns  []RecentTurn `json:"recent_turns"`
}

// TaskRank is a task and the number of turns recorded against it.
type TaskRank struct {
	TaskID string `json:"task_id"`
	Repo   string `json:"repo"`
	Issue  int64  `json:"issue"`
	PR     int64  `json:"pr"`
	State  string `json:"state"`
	Turns  int64  `json:"turns"`
}

// RecentTurn is one turn plus the task context an operator needs to read it.
type RecentTurn struct {
	ID         string `json:"id"`
	TaskID     string `json:"task_id"`
	Mode       string `json:"mode"`
	Trigger    string `json:"trigger"`
	Status     string `json:"status"`
	Repo       string `json:"repo"`
	Issue      int64  `json:"issue,omitempty"`
	PR         int64  `json:"pr,omitempty"`
	QueuedAt   string `json:"queued_at"`
	StartedAt  string `json:"started_at,omitempty"`
	FinishedAt string `json:"finished_at,omitempty"`
	Error      string `json:"error,omitempty"`
}

// OpenReadOnly opens the state database for reads without initializing the
// schema or taking a write lock, so it is safe to run beside a live router.
// The parent directory must exist.
func OpenReadOnly(ctx context.Context, path string) (*sql.DB, error) {
	if path == "" {
		return nil, errors.New("state database path is required")
	}
	file, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("resolve state database path: %w", err)
	}
	// mode=ro keeps the connection read-only; a WAL reader still needs to
	// create or open the -shm file, so the state directory must stay writable.
	dsn := url.URL{
		Scheme:   "file",
		Path:     filepath.ToSlash(file),
		RawQuery: "mode=ro&_busy_timeout=5000",
	}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		return nil, fmt.Errorf("open state database: %w", err)
	}
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, fmt.Errorf("open state database: %w", err)
	}
	return db, nil
}

// Grouping by the second output column keeps each aggregate a single SELECT.
const reportCountsQuery = `
SELECT 'task_state', state, count(*) FROM tasks GROUP BY state
UNION ALL
SELECT 'task_kind', CASE WHEN issue_number IS NULL THEN 'review'
                         WHEN pr_number IS NOT NULL THEN 'issue-with-pr'
                         ELSE 'issue' END, count(*) FROM tasks GROUP BY 2
UNION ALL
SELECT 'turn_status', status, count(*) FROM turns GROUP BY status
UNION ALL
SELECT 'turn_mode', mode, count(*) FROM turns GROUP BY mode
UNION ALL
SELECT 'turn_trigger', trigger_type, count(*) FROM turns GROUP BY trigger_type
UNION ALL
SELECT 'delivery', CASE WHEN processed_at IS NULL THEN 'pending' ELSE 'processed' END,
       count(*) FROM inbox GROUP BY 2
`

const reportLongestQuery = `
SELECT t.id, t.repo_full_name, COALESCE(t.issue_number, 0), COALESCE(t.pr_number, 0), t.state, c.turns
FROM (SELECT task_id, count(*) AS turns FROM turns GROUP BY task_id
      ORDER BY turns DESC, task_id DESC LIMIT 3) AS c
JOIN tasks AS t ON t.id = c.task_id
ORDER BY c.turns DESC, c.task_id DESC
`

const reportRecentQuery = `
SELECT t.id, t.task_id, t.mode, t.trigger_type, t.status, k.repo_full_name,
       COALESCE(k.issue_number, 0), COALESCE(k.pr_number, 0), t.queued_at,
       COALESCE(t.started_at, ''), COALESCE(t.finished_at, ''), COALESCE(t.error_message, '')
FROM turns AS t JOIN tasks AS k ON k.id = t.task_id
ORDER BY t.queued_at DESC, t.id DESC LIMIT ?
`

// CollectReport reads the durable state without writing. Call it on a
// read-only connection so a status check can never mutate the deployment.
func CollectReport(ctx context.Context, db *sql.DB, limit int) (Report, error) {
	if limit < 1 {
		return Report{}, errors.New("recent turn limit must be positive")
	}
	r := Report{
		TasksByState:   map[string]int64{},
		TasksByKind:    map[string]int64{},
		TurnsByStatus:  map[string]int64{},
		TurnsByMode:    map[string]int64{},
		TurnsByTrigger: map[string]int64{},
	}

	if err := collectCounts(ctx, db, &r); err != nil {
		return Report{}, err
	}
	if err := collectLongest(ctx, db, &r); err != nil {
		return Report{}, err
	}
	if err := collectRecent(ctx, db, limit, &r); err != nil {
		return Report{}, err
	}

	r.TasksTotal = sumCounts(r.TasksByState)
	r.TurnsTotal = sumCounts(r.TurnsByStatus)
	r.DeliveriesTotal = r.DeliveriesProcessed + r.DeliveriesPending
	return r, nil
}

func collectCounts(ctx context.Context, db *sql.DB, r *Report) error {
	rows, err := db.QueryContext(ctx, reportCountsQuery)
	if err != nil {
		return fmt.Errorf("count state rows: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var dimension, value string
		var count int64
		if err := rows.Scan(&dimension, &value, &count); err != nil {
			return fmt.Errorf("count state rows: %w", err)
		}
		switch dimension {
		case "task_state":
			r.TasksByState[value] = count
		case "task_kind":
			r.TasksByKind[value] = count
		case "turn_status":
			r.TurnsByStatus[value] = count
		case "turn_mode":
			r.TurnsByMode[value] = count
		case "turn_trigger":
			r.TurnsByTrigger[value] = count
		case "delivery":
			switch value {
			case "pending":
				r.DeliveriesPending = count
			case "processed":
				r.DeliveriesProcessed = count
			}
		}
	}
	return rows.Err()
}

func collectLongest(ctx context.Context, db *sql.DB, r *Report) error {
	rows, err := db.QueryContext(ctx, reportLongestQuery)
	if err != nil {
		return fmt.Errorf("rank tasks by turns: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var rank TaskRank
		if err := rows.Scan(&rank.TaskID, &rank.Repo, &rank.Issue, &rank.PR, &rank.State, &rank.Turns); err != nil {
			return fmt.Errorf("rank tasks by turns: %w", err)
		}
		r.LongestTasks = append(r.LongestTasks, rank)
	}
	return rows.Err()
}

func collectRecent(ctx context.Context, db *sql.DB, limit int, r *Report) error {
	rows, err := db.QueryContext(ctx, reportRecentQuery, limit)
	if err != nil {
		return fmt.Errorf("read recent turns: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var turn RecentTurn
		if err := rows.Scan(&turn.ID, &turn.TaskID, &turn.Mode, &turn.Trigger, &turn.Status,
			&turn.Repo, &turn.Issue, &turn.PR, &turn.QueuedAt, &turn.StartedAt, &turn.FinishedAt, &turn.Error); err != nil {
			return fmt.Errorf("read recent turns: %w", err)
		}
		r.RecentTurns = append(r.RecentTurns, turn)
	}
	return rows.Err()
}

func sumCounts(counts map[string]int64) int64 {
	var total int64
	for _, count := range counts {
		total += count
	}
	return total
}
