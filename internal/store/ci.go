package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/dkh/mylca/internal/github"
)

// ScheduleCI queues durable reconciliation work for the daily sweep. A push
// uses the same path inside the result transaction, before the callback ack.
func (s *Store) ScheduleCI(ctx context.Context, now time.Time) error {
	return s.WithTx(ctx, func(tx *Tx) error { return tx.scheduleCI(ctx, "", now) })
}

func (tx *Tx) scheduleCI(ctx context.Context, taskID string, now time.Time) error {
	id, err := newID()
	if err != nil {
		return err
	}
	_, err = tx.sql.ExecContext(ctx, `INSERT INTO inbox(delivery_id,repo_id,event_type,payload_json,received_at)
 SELECT ?1||id, repo_id,'ci',json_object('delivery_id',?1||id,'event_type','ci','action','reconcile',
 'repo_id',repo_id,'repo_full_name',repo_full_name,'pr_number',pr_number,
 'workflow_run',json_object('head_sha',last_pushed_sha,'head_repo_id',fork_repo_id,'head_branch',branch_name,'trigger','pull_request')),?2
 FROM tasks WHERE (?3='' OR id=?3) AND state!='DESTROYED' AND is_bot_authored_pr=1
 AND pr_number>0 AND last_pushed_sha!='' AND NOT EXISTS (
 SELECT 1 FROM inbox WHERE processed_at IS NULL AND event_type IN ('workflow_run','ci') AND repo_id=tasks.repo_id
 AND json_valid(payload_json) AND json_extract(payload_json,'$.workflow_run.trigger')='pull_request'
 AND json_extract(payload_json,'$.workflow_run.head_repo_id')=tasks.fork_repo_id
 AND json_extract(payload_json,'$.workflow_run.head_branch')=tasks.branch_name
 AND json_extract(payload_json,'$.workflow_run.head_sha')=tasks.last_pushed_sha)`, "ci:"+id+":", timestamp(now), taskID)
	return err
}

func (s *Store) Publishing(ctx context.Context, id string) (bool, error) {
	var pending bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM turns WHERE task_id=? AND mode='CODE' AND status='RUNNING')`, id).Scan(&pending)
	return pending, err
}

// QueueRepair runs under ClaimDelivery's write lock. The per-head key remains
// occupied even after a skipped, failed or completed attempt.
func (tx *Tx) QueueRepair(ctx context.Context, t Task, e github.Event, limit int64, now time.Time) error {
	var eligible bool
	err := tx.sql.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM tasks WHERE id=? AND state!='DESTROYED'
 AND is_bot_authored_pr=1 AND pr_number=? AND last_pushed_sha=? AND ci_fix_attempts<?
 AND NOT EXISTS (SELECT 1 FROM ci_pauses WHERE task_id=tasks.id))`,
		t.ID, t.PRNumber, e.WorkflowRun.HeadSHA, limit).Scan(&eligible)
	if err != nil || !eligible {
		return err
	}
	e.PRNumber, e.ForkRepoID, e.RepoFullName = t.PRNumber, t.ForkRepoID, t.RepoFullName
	for i := range e.CIFailures {
		e.CIFailures[i].ObservedAt = now.UTC()
	}
	id, inserted, err := tx.QueueTurn(ctx, t.ID, TurnRequest{Event: e, Mode: "CODE", DedupKey: "ci:" + t.LastPushedSHA}, now)
	if err != nil || inserted {
		return err
	}
	var raw []byte
	err = tx.sql.QueryRowContext(ctx, `SELECT payload_json FROM turns WHERE id=? AND status='QUEUED' AND dispatched_at IS NULL`, id).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	var first github.Event
	if err := json.Unmarshal(raw, &first); err != nil {
		return err
	}
	seen := map[int64]bool{}
	for _, f := range first.CIFailures {
		seen[f.JobID] = true
	}
	for _, f := range e.CIFailures {
		if !seen[f.JobID] {
			first.CIFailures = append(first.CIFailures, f)
			seen[f.JobID] = true
		}
	}
	data, err := json.Marshal(first)
	if err != nil {
		return err
	}
	_, err = tx.sql.ExecContext(ctx, "UPDATE turns SET payload_json=? WHERE id=?", string(data), id)
	return err
}

// pauseCI runs in the result transaction, after applying the attempt and
// linking any newly published head. Use the charging turn as the cycle key.
func (tx *Tx) pauseCI(ctx context.Context, t Task, turnID string, limit int64, now time.Time) error {
	if limit <= 0 {
		limit = 3
	}
	var reached bool
	err := tx.sql.QueryRowContext(ctx, `SELECT ci_fix_attempts>=? AND NOT EXISTS
 (SELECT 1 FROM ci_pauses WHERE task_id=tasks.id) FROM tasks WHERE id=?`, limit, t.ID).Scan(&reached)
	if err != nil || !reached || t.PRNumber == 0 {
		return err
	}
	key := "ci-pause:" + turnID
	e := github.Event{DeliveryID: key, EventType: "ci", Action: "paused", RepoID: t.RepoID, RepoFullName: t.RepoFullName,
		PRNumber: t.PRNumber, ForkRepoID: t.ForkRepoID, BaseRef: t.BaseRef}
	id, _, err := tx.QueueTurn(ctx, t.ID, TurnRequest{Event: e, Mode: "NOTICE", DedupKey: key}, now)
	if err != nil {
		return err
	}
	if _, err = tx.sql.ExecContext(ctx, "INSERT INTO ci_pauses(task_id,notice_id) VALUES(?,?)", t.ID, id); err != nil {
		return err
	}
	_, err = tx.sql.ExecContext(ctx, `UPDATE turns SET status='SUPERSEDED',finished_at=?,error_message='CI_PAUSED'
 WHERE task_id=? AND mode='CODE' AND status='QUEUED' AND json_array_length(payload_json,'$.ci_failures')>0`, timestamp(now), t.ID)
	return err
}

// AdvanceCI invalidates policy reads started before a newer observation or
// budget change, including when a separate sweep overlaps the live router.
func (tx *Tx) AdvanceCI(ctx context.Context, id string) error {
	_, err := tx.sql.ExecContext(ctx, `INSERT INTO ci_revisions(task_id,revision) VALUES(?,1)
 ON CONFLICT(task_id) DO UPDATE SET revision=revision+1`, id)
	return err
}

// ResetCI retires the current notice. A dispatched notice keeps its slot
// until the Worker has confirmed completion or cancellation.
func (tx *Tx) ResetCI(ctx context.Context, id string, now time.Time) error {
	if err := tx.AdvanceCI(ctx, id); err != nil {
		return err
	}
	if _, err := tx.sql.ExecContext(ctx, `UPDATE turns SET status=CASE WHEN status='QUEUED' THEN 'SUPERSEDED' ELSE status END,
 finished_at=CASE WHEN status='QUEUED' THEN ? END,error_message='CI_RESET'
 WHERE id=(SELECT notice_id FROM ci_pauses WHERE task_id=?) AND status IN ('QUEUED','RUNNING')`, timestamp(now), id); err != nil {
		return err
	}
	if _, err := tx.sql.ExecContext(ctx, "DELETE FROM ci_pauses WHERE task_id=?", id); err != nil {
		return err
	}
	_, err := tx.sql.ExecContext(ctx, `UPDATE tasks SET ci_fix_attempts=0,ci_pause_notified=0
 WHERE id=? AND state!='DESTROYED'`, id)
	return err
}
