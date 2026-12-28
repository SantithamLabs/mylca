package store

import (
	"context"
	"time"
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
