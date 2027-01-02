//go:build integration

package store

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/dkh/mylca/internal/github"
)

func TestDormancyCutoffAndConcurrentWork(t *testing.T) {
	ctx := t.Context()
	s, err := Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	now := time.Date(2026, 12, 27, 9, 0, 0, 0, time.UTC)
	cutoff := now.Add(-30 * 24 * time.Hour)
	active := func(issue int, lastActive time.Time) Task {
		t.Helper()
		task := queueTestIssueTask(t, s, 12, issue, lastActive)
		res, err := s.ReserveWorker(ctx, task.ID, lastActive)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.ActivateWorker(ctx, task.ID, res.SpriteName, res.Generation, lastActive); err != nil {
			t.Fatal(err)
		}
		return task
	}
	old := active(1, cutoff.Add(-time.Nanosecond))
	exact := active(2, cutoff)
	newer := active(3, cutoff.Add(time.Nanosecond))
	recent := active(4, cutoff.Add(-time.Hour))
	deferred := active(5, cutoff.Add(-time.Hour))
	running := active(6, cutoff.Add(-time.Hour))
	concurrent := active(7, cutoff.Add(-time.Hour))
	queueTestTurn(t, s, deferred, "deferred", now, now.Add(time.Hour))
	turn := queueTestTurn(t, s, running, "running", now, now)
	if _, err := s.ClaimNextTurn(ctx, 2, now); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.ExecContext(ctx, `UPDATE turns SET error_message = 'CI_RESET' WHERE id = ?`, turn); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.ExecContext(ctx, `UPDATE tasks SET pr_number = 99, last_pushed_sha = 'old-head',
		ci_fix_attempts = 3, ci_pause_notified = 1 WHERE id = ?`, old.ID); err != nil {
		t.Fatal(err)
	}
	want, err := s.TaskByID(ctx, old.ID)
	if err != nil {
		t.Fatal(err)
	}
	want.State = "DORMANT"

	done := make(chan error, 1)
	if err := s.WithWriteTx(ctx, func(tx *Tx) error {
		started := make(chan struct{})
		go func() {
			close(started)
			done <- s.MarkInactiveWorkersDormant(ctx, cutoff, now)
		}()
		<-started
		if _, err := tx.sql.ExecContext(ctx, `UPDATE tasks SET last_active_at = ? WHERE id = ?`, timestamp(now), recent.ID); err != nil {
			return err
		}
		_, _, err := tx.QueueTurn(ctx, concurrent.ID, TurnRequest{Mode: "CODE", Event: github.Event{
			DeliveryID: "concurrent", EventType: "issues", Action: "assigned", RepoID: 12, IssueNumber: concurrent.IssueNumber,
		}}, now)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got, err := s.TaskByID(ctx, old.ID); err != nil || got != want {
		t.Fatalf("dormant snapshot = %+v, %v; want %+v", got, err, want)
	}
	for _, task := range []Task{exact, newer, recent, deferred, running, concurrent} {
		if got, err := s.TaskByID(ctx, task.ID); err != nil || got.State != "ACTIVE" {
			t.Errorf("issue #%d became %s, err=%v", task.IssueNumber, got.State, err)
		}
	}
}
