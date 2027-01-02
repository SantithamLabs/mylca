//go:build integration

package store

import (
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/dkh/mylca/internal/github"
)

func TestReserveWorkerNamingReuseAndDestroyedPredecessor(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "state.db")
	s, err := Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}

	now := time.Date(2026, time.December, 12, 10, 0, 0, 0, time.UTC)

	// 1. Issue task reserves wk-{repo}-{issue}-g1.
	issueTask := queueTestIssueTask(t, s, 42, 7, now)
	r1, err := s.ReserveWorker(ctx, issueTask.ID, now)
	if err != nil {
		t.Fatal(err)
	}
	if r1.SpriteName != "wk-42-7-g1" || r1.Generation != 1 || !r1.NeedsFork {
		t.Fatalf("first reservation = %+v, want wk-42-7-g1 gen=1 NeedsFork=true", r1)
	}

	// 2. Restart before fork: reopen DB and retry ReserveWorker -> reuses pending wk-42-7-g1!
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })

	r1Retry, err := s.ReserveWorker(ctx, issueTask.ID, now.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if r1Retry != r1 {
		t.Fatalf("retry after restart = %+v, want identical %+v", r1Retry, r1)
	}

	// 3. Activate and link PR #99: active follow-up reuses wk-42-7-g1 (NeedsFork=false),
	//    and linking a PR preserves the issue-based name.
	if err := s.ActivateWorker(ctx, issueTask.ID, r1.SpriteName, r1.Generation, now.Add(2*time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := s.WithTx(ctx, func(tx *Tx) error {
		return tx.LinkPR(ctx, issueTask.ID, 99, now.Add(3*time.Second))
	}); err != nil {
		t.Fatal(err)
	}
	rActive, err := s.ReserveWorker(ctx, issueTask.ID, now.Add(4*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if rActive.SpriteName != "wk-42-7-g1" || rActive.Generation != 1 || rActive.NeedsFork {
		t.Fatalf("active reuse = %+v, want wk-42-7-g1 NeedsFork=false", rActive)
	}

	// 4. Mark task DORMANT with old sprite_name still retained -> must wait for cleanup!
	if _, err := s.db.ExecContext(ctx,
		`UPDATE tasks SET state = 'DORMANT' WHERE id = ?`, issueTask.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ReserveWorker(ctx, issueTask.ID, now.Add(5*time.Second)); !errors.Is(err, ErrDormantCleanupPending) {
		t.Fatalf("dormant with pending cleanup err = %v, want ErrDormantCleanupPending", err)
	}

	// 5. Clear old sprite_name -> dormant reactivation allocates g2 and still uses issue number 7 (not PR 99)!
	cleared, err := s.ClearSpriteName(ctx, issueTask.ID, "wk-42-7-g1", 1, now.Add(6*time.Second))
	if err != nil || !cleared {
		t.Fatalf("ClearSpriteName = %v, %v", cleared, err)
	}
	r2, err := s.ReserveWorker(ctx, issueTask.ID, now.Add(7*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if r2.SpriteName != "wk-42-7-g2" || r2.Generation != 2 || !r2.NeedsFork {
		t.Fatalf("dormant replacement = %+v, want wk-42-7-g2 gen=2 NeedsFork=true", r2)
	}

	if _, err := s.RecordDelivery(ctx, github.Event{DeliveryID: "close-99", EventType: "pull_request", Action: "closed", RepoID: 42, PRNumber: 99}, now); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{r1.SpriteName, r2.SpriteName} {
		if cleared, err := s.ClearSpriteName(ctx, issueTask.ID, name, r1.Generation, now); err != nil || cleared {
			t.Fatalf("stale deletion cleared generation 2 using %q: %v, %v", name, cleared, err)
		}
	}

	// 6. Destroy predecessor (generation 2) and create a brand-new task for repo 42 issue 7 -> must allocate g3!
	if _, err := s.db.ExecContext(ctx,
		`UPDATE tasks SET state = 'DESTROYED', destroy_reason = 'PR_CLOSED', sprite_name = NULL WHERE id = ?`,
		issueTask.ID); err != nil {
		t.Fatal(err)
	}
	replacement := queueTestIssueTask(t, s, 42, 7, now.Add(8*time.Second))
	r3, err := s.ReserveWorker(ctx, replacement.ID, now.Add(9*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if r3.SpriteName != "wk-42-7-g3" || r3.Generation != 3 || !r3.NeedsFork {
		t.Fatalf("post-destroyed reservation = %+v, want wk-42-7-g3 gen=3", r3)
	}

	// 7. Human PR review task (no issue number) uses PR number.
	var reviewTask Task
	if err := s.WithTx(ctx, func(tx *Tx) error {
		var err error
		reviewTask, err = tx.CreateTask(ctx, github.Event{
			DeliveryID: "rev-1", EventType: "pull_request", Action: "review_requested",
			RepoID: 42, RepoFullName: "org/repo", PRNumber: 55, BaseRef: "main",
		}, 0, "gemini-flash-lite", now)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	rr, err := s.ReserveWorker(ctx, reviewTask.ID, now)
	if err != nil || rr.SpriteName != "wk-42-55-g1" || rr.Generation != 1 || !rr.NeedsFork {
		t.Fatalf("review reservation = %+v, %v, want wk-42-55-g1", rr, err)
	}
}

func TestReserveWorkerConcurrentReservations(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "state.db")
	s, err := Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })

	now := time.Date(2026, time.December, 12, 11, 0, 0, 0, time.UTC)
	task := queueTestIssueTask(t, s, 77, 13, now)

	const callers = 10
	var wg sync.WaitGroup
	results := make([]WorkerReservation, callers)
	errs := make([]error, callers)

	for i := range callers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = s.ReserveWorker(ctx, task.ID, now)
		}(i)
	}
	wg.Wait()

	for i := range callers {
		if errs[i] != nil {
			t.Fatalf("caller %d error: %v", i, errs[i])
		}
		if results[i].SpriteName != "wk-77-13-g1" || results[i].Generation != 1 || !results[i].NeedsFork {
			t.Fatalf("caller %d got %+v, want wk-77-13-g1", i, results[i])
		}
	}
}
