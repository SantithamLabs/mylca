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

func queueTestIssueTask(t *testing.T, s *Store, repoID int64, issue int, now time.Time) Task {
	t.Helper()
	var task Task
	err := s.WithTx(t.Context(), func(tx *Tx) error {
		var err error
		task, err = tx.CreateTask(t.Context(), github.Event{
			DeliveryID:   testID(t),
			EventType:    "issues",
			Action:       "assigned",
			RepoID:       repoID,
			RepoFullName: "org/repo",
			IssueNumber:  issue,
			BaseRef:      "main",
		}, repoID*10+1, "gemini-flash-lite", now)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return task
}

func queueTestTurn(t *testing.T, s *Store, task Task, dedup string, queuedAt, readyAfter time.Time) string {
	t.Helper()
	var id string
	ev := github.Event{
		DeliveryID:   dedup,
		EventType:    "issues",
		Action:       "assigned",
		RepoID:       task.RepoID,
		RepoFullName: task.RepoFullName,
		IssueNumber:  task.IssueNumber,
		BaseRef:      task.BaseRef,
		ForkRepoID:   task.ForkRepoID,
	}
	if task.IssueNumber == 0 {
		ev.EventType = "pull_request"
		ev.Action = "review_requested"
		ev.PRNumber = task.PRNumber
	}
	err := s.WithTx(t.Context(), func(tx *Tx) error {
		var err error
		id, _, err = tx.QueueTurn(t.Context(), task.ID, TurnRequest{
			Event:      ev,
			Mode:       "CODE",
			DedupKey:   dedup,
			ReadyAfter: readyAfter,
		}, queuedAt)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func TestClaimOrderLimitsAndFutureReadyAfter(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.db")
	s, err := Open(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })

	base := time.Date(2026, time.December, 10, 10, 0, 0, 0, time.UTC)
	task1 := queueTestIssueTask(t, s, 10, 1, base)
	task2 := queueTestIssueTask(t, s, 20, 2, base)
	task3 := queueTestIssueTask(t, s, 30, 3, base)

	// Task 1 has a delayed turn (future ready_after) queued first, and a ready turn queued later.
	delayed1 := queueTestTurn(t, s, task1, "d1", base, base.Add(5*time.Second))
	ready1 := queueTestTurn(t, s, task1, "d2", base.Add(time.Second), base.Add(time.Second))
	// Task 2 has two ready turns queued; only one may run per task.
	t2a := queueTestTurn(t, s, task2, "d3", base.Add(2*time.Second), base.Add(2*time.Second))
	_ = queueTestTurn(t, s, task2, "d4", base.Add(3*time.Second), base.Add(3*time.Second))
	// Task 3 has a ready turn; global default limit is 2 so it waits.
	t3 := queueTestTurn(t, s, task3, "d5", base.Add(4*time.Second), base.Add(4*time.Second))

	now := base.Add(4 * time.Second)

	// First claim skips delayed1 (ready_after = +5s) and claims ready1.
	c1, err := s.ClaimNextTurn(t.Context(), 0, now)
	if err != nil {
		t.Fatalf("first claim failed: %v", err)
	}
	if c1.Turn.ID != ready1 || c1.Turn.Status != "RUNNING" || !c1.Turn.StartedAt.Equal(now) {
		t.Fatalf("first claim = %+v, want %q RUNNING", c1.Turn, ready1)
	}

	// Second claim skips task1 (already has RUNNING turn) and claims t2a.
	c2, err := s.ClaimNextTurn(t.Context(), 0, now)
	if err != nil {
		t.Fatalf("second claim failed: %v", err)
	}
	if c2.Turn.ID != t2a {
		t.Fatalf("second claim = %q, want %q", c2.Turn.ID, t2a)
	}

	// Third claim hits default global limit of 2.
	if _, err := s.ClaimNextTurn(t.Context(), 0, now); !errors.Is(err, ErrCapacityFull) {
		t.Fatalf("third claim err = %v, want ErrCapacityFull", err)
	}

	// Finish task1's running turn and advance past delayed1's ready_after (+5s).
	if _, err := s.db.ExecContext(t.Context(),
		`UPDATE turns SET status = 'COMPLETED', finished_at = ? WHERE id = ?`,
		timestamp(now.Add(2*time.Second)), ready1); err != nil {
		t.Fatal(err)
	}

	// Now delayed1 has the earliest queued_at and is ready, so it is claimed before t3!
	c3, err := s.ClaimNextTurn(t.Context(), 2, base.Add(6*time.Second))
	if err != nil {
		t.Fatalf("third claim after release failed: %v", err)
	}
	if c3.Turn.ID != delayed1 {
		t.Fatalf("claimed %q, want delayed1 (%q) in original queue order", c3.Turn.ID, delayed1)
	}

	// Finish task2's running turn and task1's running turn; verify t3 can now run.
	if _, err := s.db.ExecContext(t.Context(),
		`UPDATE turns SET status = 'COMPLETED', finished_at = ? WHERE id IN (?, ?)`,
		timestamp(base.Add(7*time.Second)), delayed1, t2a); err != nil {
		t.Fatal(err)
	}
	// Task 2's second turn (queued at +3s) beats task 3 (queued at +4s).
	c4, err := s.ClaimNextTurn(t.Context(), 2, base.Add(7*time.Second))
	if err != nil || c4.Task.ID != task2.ID {
		t.Fatalf("fourth claim = %+v, %v, want task2", c4, err)
	}
	c5, err := s.ClaimNextTurn(t.Context(), 2, base.Add(7*time.Second))
	if err != nil || c5.Turn.ID != t3 {
		t.Fatalf("fifth claim = %+v, %v, want t3 (%q)", c5, err, t3)
	}
}

func TestCompetingClaimsEnforceLimits(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.db")
	s, err := Open(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })

	now := time.Date(2026, time.December, 10, 11, 0, 0, 0, time.UTC)
	for i := 1; i <= 6; i++ {
		task := queueTestIssueTask(t, s, int64(100+i), i, now)
		queueTestTurn(t, s, task, testID(t), now.Add(time.Duration(i)*time.Millisecond), now)
		queueTestTurn(t, s, task, testID(t), now.Add(time.Duration(100+i)*time.Millisecond), now)
	}

	const workers = 12
	var wg sync.WaitGroup
	var mu sync.Mutex
	claimed := make(map[string]string) // turnID -> taskID
	var unexpected []error

	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ct, err := s.ClaimNextTurn(t.Context(), 2, now)
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				claimed[ct.Turn.ID] = ct.Task.ID
			} else if !errors.Is(err, ErrCapacityFull) && !errors.Is(err, ErrNoReadyTurn) {
				unexpected = append(unexpected, err)
			}
		}()
	}
	wg.Wait()

	if len(unexpected) > 0 {
		t.Fatalf("unexpected errors during competing claims: %v", unexpected)
	}
	if len(claimed) != 2 {
		t.Fatalf("claimed %d turns, want exactly 2", len(claimed))
	}
	seenTasks := make(map[string]bool)
	for _, taskID := range claimed {
		if seenTasks[taskID] {
			t.Fatalf("same task %q claimed twice", taskID)
		}
		seenTasks[taskID] = true
	}
}

func TestClosureBeforeClaimAndOccupancyAfterReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.db")
	s, err := Open(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}

	now := time.Date(2026, time.December, 10, 12, 0, 0, 0, time.UTC)

	// 1. Task closed right before ClaimTurn cannot be claimed.
	closedTask := queueTestIssueTask(t, s, 10, 1, now)
	if err := s.WithTx(t.Context(), func(tx *Tx) error {
		return tx.LinkPR(t.Context(), closedTask.ID, 50, now)
	}); err != nil {
		t.Fatal(err)
	}
	closedTask.PRNumber = 50
	closedTask.IsBotAuthoredPR = true
	closedTurnID := queueTestTurn(t, s, closedTask, "before-close", now, now)

	// Simulate PR closure at webhook intake before ClaimTurn runs.
	if _, err := s.RecordDelivery(t.Context(), github.Event{
		DeliveryID: "close-50",
		EventType:  "pull_request",
		Action:     "closed",
		RepoID:     10,
		PRNumber:   50,
	}, now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ClaimTurn(t.Context(), closedTurnID, closedTask, "", 2, now.Add(2*time.Second)); !errors.Is(err, ErrTurnNotClaimable) {
		t.Fatalf("ClaimTurn after closure = %v, want ErrTurnNotClaimable", err)
	}

	// 2. Occupancy accounting across all states:
	// - Idle ACTIVE task: 0 slots
	idleActive := queueTestIssueTask(t, s, 11, 1, now)
	if _, err := s.db.ExecContext(t.Context(),
		`UPDATE tasks SET state = 'ACTIVE', generation = 1, sprite_name = 'wk-11-1-g1' WHERE id = ?`,
		idleActive.ID); err != nil {
		t.Fatal(err)
	}
	// - DORMANT task with retained sprite name (pending dormant cleanup): 0 slots
	dormant := queueTestIssueTask(t, s, 12, 1, now)
	if _, err := s.db.ExecContext(t.Context(),
		`UPDATE tasks SET state = 'DORMANT', generation = 1, sprite_name = 'wk-12-1-g1' WHERE id = ?`,
		dormant.ID); err != nil {
		t.Fatal(err)
	}
	// - DESTROYED task with NULL sprite_name: 0 slots (closedTask above)

	occ, err := s.OccupiedSlots(t.Context())
	if err != nil || occ != 0 {
		t.Fatalf("idle/dormant/cleaned occupancy = %d, %v, want 0", occ, err)
	}

	// - DESTROYED task with retained sprite_name AND a cancelled RUNNING turn: counts ONCE!
	destroyedPending := queueTestIssueTask(t, s, 13, 1, now)
	if err := s.WithTx(t.Context(), func(tx *Tx) error {
		return tx.LinkPR(t.Context(), destroyedPending.ID, 60, now)
	}); err != nil {
		t.Fatal(err)
	}
	destroyedPending.PRNumber = 60
	if _, err := s.db.ExecContext(t.Context(),
		`UPDATE tasks SET state = 'ACTIVE', generation = 1, sprite_name = 'wk-13-1-g1' WHERE id = ?`,
		destroyedPending.ID); err != nil {
		t.Fatal(err)
	}
	runningBeforeClose := queueTestTurn(t, s, destroyedPending, "run-before-close", now, now)
	if _, err := s.ClaimNextTurn(t.Context(), 2, now); err != nil {
		t.Fatalf("claim runningBeforeClose: %v", err)
	}
	// Close PR 60: task becomes DESTROYED with sprite_name retained, turn stays RUNNING with error_message='PR_CLOSED'.
	if _, err := s.RecordDelivery(t.Context(), github.Event{
		DeliveryID: "close-60",
		EventType:  "pull_request",
		Action:     "closed",
		RepoID:     13,
		PRNumber:   60,
	}, now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	occ, err = s.OccupiedSlots(t.Context())
	if err != nil || occ != 1 {
		t.Fatalf("destroyed task with sprite + cancelled RUNNING turn occupancy = %d, %v, want 1", occ, err)
	}

	// Even after the cancelled turn finishes, the retained sprite_name still holds 1 slot!
	if _, err := s.db.ExecContext(t.Context(),
		`UPDATE turns SET status = 'FAILED', finished_at = ? WHERE id = ?`,
		timestamp(now.Add(2*time.Second)), runningBeforeClose); err != nil {
		t.Fatal(err)
	}
	occ, err = s.OccupiedSlots(t.Context())
	if err != nil || occ != 1 {
		t.Fatalf("destroyed task with retained sprite only occupancy = %d, %v, want 1", occ, err)
	}

	// Add one provisioning/uncertain RUNNING turn on another task -> total occupancy = 2.
	provTask := queueTestIssueTask(t, s, 14, 1, now)
	_ = queueTestTurn(t, s, provTask, "prov-turn", now, now)
	if _, err := s.ClaimNextTurn(t.Context(), 2, now); err != nil {
		t.Fatalf("claim provTask: %v", err)
	}

	// Queue one more turn on a new task.
	waitingTask := queueTestIssueTask(t, s, 15, 1, now)
	waitingTurn := queueTestTurn(t, s, waitingTask, "waiting-turn", now, now)

	// Reopen database and verify occupancy and capacity enforcement survive restart!
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })

	occ, err = s.OccupiedSlots(t.Context())
	if err != nil || occ != 2 {
		t.Fatalf("reopened occupancy = %d, %v, want 2", occ, err)
	}
	if _, err := s.ClaimNextTurn(t.Context(), 2, now.Add(3*time.Second)); !errors.Is(err, ErrCapacityFull) {
		t.Fatalf("claim after reopen at capacity = %v, want ErrCapacityFull", err)
	}

	// Clearing the destroyed task's sprite_name (terminal deletion confirmed) frees 1 slot!
	if _, err := s.db.ExecContext(t.Context(),
		`UPDATE tasks SET sprite_name = NULL WHERE id = ?`, destroyedPending.ID); err != nil {
		t.Fatal(err)
	}
	occ, err = s.OccupiedSlots(t.Context())
	if err != nil || occ != 1 {
		t.Fatalf("occupancy after sprite cleanup = %d, %v, want 1", occ, err)
	}
	claimed, err := s.ClaimNextTurn(t.Context(), 2, now.Add(4*time.Second))
	if err != nil || claimed.Turn.ID != waitingTurn {
		t.Fatalf("claim after slot freed = %+v, %v, want %q", claimed, err, waitingTurn)
	}
}
