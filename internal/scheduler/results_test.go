//go:build integration

package scheduler

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dkh/mylca/internal/connectors"
	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/sidecar"
	"github.com/dkh/mylca/internal/store"
	"github.com/dkh/mylca/internal/testgithub"
)

type fakeResultTransport struct {
	t           *testing.T
	mu          sync.Mutex
	getCalls    []string
	deleteCalls []string
	getHandler  func(host, turnID string) (int, string, error)
	delHandler  func(host, turnID string) (int, error)
}

func (f *fakeResultTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if req.Header.Get("Authorization") != "" || req.Header.Get("Cookie") != "" {
		f.t.Errorf("credentials sent to worker sidecar")
	}

	if req.Method == http.MethodGet && strings.HasSuffix(req.URL.Path, "/result") {
		turnID := strings.TrimSuffix(strings.TrimPrefix(req.URL.Path, "/internal/v1/turns/"), "/result")
		f.getCalls = append(f.getCalls, req.URL.Host+"/"+turnID)
		status, body, err := http.StatusAccepted, "", error(nil)
		if f.getHandler != nil {
			status, body, err = f.getHandler(req.URL.Host, turnID)
		}
		if err != nil {
			return nil, err
		}
		return &http.Response{
			StatusCode: status,
			Header:     http.Header{"Content-Type": {"application/json"}},
			Body:       io.NopCloser(bytes.NewBufferString(body)),
		}, nil
	}

	if req.Method == http.MethodDelete && strings.HasPrefix(req.URL.Path, "/internal/v1/turns/") {
		turnID := strings.TrimPrefix(req.URL.Path, "/internal/v1/turns/")
		f.deleteCalls = append(f.deleteCalls, req.URL.Host+"/"+turnID)
		status, err := http.StatusNoContent, error(nil)
		if f.delHandler != nil {
			status, err = f.delHandler(req.URL.Host, turnID)
		}
		if err != nil {
			return nil, err
		}
		return &http.Response{
			StatusCode: status,
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader("")),
		}, nil
	}

	return &http.Response{StatusCode: http.StatusNotFound, Body: io.NopCloser(strings.NewReader(""))}, nil
}

func setupRunningTurn(t *testing.T, st *store.Store, issue int, dedup string, now time.Time) (store.Task, string, string) {
	t.Helper()
	ctx := t.Context()
	var tk store.Task
	var tid string
	if err := st.WithTx(ctx, func(tx *store.Tx) error {
		var err error
		tk, err = tx.CreateTask(ctx, github.Event{
			DeliveryID: dedup, EventType: "issues", Action: "assigned",
			RepoID: 12, RepoFullName: "org/current", IssueNumber: issue, BaseRef: "trunk",
		}, 44, "gemini-flash-lite", now)
		if err != nil {
			return err
		}
		tid, _, err = tx.QueueTurn(ctx, tk.ID, store.TurnRequest{
			Event: github.Event{
				DeliveryID: dedup, EventType: "issues", Action: "assigned",
				RepoID: 12, RepoFullName: "org/current", IssueNumber: issue, BaseRef: "trunk", ForkRepoID: 44,
			},
			Mode: "CODE", DedupKey: dedup,
		}, now)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.ClaimTurn(ctx, tid, tk, "", 10, now); err != nil {
		t.Fatal(err)
	}
	res, err := st.ReserveWorker(ctx, tk.ID, now)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.ActivateWorker(ctx, tk.ID, res.SpriteName, res.Generation, now); err != nil {
		t.Fatal(err)
	}
	if _, err := st.PrepareDispatch(ctx, tid, res.SpriteName, 20*time.Minute, now); err != nil {
		t.Fatal(err)
	}
	tk, err = st.TaskByID(ctx, tk.ID)
	if err != nil {
		t.Fatal(err)
	}
	return tk, tid, res.SpriteName
}

func TestResultCommitDuplicateCallbacksCrashBeforeDeleteAndPending(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "state.db")
	st, err := store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}

	gh := testgithub.New(t)
	now := time.Date(2026, time.December, 17, 10, 0, 0, 0, time.UTC)
	task, turnID, sprite := setupRunningTurn(t, st, 7, "ci:deadbeef", now)

	sha := "abcdef0123456789abcdef0123456789abcdef01"
	resultStatus := http.StatusAccepted
	failDelete := true
	tr := &fakeResultTransport{
		t: t,
		getHandler: func(host, tid string) (int, string, error) {
			if host != "sidecar--"+sprite+".sprite.internal" || tid != turnID {
				t.Errorf("unexpected GET %s %s", host, tid)
			}
			if resultStatus == http.StatusAccepted {
				return http.StatusAccepted, "", nil
			}
			return http.StatusOK, `{"turn_id":"` + turnID + `","mode":"CODE","status":"COMPLETED","outcome":"PUSHED","pr_number":91,"pushed_sha":"` + sha + `","selected_model":"gpt-4.1-mini","ci_repair_ran":true}`, nil
		},
		delHandler: func(host, tid string) (int, error) {
			if failDelete {
				return 0, errors.New("crash/network failure before DELETE")
			}
			return http.StatusNoContent, nil
		},
	}

	sched := NewWithOptions(st, gh.Config, Options{
		Gateway: connectors.Gateway{Transport: gh},
		Sidecar: sidecar.NewClient(tr, 5*time.Second),
		Now:     func() time.Time { return now.Add(time.Minute) },
	})

	// 1. Pending result (202): keeps turn RUNNING, slot occupied, sends NO DELETE.
	if err := sched.HandleTurnNotify(ctx, turnID); err != nil {
		t.Fatal(err)
	}
	if len(tr.deleteCalls) != 0 {
		t.Fatalf("DELETE sent for pending result: %v", tr.deleteCalls)
	}
	if occ, err := st.OccupiedSlots(ctx); err != nil || occ != 1 {
		t.Fatalf("slot released while pending: occ=%d err=%v", occ, err)
	}

	// 2. Result becomes ready, commit succeeds, DELETE fails (simulating crash between commit and DELETE).
	resultStatus = http.StatusOK
	if err := sched.HandleTurnNotify(ctx, turnID); err == nil {
		t.Fatal("expected DELETE failure error")
	}
	// Verify committed state: PR linked, issue_number preserved, SHA, model, CI attempts = 1, slot released!
	updated, err := st.TaskByID(ctx, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if updated.IssueNumber != 7 || updated.PRNumber != 91 || !updated.IsBotAuthoredPR ||
		updated.LastPushedSHA != sha || updated.ModelAlias != "gpt-4.1-mini" {
		t.Fatalf("committed task = %+v", updated)
	}
	ciAttempts, _, err := st.TaskCIState(ctx, task.ID)
	if err != nil || ciAttempts != 1 {
		t.Fatalf("ci_fix_attempts = %d, %v, want 1", ciAttempts, err)
	}
	if occ, err := st.OccupiedSlots(ctx); err != nil || occ != 0 {
		t.Fatalf("slot not released after confirmed completion: occ=%d err=%v", occ, err)
	}

	// 3. Simulate restart (reopen DB) and duplicate callback: retries DELETE WITHOUT reapplying result or incrementing CI!
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st, err = store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })

	failDelete = false
	sched2 := NewWithOptions(st, gh.Config, Options{
		Gateway: connectors.Gateway{Transport: gh},
		Sidecar: sidecar.NewClient(tr, 5*time.Second),
		Now:     func() time.Time { return now.Add(2 * time.Minute) },
	})
	if err := sched2.HandleTurnNotify(ctx, turnID); err != nil {
		t.Fatalf("retry ack after restart failed: %v", err)
	}
	// Duplicate callback after ack is a clean no-op.
	if err := sched2.HandleTurnNotify(ctx, turnID); err != nil {
		t.Fatalf("duplicate callback after ack failed: %v", err)
	}
	if len(tr.deleteCalls) != 2 {
		t.Fatalf("DELETE calls = %v, want 2 (1 failed + 1 succeeded)", tr.deleteCalls)
	}
	ciAttempts, _, err = st.TaskCIState(ctx, task.ID)
	if err != nil || ciAttempts != 1 {
		t.Fatalf("CI attempts reapplied on retry/duplicate: got %d, want 1", ciAttempts)
	}
	acks, err := st.ListPendingAcks(ctx)
	if err != nil || len(acks) != 0 {
		t.Fatalf("pending acks remaining = %+v, %v", acks, err)
	}
}

func TestResultFailedCommitStaleGenerationAndLateResultOnDestroyedTask(t *testing.T) {
	ctx := t.Context()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })

	gh := testgithub.New(t)
	now := time.Date(2026, time.December, 17, 11, 0, 0, 0, time.UTC)

	// Case A: Failed commit (conflicting PR number) must NOT send DELETE!
	taskA, turnA, _ := setupRunningTurn(t, st, 10, "del-a", now)
	if err := st.WithTx(ctx, func(tx *store.Tx) error {
		return tx.LinkPR(ctx, taskA.ID, 50, now)
	}); err != nil {
		t.Fatal(err)
	}
	sha := "1111111111111111111111111111111111111111"
	trA := &fakeResultTransport{
		t: t,
		getHandler: func(_, _ string) (int, string, error) {
			// Conflicting PR number 999 vs already linked 50 -> CommitTurnResult fails.
			return http.StatusOK, `{"turn_id":"` + turnA + `","mode":"CODE","status":"COMPLETED","outcome":"PUSHED","pr_number":999,"pushed_sha":"` + sha + `"}`, nil
		},
	}
	schedA := NewWithOptions(st, gh.Config, Options{
		Gateway: connectors.Gateway{Transport: gh},
		Sidecar: sidecar.NewClient(trA, 5*time.Second),
		Now:     func() time.Time { return now },
	})
	if err := schedA.HandleTurnNotify(ctx, turnA); err == nil {
		t.Fatal("expected commit failure on conflicting PR")
	}
	if len(trA.deleteCalls) != 0 {
		t.Fatalf("DELETE sent after failed commit: %v", trA.deleteCalls)
	}

	// Case B: Stale generation commit rejected without mutating task.
	if applied, err := st.CommitTurnResult(ctx, turnA, "wk-12-10-g999", store.TurnOutcome{
		TurnID: turnA, Mode: "CODE", Status: "COMPLETED", Outcome: "NO_CHANGES",
	}, now); applied || !errors.Is(err, store.ErrStaleGeneration) {
		t.Fatalf("stale generation commit = %v, %v, want false, ErrStaleGeneration", applied, err)
	}

	// Case C: Late result on a DESTROYED task cannot revive the task, but finalizes turn and sends DELETE.
	taskC, turnC, spriteC := setupRunningTurn(t, st, 11, "del-c", now)
	if err := st.WithTx(ctx, func(tx *store.Tx) error {
		return tx.LinkPR(ctx, taskC.ID, 60, now)
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.RecordDelivery(ctx, github.Event{
		DeliveryID: "close-60", EventType: "pull_request", Action: "closed",
		RepoID: 12, PRNumber: 60,
	}, now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}

	trC := &fakeResultTransport{
		t: t,
		getHandler: func(_, _ string) (int, string, error) {
			return http.StatusOK, `{"turn_id":"` + turnC + `","mode":"CODE","status":"COMPLETED","outcome":"PUSHED","pr_number":60,"pushed_sha":"` + sha + `","selected_model":"gpt-4.1-mini","ci_repair_ran":true}`, nil
		},
	}
	schedC := NewWithOptions(st, gh.Config, Options{
		Gateway: connectors.Gateway{Transport: gh},
		Sidecar: sidecar.NewClient(trC, 5*time.Second),
		Now:     func() time.Time { return now.Add(2 * time.Second) },
	})
	if err := schedC.HandleTurnNotify(ctx, turnC); err != nil {
		t.Fatalf("late result on destroyed task failed: %v", err)
	}
	afterC, err := st.TaskByID(ctx, taskC.ID)
	if err != nil {
		t.Fatal(err)
	}
	if afterC.State != "DESTROYED" || afterC.SpriteName != spriteC || afterC.LastPushedSHA != "" || afterC.ModelAlias != "gemini-flash-lite" {
		t.Fatalf("destroyed task mutated or revived: %+v", afterC)
	}
	if len(trC.deleteCalls) != 1 {
		t.Fatalf("expected DELETE for late result on destroyed task, got %v", trC.deleteCalls)
	}
	ctC, err := st.TurnWithTask(ctx, turnC)
	if err != nil || ctC.Turn.Status == "RUNNING" {
		t.Fatalf("turn on destroyed task still RUNNING: %+v", ctC.Turn)
	}
}
