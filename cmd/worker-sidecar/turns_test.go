package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dkh/mylca/internal/github"
)

func sampleDispatch(turnID, mode string, deadline time.Time) dispatch {
	d := dispatch{
		TurnID:     turnID,
		Mode:       mode,
		Model:      "gemini-flash-lite",
		DeadlineAt: deadline.UTC(),
		Event: github.Event{
			DeliveryID:   "delivery-1",
			EventType:    "issues",
			Action:       "assigned",
			RepoID:       12,
			RepoFullName: "org/repo",
		},
	}
	switch mode {
	case "CODE":
		d.Event.ForkRepoID = 44
		d.Event.IssueNumber = 7
	case "REVIEW":
		d.Event.EventType = "pull_request"
		d.Event.Action = "review_requested"
		d.Event.PRNumber = 7
	case "REPLY":
		d.Event.EventType = "issue_comment"
		d.Event.Action = "created"
		d.Event.PRNumber = 7
	case "NOTICE":
		d.Event.EventType = "workflow_run"
		d.Event.Action = "completed"
		d.Event.PRNumber = 7
	}
	return d
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func postTurn(t *testing.T, handler http.Handler, body string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, turnsPath, strings.NewReader(body)))
	return rec
}

func TestDispatchValidationAndExpiredNewWork(t *testing.T) {
	workspace := t.TempDir()
	fg := newFakeGateway(t)
	lr := &noopLeaseRunner{}
	var ran atomic.Int32
	sc := newTestSidecar(t, testWorkerConfig(workspace), fg, lr, func(context.Context, turnExecution) {
		ran.Add(1)
	})
	handler := sc.Handler()
	future := fixedTestNow.Add(20 * time.Minute)

	cases := []struct {
		name   string
		mutate func(*dispatch)
	}{
		{"empty turn_id", func(d *dispatch) { d.TurnID = "" }},
		{"dot turn_id", func(d *dispatch) { d.TurnID = "." }},
		{"parent traversal turn_id", func(d *dispatch) { d.TurnID = "../escape" }},
		{"slash turn_id", func(d *dispatch) { d.TurnID = "a/b" }},
		{"invalid mode", func(d *dispatch) { d.Mode = "UNKNOWN" }},
		{"missing model for CODE", func(d *dispatch) { d.Model = "" }},
		{"whitespace model", func(d *dispatch) { d.Model = " " }},
		{"missing deadline", func(d *dispatch) { d.DeadlineAt = time.Time{} }},
		{"expired deadline in past", func(d *dispatch) { d.DeadlineAt = fixedTestNow.Add(-time.Second) }},
		{"expired deadline equal to now", func(d *dispatch) { d.DeadlineAt = fixedTestNow }},
		{"missing delivery_id", func(d *dispatch) { d.Event.DeliveryID = "" }},
		{"missing event_type", func(d *dispatch) { d.Event.EventType = "" }},
		{"missing action", func(d *dispatch) { d.Event.Action = "" }},
		{"zero repo_id", func(d *dispatch) { d.Event.RepoID = 0 }},
		{"invalid repo_full_name", func(d *dispatch) { d.Event.RepoFullName = "org/../repo" }},
		{"CODE missing fork_repo_id", func(d *dispatch) { d.Event.ForkRepoID = 0 }},
		{"CODE missing issue and PR number", func(d *dispatch) { d.Event.IssueNumber = 0; d.Event.PRNumber = 0 }},
		{"negative PR number", func(d *dispatch) { d.Event.PRNumber = -1 }},
		{"REVIEW missing pr_number", func(d *dispatch) {
			*d = sampleDispatch("t-rev", "REVIEW", future)
			d.Event.PRNumber = 0
		}},
		{"REVIEW with fork_repo_id", func(d *dispatch) {
			*d = sampleDispatch("t-rev-fork", "REVIEW", future)
			d.Event.ForkRepoID = 44
		}},
		{"REPLY with issue_number", func(d *dispatch) {
			*d = sampleDispatch("t-rep-issue", "REPLY", future)
			d.Event.IssueNumber = 3
		}},
		{"NOTICE missing pr_number", func(d *dispatch) {
			*d = sampleDispatch("t-notice", "NOTICE", future)
			d.Event.PRNumber = 0
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := sampleDispatch("01941234-5678-7abc-8def-0123456789ab", "CODE", future)
			tc.mutate(&d)
			rec := postTurn(t, handler, mustJSON(t, d))
			if rec.Code != http.StatusBadRequest {
				t.Errorf("status = %d, want 400 (body=%q)", rec.Code, rec.Body.String())
			}
		})
	}

	if calls := fg.snapshotCalls(); len(calls) != 0 {
		t.Fatalf("invalid/expired requests contacted gateway: %v", calls)
	}
	if calls := lr.snapshotCalls(); len(calls) != 0 {
		t.Fatalf("invalid/expired requests touched lease: %v", calls)
	}
	if ran.Load() != 0 {
		t.Fatalf("invalid/expired requests started %d executions", ran.Load())
	}
	assertDirEmpty(t, workspace)

	// NOTICE without model alias is allowed (model-free pause notice).
	notice := sampleDispatch("notice-nomodel", "NOTICE", future)
	notice.Model = ""
	if rec := postTurn(t, handler, mustJSON(t, notice)); rec.Code != http.StatusAccepted {
		t.Fatalf("model-free NOTICE status = %d (%q), want 202", rec.Code, rec.Body.String())
	}
}

func TestSimultaneousIdenticalPOSTsAndOverlappingRejection(t *testing.T) {
	workspace := t.TempDir()
	fg := newFakeGateway(t)
	lr := &noopLeaseRunner{}

	started := make(chan turnExecution, 4)
	releaseRun := make(chan struct{})
	var executions atomic.Int32

	sc := newTestSidecar(t, testWorkerConfig(workspace), fg, lr, func(_ context.Context, exec turnExecution) {
		executions.Add(1)
		started <- exec
		<-releaseRun
	})
	handler := sc.Handler()

	deadline := fixedTestNow.Add(20 * time.Minute)
	body := mustJSON(t, sampleDispatch("01941234-5678-7abc-8def-0123456789ab", "CODE", deadline))

	// Fire 12 simultaneous identical POSTs.
	const n = 12
	startBarrier := make(chan struct{})
	codes := make([]int, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startBarrier
			codes[idx] = postTurn(t, handler, body).Code
		}(i)
	}
	close(startBarrier)
	wg.Wait()

	for i, code := range codes {
		if code != http.StatusAccepted {
			t.Fatalf("request %d status = %d, want 202", i, code)
		}
	}

	exec := <-started
	if executions.Load() != 1 {
		t.Fatalf("executions = %d, want 1", executions.Load())
	}
	if !exec.Dispatch.DeadlineAt.Equal(deadline) {
		t.Fatalf("execution deadline = %v, want %v", exec.Dispatch.DeadlineAt, deadline)
	}
	// Discovery and lease acquisition must each have occurred once.
	if got := fg.snapshotCalls(); !slices.Equal(got, []string{"GET /v1/gateway/list", "GET /v1/gateway/oauth-v1/user"}) {
		t.Fatalf("gateway calls = %v, want single discovery + /user", got)
	}
	if got := lr.snapshotCalls(); !slices.Equal(got, []string{"sprite-env keep-awake --for 10m"}) {
		t.Fatalf("lease calls = %v, want single acquire", got)
	}

	// Verify persisted metadata under /workspace/.turns/{turn_id}/dispatch.json.
	persistedPath := filepath.Join(workspace, ".turns", exec.Dispatch.TurnID, "dispatch.json")
	raw, err := os.ReadFile(persistedPath)
	if err != nil {
		t.Fatalf("dispatch.json missing: %v", err)
	}
	var stored dispatch
	if err := json.Unmarshal(raw, &stored); err != nil || !stored.DeadlineAt.Equal(deadline) {
		t.Fatalf("stored dispatch = %+v, err=%v", stored, err)
	}

	// A different turn_id while busy must be rejected with 409 Conflict.
	other := mustJSON(t, sampleDispatch("turn-other", "CODE", deadline))
	if rec := postTurn(t, handler, other); rec.Code != http.StatusConflict {
		t.Fatalf("overlapping turn status = %d, want 409", rec.Code)
	}
	if _, err := os.Stat(filepath.Join(workspace, ".turns", "turn-other")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("overlapping rejected turn created directory: %v", err)
	}

	// Retry with same turn_id and changed payload or changed deadline -> 409 Conflict.
	for _, tc := range []struct {
		name   string
		mutate func(*dispatch)
	}{
		{"changed model", func(d *dispatch) { d.Model = "gpt-4.1-mini" }},
		{"changed mode", func(d *dispatch) {
			*d = sampleDispatch(exec.Dispatch.TurnID, "REVIEW", deadline)
		}},
		{"changed event issue", func(d *dispatch) { d.Event.IssueNumber = 99 }},
		{"changed fork_repo_id", func(d *dispatch) { d.Event.ForkRepoID = 55 }},
		{"changed deadline", func(d *dispatch) { d.DeadlineAt = deadline.Add(5 * time.Minute) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := sampleDispatch(exec.Dispatch.TurnID, "CODE", deadline)
			tc.mutate(&d)
			if rec := postTurn(t, handler, mustJSON(t, d)); rec.Code != http.StatusConflict {
				t.Errorf("%s status = %d, want 409", tc.name, rec.Code)
			}
		})
	}

	// Original dispatch.json and deadline remain untouched.
	afterRaw, err := os.ReadFile(persistedPath)
	if err != nil || string(afterRaw) != string(raw) {
		t.Fatalf("dispatch.json modified by conflicting retries: %s vs %s", afterRaw, raw)
	}

	// Duplicate with same instant in a different timezone still matches -> 202.
	tz := time.FixedZone("UTC+2", 2*3600)
	sameInstant := sampleDispatch(exec.Dispatch.TurnID, "CODE", deadline)
	sameInstant.DeadlineAt = deadline.In(tz)
	if rec := postTurn(t, handler, mustJSON(t, sameInstant)); rec.Code != http.StatusAccepted {
		t.Fatalf("same-instant retry = %d, want 202", rec.Code)
	}
	if executions.Load() != 1 {
		t.Fatalf("retries started duplicate execution: %d", executions.Load())
	}

	// Let execution finish and verify lease release.
	close(releaseRun)
	sc.Shutdown()
	if got := lr.snapshotCalls(); !slices.Equal(got, []string{
		"sprite-env keep-awake --for 10m",
		"sprite-env keep-awake --release",
	}) {
		t.Fatalf("lease lifecycle = %v", got)
	}
}

func TestPersistenceAndLeaseFailuresDoNotAcknowledgeOrDuplicate(t *testing.T) {
	future := fixedTestNow.Add(20 * time.Minute)

	t.Run("persistence failure", func(t *testing.T) {
		workspace := t.TempDir()
		turnsRoot := filepath.Join(workspace, ".turns")
		if err := os.MkdirAll(turnsRoot, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(turnsRoot, 0o555); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(turnsRoot, 0o755) })

		fg := newFakeGateway(t)
		lr := &noopLeaseRunner{}
		var ran atomic.Int32
		sc := newTestSidecar(t, testWorkerConfig(workspace), fg, lr, func(context.Context, turnExecution) {
			ran.Add(1)
		})

		body := mustJSON(t, sampleDispatch("turn-persist", "CODE", future))
		if rec := postTurn(t, sc.Handler(), body); rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("persistence failure status = %d, want 503", rec.Code)
		}
		if len(lr.snapshotCalls()) != 0 || ran.Load() != 0 {
			t.Fatalf("persistence failure acquired lease (%v) or ran (%d)", lr.snapshotCalls(), ran.Load())
		}
		if _, err := os.Stat(filepath.Join(turnsRoot, "turn-persist")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("persistence failure created turn directory: %v", err)
		}

		// Fix storage and retry: succeeds once.
		if err := os.Chmod(turnsRoot, 0o755); err != nil {
			t.Fatal(err)
		}
		if rec := postTurn(t, sc.Handler(), body); rec.Code != http.StatusAccepted {
			t.Fatalf("retry after persistence recovery = %d, want 202", rec.Code)
		}
		sc.Shutdown()
		if ran.Load() != 1 {
			t.Fatalf("executions after recovery = %d, want 1", ran.Load())
		}
	})

	t.Run("lease failure rolls back metadata and never starts work", func(t *testing.T) {
		workspace := t.TempDir()
		fg := newFakeGateway(t)
		lr := &noopLeaseRunner{err: errors.New("sprite-env unavailable")}
		var ran atomic.Int32
		sc := newTestSidecar(t, testWorkerConfig(workspace), fg, lr, func(context.Context, turnExecution) {
			ran.Add(1)
		})

		body := mustJSON(t, sampleDispatch("turn-lease", "CODE", future))
		if rec := postTurn(t, sc.Handler(), body); rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("lease failure status = %d, want 503", rec.Code)
		}
		if ran.Load() != 0 {
			t.Fatalf("lease failure started execution: %d", ran.Load())
		}
		if _, err := os.Stat(filepath.Join(workspace, ".turns", "turn-lease")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("lease failure left uncommitted turn dir: %v", err)
		}

		// Recover lease runner and retry: succeeds once.
		lr.mu.Lock()
		lr.err = nil
		lr.mu.Unlock()

		if rec := postTurn(t, sc.Handler(), body); rec.Code != http.StatusAccepted {
			t.Fatalf("retry after lease recovery = %d, want 202", rec.Code)
		}
		sc.Shutdown()
		if ran.Load() != 1 {
			t.Fatalf("executions after lease recovery = %d, want 1", ran.Load())
		}
	})
}

func TestLostHTTPResponseAndOriginalDeadlineAcrossConfigChange(t *testing.T) {
	workspace := t.TempDir()
	fg := newFakeGateway(t)
	lr := &noopLeaseRunner{}

	started := make(chan turnExecution, 2)
	releaseRun := make(chan struct{})
	var executions atomic.Int32

	sc := newTestSidecar(t, testWorkerConfig(workspace), fg, lr, func(_ context.Context, exec turnExecution) {
		executions.Add(1)
		started <- exec
		<-releaseRun
	})

	// Wrap handler to simulate a dropped TCP connection right after 202 acceptance.
	var dropFirst atomic.Bool
	dropFirst.Store(true)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if dropFirst.CompareAndSwap(true, false) {
			// Run acceptance through the real handler, then hijack and close the socket
			// before the caller receives any response bytes.
			rec := httptest.NewRecorder()
			sc.Handler().ServeHTTP(rec, r)
			if rec.Code != http.StatusAccepted {
				t.Errorf("dropped request did not accept: %d", rec.Code)
			}
			hj, ok := w.(http.Hijacker)
			if !ok {
				t.Error("ResponseWriter does not support Hijacker")
				return
			}
			conn, _, err := hj.Hijack()
			if err == nil {
				_ = conn.Close()
			}
			return
		}
		sc.Handler().ServeHTTP(w, r)
	}))
	defer srv.Close()

	origDeadline := fixedTestNow.Add(20 * time.Minute)
	d := sampleDispatch("turn-lost-resp", "CODE", origDeadline)
	body := mustJSON(t, d)

	// 1. First POST succeeds server-side, but client sees a dropped connection.
	resp, err := srv.Client().Post(srv.URL+turnsPath, "application/json", strings.NewReader(body))
	if err == nil {
		resp.Body.Close()
		t.Fatal("expected dropped connection error on first POST")
	}
	<-started

	// 2. Retry with original inputs and deadline receives 202 without starting duplicate work.
	resp, err = srv.Client().Post(srv.URL+turnsPath, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("retry POST failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("retry status = %d, want 202", resp.StatusCode)
	}
	if executions.Load() != 1 {
		t.Fatalf("lost-response retry duplicated execution: %d", executions.Load())
	}

	// 3. Simulate config change (e.g. different lease/connector config on restart):
	//    retrying with a newly computed deadline must be rejected (409), preserving original deadline.
	close(releaseRun)
	sc.Shutdown()

	changedCfg := testWorkerConfig(workspace)
	changedCfg.LeaseTTL = 15 * time.Minute
	changedCfg.LeaseRenewEvery = 5 * time.Minute
	sc2 := newTestSidecar(t, changedCfg, fg, &noopLeaseRunner{}, nil)

	changedDeadline := d
	changedDeadline.DeadlineAt = origDeadline.Add(10 * time.Minute)
	if rec := postTurn(t, sc2.Handler(), mustJSON(t, changedDeadline)); rec.Code != http.StatusConflict {
		t.Fatalf("changed deadline after config change = %d, want 409", rec.Code)
	}
	raw, err := os.ReadFile(filepath.Join(workspace, ".turns", d.TurnID, "dispatch.json"))
	if err != nil {
		t.Fatal(err)
	}
	var stored dispatch
	if err := json.Unmarshal(raw, &stored); err != nil || !stored.DeadlineAt.Equal(origDeadline) {
		t.Fatalf("stored deadline changed to %v, want %v", stored.DeadlineAt, origDeadline)
	}
}

func TestStoredFixturesForCompletedAndAcknowledgedTurns(t *testing.T) {
	workspace := t.TempDir()
	// Make gateway fail with an outage to prove completed/acknowledged retries
	// stay purely local and never touch connectors or acquire a lease.
	fg := newFakeGateway(t)
	fg.listErr = errors.New("gateway outage")
	lr := &noopLeaseRunner{}
	var ran atomic.Int32

	// Also test while another turn is currently running in memory.
	sc := newTestSidecar(t, testWorkerConfig(workspace), fg, lr, func(context.Context, turnExecution) {
		ran.Add(1)
	})
	sc.mu.Lock()
	sc.active = &activeRun{turnID: "turn-busy-other"}
	sc.mu.Unlock()
	handler := sc.Handler()

	// Use an already-past deadline to prove finished duplicates are NOT rejected as expired.
	pastDeadline := fixedTestNow.Add(-5 * time.Minute)

	// Fixture 1: Completed turn with dispatch.json + result.json.
	completed := sampleDispatch("turn-completed", "CODE", pastDeadline)
	completedDir := filepath.Join(workspace, ".turns", completed.TurnID)
	storedResult := `{"turn_id":"turn-completed","mode":"CODE","status":"COMPLETED","outcome":"PUSHED","pr_number":7,"pushed_sha":"0123456789abcdef0123456789abcdef01234567"}`
	if err := writeFileAtomic(filepath.Join(completedDir, "dispatch.json"), []byte(mustJSON(t, completed))); err != nil {
		t.Fatal(err)
	}
	if err := writeFileAtomic(filepath.Join(completedDir, "result.json"), []byte(storedResult)); err != nil {
		t.Fatal(err)
	}

	// Matching duplicate returns 200 with exact stored result JSON.
	rec := postTurn(t, handler, mustJSON(t, completed))
	if rec.Code != http.StatusOK {
		t.Fatalf("completed duplicate status = %d, want 200 (body=%q)", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("completed Content-Type = %q, want application/json", ct)
	}
	if rec.Body.String() != storedResult {
		t.Fatalf("completed body = %q, want %q", rec.Body.String(), storedResult)
	}

	// Conflicting payload for completed turn -> 409 Conflict (cannot reopen).
	conflictCompleted := completed
	conflictCompleted.Model = "different-model"
	if rec := postTurn(t, handler, mustJSON(t, conflictCompleted)); rec.Code != http.StatusConflict {
		t.Fatalf("conflicting completed turn = %d, want 409", rec.Code)
	}

	// Fixture 2: Acknowledged turn with dispatch.json + ack.json.
	acked := sampleDispatch("turn-acked", "REVIEW", pastDeadline)
	ackedDir := filepath.Join(workspace, ".turns", acked.TurnID)
	ackedCanonical, err := canonicalDispatchBytes(acked)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeFileAtomic(filepath.Join(ackedDir, "dispatch.json"), ackedCanonical); err != nil {
		t.Fatal(err)
	}
	ackJSON := mustJSON(t, ackRecord{
		TurnID:         acked.TurnID,
		AcknowledgedAt: fixedTestNow.Add(-time.Minute),
		DispatchSHA256: digestHex(ackedCanonical),
	})
	if err := writeFileAtomic(filepath.Join(ackedDir, "ack.json"), []byte(ackJSON)); err != nil {
		t.Fatal(err)
	}

	// Matching duplicate returns 410 Gone.
	if rec := postTurn(t, handler, mustJSON(t, acked)); rec.Code != http.StatusGone {
		t.Fatalf("acknowledged duplicate status = %d, want 410", rec.Code)
	}

	// Conflicting deadline for acknowledged turn -> 409 Conflict.
	conflictAcked := acked
	conflictAcked.DeadlineAt = fixedTestNow.Add(10 * time.Minute)
	if rec := postTurn(t, handler, mustJSON(t, conflictAcked)); rec.Code != http.StatusConflict {
		t.Fatalf("conflicting acknowledged turn = %d, want 409", rec.Code)
	}

	// Fixture 3: Acknowledged turn with only ack.json containing DispatchSHA256 (dispatch.json removed).
	ackedHashOnly := sampleDispatch("turn-acked-hash", "NOTICE", pastDeadline)
	hashOnlyCanonical, err := canonicalDispatchBytes(ackedHashOnly)
	if err != nil {
		t.Fatal(err)
	}
	hashOnlyDir := filepath.Join(workspace, ".turns", ackedHashOnly.TurnID)
	if err := writeFileAtomic(filepath.Join(hashOnlyDir, "ack.json"), []byte(mustJSON(t, ackRecord{
		TurnID:         ackedHashOnly.TurnID,
		AcknowledgedAt: fixedTestNow.Add(-time.Minute),
		DispatchSHA256: digestHex(hashOnlyCanonical),
	}))); err != nil {
		t.Fatal(err)
	}
	if rec := postTurn(t, handler, mustJSON(t, ackedHashOnly)); rec.Code != http.StatusGone {
		t.Fatalf("hash-only ack match = %d, want 410", rec.Code)
	}
	badHashOnly := ackedHashOnly
	badHashOnly.Event.PRNumber = 999
	if rec := postTurn(t, handler, mustJSON(t, badHashOnly)); rec.Code != http.StatusConflict {
		t.Fatalf("hash-only ack conflict = %d, want 409", rec.Code)
	}

	// Fixture 4: Minimal ack.json without dispatch.json or hash still returns 410 Gone.
	ackedMin := sampleDispatch("turn-acked-min", "REPLY", pastDeadline)
	minDir := filepath.Join(workspace, ".turns", ackedMin.TurnID)
	if err := writeFileAtomic(filepath.Join(minDir, "ack.json"), []byte(`{"turn_id":"turn-acked-min","acknowledged_at":"2026-12-28T17:59:00Z"}`)); err != nil {
		t.Fatal(err)
	}
	if rec := postTurn(t, handler, mustJSON(t, ackedMin)); rec.Code != http.StatusGone {
		t.Fatalf("minimal ack match = %d, want 410", rec.Code)
	}

	// Verify no gateway call, no lease call, and no execution happened for any finished fixture.
	if calls := fg.snapshotCalls(); len(calls) != 0 {
		t.Fatalf("finished turn retries called gateway: %v", calls)
	}
	if calls := lr.snapshotCalls(); len(calls) != 0 {
		t.Fatalf("finished turn retries touched lease: %v", calls)
	}
	if ran.Load() != 0 {
		t.Fatalf("finished turn retries started %d executions", ran.Load())
	}
}
