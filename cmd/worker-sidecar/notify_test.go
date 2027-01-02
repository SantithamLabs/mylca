//go:build integration

package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dkh/mylca/internal/connectors"
	"github.com/dkh/mylca/internal/lease"
)

func deleteTurn(t *testing.T, handler http.Handler, turnID string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodDelete, turnsPath+"/"+turnID, nil))
	return rec
}

func TestCallbackNotificationRetriesBackoffAndExhaustion(t *testing.T) {
	workspace := t.TempDir()
	clock := newSidecarFakeClock(fixedTestNow)
	lr := &noopLeaseRunner{}

	var mu sync.Mutex
	var attempts []string
	var failUntil atomic.Int32
	failUntil.Store(10) // Fail all 4 attempts (1 initial + 3 retries).

	callbackSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if len(body) != 0 {
			t.Errorf("callback sent non-empty body: %q", body)
		}
		if r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" {
			t.Errorf("callback sent unexpected credentials: %v", r.Header)
		}
		mu.Lock()
		attempts = append(attempts, r.Method+" "+r.URL.Path)
		n := int32(len(attempts))
		mu.Unlock()
		if n <= failUntil.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer callbackSrv.Close()

	backoff := []time.Duration{5 * time.Second, 10 * time.Second, 20 * time.Second}
	deliverer := newCallbackDeliverer(callbackSrv.URL, callbackSrv.Client(), clock, backoff)

	cfg := testWorkerConfig(workspace)
	leases, err := lease.New(lease.Options{TTL: cfg.LeaseTTL, RenewEvery: cfg.LeaseRenewEvery, Runner: lr, Clock: clock})
	if err != nil {
		t.Fatal(err)
	}
	sc, err := newSidecar(sidecarOptions{
		Config:            cfg,
		Gateway:           connectors.Gateway{Transport: newFakeGateway(t)},
		Leases:            leases,
		Clock:             clock,
		Agent:             &fakeAgent{},
		Publisher:         &fakePublisher{},
		Deliverer:         deliverer,
		ReconcileInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sc.Shutdown)

	turn := sampleDispatch("turn-notify-exhaust", "CODE", fixedTestNow.Add(20*time.Minute))
	if rec := postTurn(t, sc.Handler(), mustJSON(t, turn)); rec.Code != http.StatusAccepted {
		t.Fatalf("POST = %d, want 202", rec.Code)
	}

	attemptCount := func() int {
		mu.Lock()
		defer mu.Unlock()
		return len(attempts)
	}

	// Wait for initial attempt (attempt 1).
	waitUntil(t, "initial callback attempt", func() bool { return attemptCount() == 1 })

	// Drive 3 retries with exact backoff (5s, 10s, 20s) -> 4 total attempts.
	for i, d := range backoff {
		want := i + 2
		waitUntil(t, "backoff timer registered", func() bool {
			return slices.Contains(clock.ActiveTimerDurations(), d)
		})
		clock.Advance(d)
		waitUntil(t, "retry attempt completed", func() bool { return attemptCount() == want })
	}

	// Ensure no 5th attempt occurs after the 3 retries are exhausted.
	clock.Advance(30 * time.Second)
	if got := attemptCount(); got != 4 {
		t.Fatalf("attempts = %d, want 4 (1 initial + 3 retries)", got)
	}
	mu.Lock()
	wantPath := "POST /internal/v1/turns/turn-notify-exhaust/notify"
	for i, a := range attempts {
		if a != wantPath {
			t.Errorf("attempt %d = %q, want %q", i, a, wantPath)
		}
	}
	mu.Unlock()

	// Lease is STILL held until the 2m grace period finishes (total elapsed so far: 65s).
	if leases.Active() != 1 {
		t.Fatalf("lease released before 2m grace expiry: active=%d", leases.Active())
	}

	// Advance past the 2-minute grace period -> lease releases cleanly!
	clock.Advance(60 * time.Second)
	waitUntil(t, "lease released at grace expiry", func() bool { return leases.Active() == 0 })

	// Result MUST remain durable and retrievable after exhausted retries, grace expiry, and restart!
	sc.Shutdown()
	sc2 := newRecoverySidecar(t, workspace, newFakeGateway(t), nil, nil, &fakeAgent{}, &fakePublisher{}, deliverer, nil)
	if err := sc2.Recover(t.Context()); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		rec := getResult(t, sc2.Handler(), turn.TurnID)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /result after exhausted retries & restart = %d, want 200", rec.Code)
		}
	}
}

func TestNotificationRetriesCannotExtendGracePeriod(t *testing.T) {
	workspace := t.TempDir()
	clock := newSidecarFakeClock(fixedTestNow)
	lr := &noopLeaseRunner{}

	var attempts atomic.Int32
	callbackSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		attempts.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer callbackSrv.Close()

	// Long backoffs (90s each) would exceed the 2m grace period if allowed to extend it.
	deliverer := newCallbackDeliverer(callbackSrv.URL, callbackSrv.Client(), clock, []time.Duration{90 * time.Second, 90 * time.Second, 90 * time.Second})

	cfg := testWorkerConfig(workspace)
	leases, err := lease.New(lease.Options{TTL: cfg.LeaseTTL, RenewEvery: cfg.LeaseRenewEvery, Runner: lr, Clock: clock})
	if err != nil {
		t.Fatal(err)
	}
	sc, err := newSidecar(sidecarOptions{
		Config:            cfg,
		Gateway:           connectors.Gateway{Transport: newFakeGateway(t)},
		Leases:            leases,
		Clock:             clock,
		Agent:             &fakeAgent{},
		Publisher:         &fakePublisher{},
		Deliverer:         deliverer,
		ReconcileInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sc.Shutdown)

	turn := sampleDispatch("turn-grace-cap", "CODE", fixedTestNow.Add(20*time.Minute))
	if rec := postTurn(t, sc.Handler(), mustJSON(t, turn)); rec.Code != http.StatusAccepted {
		t.Fatalf("POST = %d, want 202", rec.Code)
	}

	waitUntil(t, "initial attempt", func() bool { return attempts.Load() == 1 })
	waitUntil(t, "90s retry timer registered", func() bool {
		return slices.Contains(clock.ActiveTimerDurations(), 90*time.Second)
	})

	// At 90s: retry #1 fires; lease is still held (30s left in grace period).
	clock.Advance(90 * time.Second)
	waitUntil(t, "second attempt", func() bool { return attempts.Load() == 2 })
	waitUntil(t, "second 90s retry timer registered", func() bool {
		return slices.Contains(clock.ActiveTimerDurations(), 90*time.Second)
	})
	if leases.Active() != 1 {
		t.Fatalf("lease released early at 90s")
	}

	// At exact 2m (30s later): grace expires, pending retries cancel, lease releases!
	clock.Advance(30 * time.Second)
	waitUntil(t, "lease released at 2m grace expiry", func() bool { return leases.Active() == 0 })

	// Advancing another 5m must NOT fire any more retries!
	clock.Advance(5 * time.Minute)
	if got := attempts.Load(); got != 2 {
		t.Fatalf("notification retries continued past 2m grace: %d attempts", got)
	}
}

func TestImmediateAndRepeatedDeletesPersistAckAndReleaseLease(t *testing.T) {
	workspace := t.TempDir()
	clock := newSidecarFakeClock(fixedTestNow)
	lr := &noopLeaseRunner{}

	notified := make(chan string, 2)
	callbackSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		notified <- r.URL.Path
		w.WriteHeader(http.StatusOK)
	}))
	defer callbackSrv.Close()

	cfg := testWorkerConfig(workspace)
	leases, err := lease.New(lease.Options{TTL: cfg.LeaseTTL, RenewEvery: cfg.LeaseRenewEvery, Runner: lr, Clock: clock})
	if err != nil {
		t.Fatal(err)
	}
	sc, err := newSidecar(sidecarOptions{
		Config:            cfg,
		Gateway:           connectors.Gateway{Transport: newFakeGateway(t)},
		Leases:            leases,
		Clock:             clock,
		Agent:             &fakeAgent{},
		Publisher:         &fakePublisher{},
		Deliverer:         newCallbackDeliverer(callbackSrv.URL, callbackSrv.Client(), clock, nil),
		ReconcileInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sc.Shutdown)

	// Unknown turn DELETE -> 404.
	if rec := deleteTurn(t, sc.Handler(), "turn-does-not-exist"); rec.Code != http.StatusNotFound {
		t.Fatalf("unknown DELETE = %d, want 404", rec.Code)
	}

	turn := sampleDispatch("turn-imm-del", "CODE", fixedTestNow.Add(20*time.Minute))
	if rec := postTurn(t, sc.Handler(), mustJSON(t, turn)); rec.Code != http.StatusAccepted {
		t.Fatalf("POST = %d, want 202", rec.Code)
	}

	// Wait for callback notification to succeed.
	select {
	case path := <-notified:
		if path != "/internal/v1/turns/turn-imm-del/notify" {
			t.Fatalf("callback path = %q", path)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for callback")
	}

	// Successful callback and repeated GET /result must NOT remove result.json or release the grace lease.
	for range 2 {
		if rec := getResult(t, sc.Handler(), turn.TurnID); rec.Code != http.StatusOK {
			t.Fatalf("GET /result after callback = %d, want 200", rec.Code)
		}
	}
	if leases.Active() != 1 {
		t.Fatalf("grace lease released before DELETE or 2m expiry: active=%d", leases.Active())
	}

	// Immediate DELETE persists ack.json, removes result.json, and releases lease immediately!
	if rec := deleteTurn(t, sc.Handler(), turn.TurnID); rec.Code != http.StatusNoContent {
		t.Fatalf("DELETE = %d, want 204", rec.Code)
	}
	if leases.Active() != 0 {
		t.Fatalf("lease still active after DELETE: %d", leases.Active())
	}
	if calls := lr.snapshotCalls(); !slices.Equal(calls, []string{
		"sprite-env keep-awake --for 10m",
		"sprite-env keep-awake --release",
	}) {
		t.Fatalf("lease calls = %v", calls)
	}

	dir := filepath.Join(workspace, ".turns", turn.TurnID)
	if _, err := os.Stat(filepath.Join(dir, ackFileName)); err != nil {
		t.Fatalf("ack.json missing after DELETE: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, resultFileName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("result.json still exists after DELETE: %v", err)
	}

	// Repeated DELETE is idempotent (204) and does not issue extra lease releases.
	if rec := deleteTurn(t, sc.Handler(), turn.TurnID); rec.Code != http.StatusNoContent {
		t.Fatalf("repeated DELETE = %d, want 204", rec.Code)
	}
	if len(lr.snapshotCalls()) != 2 {
		t.Fatalf("repeated DELETE ran extra lease commands: %v", lr.snapshotCalls())
	}

	// Duplicate POST and GET /result now return 410 Gone; conflicting POST returns 409 Conflict.
	if rec := postTurn(t, sc.Handler(), mustJSON(t, turn)); rec.Code != http.StatusGone {
		t.Fatalf("duplicate POST after DELETE = %d, want 410", rec.Code)
	}
	if rec := getResult(t, sc.Handler(), turn.TurnID); rec.Code != http.StatusGone {
		t.Fatalf("GET /result after DELETE = %d, want 410", rec.Code)
	}
	conflict := turn
	conflict.Model = "different-model"
	if rec := postTurn(t, sc.Handler(), mustJSON(t, conflict)); rec.Code != http.StatusConflict {
		t.Fatalf("conflicting POST after DELETE = %d, want 409", rec.Code)
	}
}

func TestLateDeleteDoesNotAffectSecondTurnLeaseOrFiles(t *testing.T) {
	for _, afterGraceExpiry := range []bool{false, true} {
		name := "during_grace_overlap"
		if afterGraceExpiry {
			name = "after_grace_expiry"
		}
		t.Run(name, func(t *testing.T) {
			workspace := t.TempDir()
			clock := newSidecarFakeClock(fixedTestNow)
			lr := &noopLeaseRunner{}

			turn2Entered := make(chan struct{}, 1)
			releaseTurn2 := make(chan struct{})
			agent := &fakeAgent{
				waitFn: func(ctx context.Context, turn dispatch, _ turnProgress) (json.RawMessage, error) {
					if turn.TurnID == "turn-2" {
						select {
						case turn2Entered <- struct{}{}:
						default:
						}
						select {
						case <-releaseTurn2:
						case <-ctx.Done():
							return nil, ctx.Err()
						}
					}
					return json.RawMessage(`{"ok":true}`), nil
				},
			}
			del := newFakeDeliverer()

			cfg := testWorkerConfig(workspace)
			leases, err := lease.New(lease.Options{TTL: cfg.LeaseTTL, RenewEvery: cfg.LeaseRenewEvery, Runner: lr, Clock: clock})
			if err != nil {
				t.Fatal(err)
			}
			sc, err := newSidecar(sidecarOptions{
				Config:            cfg,
				Gateway:           connectors.Gateway{Transport: newFakeGateway(t)},
				Leases:            leases,
				Clock:             clock,
				Agent:             agent,
				Publisher:         &fakePublisher{},
				Deliverer:         del,
				ReconcileInterval: 10 * time.Millisecond,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(sc.Shutdown)

			// 1. Run turn-1 to completion WITHOUT acknowledging it yet.
			t1 := sampleDispatch("turn-1", "CODE", clock.Now().Add(20*time.Minute))
			if rec := postTurn(t, sc.Handler(), mustJSON(t, t1)); rec.Code != http.StatusAccepted {
				t.Fatalf("POST turn-1 = %d, want 202", rec.Code)
			}
			if got := del.wait(t); got != "turn-1" {
				t.Fatalf("delivered = %q, want turn-1", got)
			}
			waitUntil(t, "turn-1 workspace unlocked", func() bool { return scIdle(sc) })

			if afterGraceExpiry {
				clock.Advance(2 * time.Minute)
				waitUntil(t, "turn-1 grace lease expired", func() bool { return leases.Active() == 0 })
			} else if leases.Active() != 1 {
				t.Fatalf("turn-1 grace lease should still be held: active=%d", leases.Active())
			}

			// 2. Start turn-2 while turn-1 is still unacknowledged.
			t2 := sampleDispatch("turn-2", "CODE", clock.Now().Add(20*time.Minute))
			if rec := postTurn(t, sc.Handler(), mustJSON(t, t2)); rec.Code != http.StatusAccepted {
				t.Fatalf("POST turn-2 = %d, want 202", rec.Code)
			}
			<-turn2Entered

			// DELETE on in-progress turn-2 must fail with 409 Conflict.
			if rec := deleteTurn(t, sc.Handler(), "turn-2"); rec.Code != http.StatusConflict {
				t.Fatalf("DELETE active turn-2 = %d, want 409", rec.Code)
			}

			// 3. Late DELETE for turn-1 arrives while turn-2 holds an active lease!
			if rec := deleteTurn(t, sc.Handler(), "turn-1"); rec.Code != http.StatusNoContent {
				t.Fatalf("late DELETE turn-1 = %d, want 204", rec.Code)
			}

			// Verify turn-2's lease is STILL active and renewing, and turn-2's files are intact!
			if leases.Active() != 1 || leases.Renewing() != 1 {
				t.Fatalf("late DELETE turn-1 harmed turn-2 lease: active=%d renewing=%d", leases.Active(), leases.Renewing())
			}
			for _, f := range []string{dispatchFileName, progressFileName} {
				if _, err := os.Stat(filepath.Join(workspace, ".turns", "turn-2", f)); err != nil {
					t.Fatalf("late DELETE turn-1 removed turn-2/%s: %v", f, err)
				}
			}
			// Verify turn-1 was cleaned up (ack.json present, result.json gone).
			if _, err := os.Stat(filepath.Join(workspace, ".turns", "turn-1", ackFileName)); err != nil {
				t.Fatalf("turn-1 ack.json missing: %v", err)
			}
			if _, err := os.Stat(filepath.Join(workspace, ".turns", "turn-1", resultFileName)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("turn-1 result.json not removed: %v", err)
			}

			// Verify turn-2's lease still renews cleanly and turn-2 finishes normally!
			callsBefore := len(lr.snapshotCalls())
			clock.Advance(3 * time.Minute)
			waitUntil(t, "turn-2 lease renewed after late turn-1 DELETE", func() bool {
				return len(lr.snapshotCalls()) > callsBefore
			})

			close(releaseTurn2)
			if got := del.wait(t); got != "turn-2" {
				t.Fatalf("delivered = %q, want turn-2", got)
			}
			if rec := deleteTurn(t, sc.Handler(), "turn-2"); rec.Code != http.StatusNoContent {
				t.Fatalf("DELETE turn-2 = %d, want 204", rec.Code)
			}
			if leases.Active() != 0 {
				t.Fatalf("lease leaked after turn-2 DELETE: active=%d", leases.Active())
			}
		})
	}
}
