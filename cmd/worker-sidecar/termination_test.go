//go:build integration

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

type sidecarFakeClock struct {
	mu      sync.Mutex
	now     time.Time
	timers  []*sidecarFakeTimer
	changed chan struct{}
}

func newSidecarFakeClock(start time.Time) *sidecarFakeClock {
	return &sidecarFakeClock{
		now:     start.UTC(),
		changed: make(chan struct{}, 32),
	}
}

func (c *sidecarFakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *sidecarFakeClock) NewTimer(d time.Duration) lease.Timer {
	c.mu.Lock()
	t := &sidecarFakeTimer{
		clock:    c,
		deadline: c.now.Add(d),
		duration: d,
		ch:       make(chan time.Time, 1),
		active:   true,
	}
	c.timers = append(c.timers, t)
	c.mu.Unlock()
	c.signal()
	return t
}

func (c *sidecarFakeClock) signal() {
	select {
	case c.changed <- struct{}{}:
	default:
	}
}

func (c *sidecarFakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	now := c.now
	var due []*sidecarFakeTimer
	for _, t := range c.timers {
		if t.active && !t.deadline.After(now) {
			t.active = false
			due = append(due, t)
		}
	}
	c.mu.Unlock()
	for _, t := range due {
		t.ch <- now
	}
	if len(due) > 0 {
		c.signal()
	}
}

func (c *sidecarFakeClock) ActiveTimerDurations() []time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []time.Duration
	for _, t := range c.timers {
		if t.active {
			out = append(out, t.duration)
		}
	}
	return out
}

type sidecarFakeTimer struct {
	clock    *sidecarFakeClock
	deadline time.Time
	duration time.Duration
	ch       chan time.Time
	active   bool
}

func (t *sidecarFakeTimer) C() <-chan time.Time { return t.ch }

func (t *sidecarFakeTimer) Stop() bool {
	t.clock.mu.Lock()
	was := t.active
	t.active = false
	t.clock.mu.Unlock()
	if was {
		t.clock.signal()
	}
	return was
}

type fakeProcessManager struct {
	mu             sync.Mutex
	terminateCalls []string
	verifyCalls    []string
	terminateErr   error
	exited         bool
	verifyErr      error
}

func (p *fakeProcessManager) TerminateTools(_ context.Context, turnID string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.terminateCalls = append(p.terminateCalls, turnID)
	return p.terminateErr
}

func (p *fakeProcessManager) VerifyToolsExited(_ context.Context, turnID string) (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.verifyCalls = append(p.verifyCalls, turnID)
	return p.exited, p.verifyErr
}

func (p *fakeProcessManager) setExited(v bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.exited = v
}

func (p *fakeProcessManager) counts() (terminate, verify int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.terminateCalls), len(p.verifyCalls)
}

type fakeAgentServer struct {
	mu           sync.Mutex
	stopCalls    int
	verifyCalls  int
	restartConvs []string
	stopErr      error
	exited       bool
	verifyErr    error
	restartErr   error
}

func (s *fakeAgentServer) Stop(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stopCalls++
	return s.stopErr
}

func (s *fakeAgentServer) VerifyExited(context.Context) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.verifyCalls++
	return s.exited, s.verifyErr
}

func (s *fakeAgentServer) Restart(_ context.Context, conversationID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.restartConvs = append(s.restartConvs, conversationID)
	return s.restartErr
}

func (s *fakeAgentServer) setExited(v bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.exited = v
}

func (s *fakeAgentServer) snapshot() (stops, verifies int, restarts []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stopCalls, s.verifyCalls, slices.Clone(s.restartConvs)
}

func postCancel(t *testing.T, handler http.Handler, turnID string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, turnsPath+"/"+turnID+"/cancel", nil))
	return rec
}

func scIdle(sc *sidecar) bool {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	return sc.active == nil
}

func waitUntil(t *testing.T, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestStuckToolBlocksReuseAndWithholdsResultUntilExitConfirmed(t *testing.T) {
	workspace := t.TempDir()
	clock := newSidecarFakeClock(fixedTestNow)
	lr := &noopLeaseRunner{}

	var interruptPaths []string
	var mu sync.Mutex
	ohServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			t.Errorf("unexpected Authorization header sent to Agent Server")
		}
		mu.Lock()
		interruptPaths = append(interruptPaths, r.Method+" "+r.URL.Path)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, `{"status":"paused"}`)
	}))
	defer ohServer.Close()

	waitEntered := make(chan struct{}, 1)
	agent := &fakeAgent{
		submitFn: func(context.Context, dispatch, turnProgress) (PromptInspection, error) {
			return PromptInspection{Status: PromptRunning, ConversationID: "conv-stuck", RunID: "run-1"}, nil
		},
		waitFn: func(ctx context.Context, _ dispatch, _ turnProgress) (json.RawMessage, error) {
			select {
			case waitEntered <- struct{}{}:
			default:
			}
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	procs := &fakeProcessManager{exited: false} // Tool refuses to exit initially!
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
		Interrupter:       newOpenHandsInterrupter(ohServer.URL, ohServer.Client()),
		Processes:         procs,
		ReconcileInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sc.Shutdown)

	turn := sampleDispatch("turn-stuck-tool", "CODE", fixedTestNow.Add(20*time.Minute))
	if rec := postTurn(t, sc.Handler(), mustJSON(t, turn)); rec.Code != http.StatusAccepted {
		t.Fatalf("POST turn = %d, want 202", rec.Code)
	}
	<-waitEntered

	// Cancel the turn via private /cancel endpoint.
	if rec := postCancel(t, sc.Handler(), turn.TurnID); rec.Code != http.StatusAccepted {
		t.Fatalf("POST cancel = %d, want 202", rec.Code)
	}

	// Wait for interrupt + tool termination + failed exit verification.
	waitUntil(t, "uncertain termination recorded", func() bool {
		sc.mu.Lock()
		defer sc.mu.Unlock()
		return sc.active != nil && sc.active.uncertain
	})

	// Verify exact HTTP interrupt endpoint was called.
	mu.Lock()
	gotInterrupts := slices.Clone(interruptPaths)
	mu.Unlock()
	if !slices.Equal(gotInterrupts, []string{"POST /api/conversations/conv-stuck/interrupt"}) {
		t.Fatalf("interrupt calls = %v", gotInterrupts)
	}

	// Lease renewal MUST be stopped, yet lease is NOT released while exit is uncertain!
	if leases.Renewing() != 0 || leases.Active() != 1 {
		t.Fatalf("lease state during uncertain termination: active=%d renewing=%d, want 1/0", leases.Active(), leases.Renewing())
	}
	// Advancing clock 6m must run ZERO renewals.
	clock.Advance(6 * time.Minute)
	if calls := lr.snapshotCalls(); !slices.Equal(calls, []string{"sprite-env keep-awake --for 10m"}) {
		t.Fatalf("lease renewed or prematurely released while stuck: %v", calls)
	}

	// Result MUST remain pending (no result.json) and workspace reuse MUST be refused (409).
	resultPath := filepath.Join(workspace, ".turns", turn.TurnID, resultFileName)
	if _, err := os.Stat(resultPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("result.json published while tool still running: %v", err)
	}
	if rec := postTurn(t, sc.Handler(), mustJSON(t, turn)); rec.Code != http.StatusAccepted {
		t.Fatalf("duplicate POST while uncertain = %d, want 202", rec.Code)
	}
	nextTurn := sampleDispatch("turn-blocked", "CODE", fixedTestNow.Add(30*time.Minute))
	if rec := postTurn(t, sc.Handler(), mustJSON(t, nextTurn)); rec.Code != http.StatusConflict {
		t.Fatalf("new turn while tool stuck = %d, want 409", rec.Code)
	}

	// Now tool finally exits; a retry of /cancel confirms termination, publishes
	// CANCELLED result, releases lease, and unlocks the workspace.
	procs.setExited(true)
	if rec := postCancel(t, sc.Handler(), turn.TurnID); rec.Code != http.StatusAccepted {
		t.Fatalf("retry cancel = %d, want 202", rec.Code)
	}
	if got := del.wait(t); got != turn.TurnID {
		t.Fatalf("delivered = %q, want %q", got, turn.TurnID)
	}
	waitUntil(t, "lease released and workspace unlocked", func() bool {
		return leases.Active() == 0 && scIdle(sc)
	})

	raw, err := os.ReadFile(resultPath)
	if err != nil {
		t.Fatalf("missing result.json after confirmed termination: %v", err)
	}
	var res turnResult
	if err := json.Unmarshal(raw, &res); err != nil || res.Status != "CANCELLED" || res.TurnID != turn.TurnID {
		t.Fatalf("unexpected termination result: %s, %v", raw, err)
	}
	if calls := lr.snapshotCalls(); !slices.Equal(calls, []string{
		"sprite-env keep-awake --for 10m",
		"sprite-env keep-awake --release",
	}) {
		t.Fatalf("lease calls after confirmed termination = %v", calls)
	}
}

func TestUnresponsiveAgentServerFallbackStopAndRestartBeforeNextTurn(t *testing.T) {
	workspace := t.TempDir()
	clock := newSidecarFakeClock(fixedTestNow)
	lr := &noopLeaseRunner{}

	// Agent Server fails to acknowledge pause (returns 500).
	ohServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		fmt.Fprint(w, `{"status":"running"}`)
	}))
	defer ohServer.Close()

	waitEntered := make(chan struct{}, 1)
	agent := &fakeAgent{
		submitFn: func(_ context.Context, turn dispatch, _ turnProgress) (PromptInspection, error) {
			if turn.TurnID == "turn-next" {
				return PromptInspection{Status: PromptCompleted, ConversationID: "conv-saved", Output: json.RawMessage(`{"ok":true}`)}, nil
			}
			return PromptInspection{Status: PromptRunning, ConversationID: "conv-saved", RunID: "run-1"}, nil
		},
		waitFn: func(ctx context.Context, _ dispatch, _ turnProgress) (json.RawMessage, error) {
			select {
			case waitEntered <- struct{}{}:
			default:
			}
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	procs := &fakeProcessManager{exited: true}
	agentSrv := &fakeAgentServer{exited: false} // Exit initially unconfirmed!
	del := newFakeDeliverer()

	newSC := func() (*sidecar, *lease.Manager) {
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
			Interrupter:       newOpenHandsInterrupter(ohServer.URL, ohServer.Client()),
			Processes:         procs,
			AgentServer:       agentSrv,
			ReconcileInterval: 10 * time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		return sc, leases
	}

	sc, leases := newSC()
	turn1 := sampleDispatch("turn-unresponsive", "CODE", fixedTestNow.Add(20*time.Minute))
	if rec := postTurn(t, sc.Handler(), mustJSON(t, turn1)); rec.Code != http.StatusAccepted {
		t.Fatalf("POST turn1 = %d, want 202", rec.Code)
	}
	<-waitEntered

	// Advance clock to exact 20m deadline: interrupt fails, Agent Server Stop runs,
	// VerifyExited returns false -> termination stays uncertain.
	clock.Advance(20 * time.Minute)
	waitUntil(t, "uncertain after unconfirmed server exit", func() bool {
		sc.mu.Lock()
		defer sc.mu.Unlock()
		return sc.active != nil && sc.active.uncertain
	})
	stops, verifies, restarts := agentSrv.snapshot()
	if stops != 1 || verifies != 1 || len(restarts) != 0 {
		t.Fatalf("server controller = stops:%d verifies:%d restarts:%v", stops, verifies, restarts)
	}
	if _, err := os.Stat(filepath.Join(workspace, ".turns", turn1.TurnID, resultFileName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("result.json published before Agent Server exit confirmed")
	}

	// Now Agent Server exit is confirmed: retry cancel confirms termination,
	// records TIMED_OUT result, releases lease, and persists restart marker.
	agentSrv.setExited(true)
	if rec := postCancel(t, sc.Handler(), turn1.TurnID); rec.Code != http.StatusAccepted {
		t.Fatalf("retry cancel = %d, want 202", rec.Code)
	}
	if got := del.wait(t); got != turn1.TurnID {
		t.Fatalf("delivered = %q, want %q", got, turn1.TurnID)
	}
	waitUntil(t, "turn1 terminated cleanly", func() bool {
		return leases.Active() == 0 && scIdle(sc)
	})
	sc.Shutdown()

	raw, err := os.ReadFile(filepath.Join(workspace, ".turns", turn1.TurnID, resultFileName))
	if err != nil {
		t.Fatal(err)
	}
	var res turnResult
	if err := json.Unmarshal(raw, &res); err != nil || res.Status != "TIMED_OUT" {
		t.Fatalf("turn1 result = %s, want TIMED_OUT", raw)
	}

	// Restart sidecar before next turn to prove restart marker is durable across restarts.
	sc2, _ := newSC()
	t.Cleanup(sc2.Shutdown)
	if err := sc2.Recover(t.Context()); err != nil {
		t.Fatal(err)
	}

	// Next turn MUST restart Agent Server against the saved conversation ("conv-saved")
	// before submitting the prompt!
	turn2 := sampleDispatch("turn-next", "CODE", clock.Now().Add(20*time.Minute))
	if rec := postTurn(t, sc2.Handler(), mustJSON(t, turn2)); rec.Code != http.StatusAccepted {
		t.Fatalf("POST turn2 = %d, want 202", rec.Code)
	}
	if got := del.wait(t); got != turn2.TurnID {
		t.Fatalf("delivered = %q, want %q", got, turn2.TurnID)
	}
	sc2.Shutdown()

	_, _, restarts = agentSrv.snapshot()
	if !slices.Equal(restarts, []string{"conv-saved"}) {
		t.Fatalf("Agent Server restarts = %v, want [conv-saved]", restarts)
	}
	// Restart marker should be cleared after successful restart.
	if _, err := os.Stat(sc2.restartMarkerPath()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("server restart marker not cleared: %v", err)
	}
}

func TestRestartNearExpiryPreservesOriginalDeadline(t *testing.T) {
	workspace := t.TempDir()
	// Turn originally dispatched at T0 with 20m deadline (T0 + 20m).
	// Sidecar restarts at T0 + 19m58s (only 2 seconds left on the original budget!).
	origDeadline := fixedTestNow.Add(20 * time.Minute)
	restartNow := origDeadline.Add(-2 * time.Second)
	clock := newSidecarFakeClock(restartNow)
	lr := &noopLeaseRunner{}

	turn := sampleDispatch("turn-near-expiry", "CODE", origDeadline)
	seedTurnOnDisk(t, workspace, turn, &turnProgress{
		Phase:          phasePromptRunning,
		ConversationID: "conv-near",
		RunID:          "run-near",
	}, "")

	var interrupted atomic.Int32
	ohServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/conversations/conv-near/interrupt" {
			interrupted.Add(1)
		}
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, `{"paused":true}`)
	}))
	defer ohServer.Close()

	waitEntered := make(chan struct{}, 1)
	agent := &fakeAgent{
		inspectFn: func(context.Context, dispatch, turnProgress) (PromptInspection, error) {
			return PromptInspection{Status: PromptRunning, ConversationID: "conv-near", RunID: "run-near"}, nil
		},
		waitFn: func(ctx context.Context, _ dispatch, _ turnProgress) (json.RawMessage, error) {
			select {
			case waitEntered <- struct{}{}:
			default:
			}
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	procs := &fakeProcessManager{exited: true}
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
		Interrupter:       newOpenHandsInterrupter(ohServer.URL, ohServer.Client()),
		Processes:         procs,
		ReconcileInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sc.Shutdown)

	if err := sc.Recover(t.Context()); err != nil {
		t.Fatal(err)
	}
	<-waitEntered

	// Verify the deadline timer is scheduled for the remaining 2s, NOT a fresh 20m!
	if !slices.Contains(clock.ActiveTimerDurations(), 2*time.Second) {
		t.Fatalf("expected 2s remaining deadline timer, got %v", clock.ActiveTimerDurations())
	}

	// Advance 2s: original deadline fires immediately!
	clock.Advance(2 * time.Second)
	if got := del.wait(t); got != turn.TurnID {
		t.Fatalf("delivered = %q, want %q", got, turn.TurnID)
	}
	waitUntil(t, "near-expiry lease released", func() bool {
		return leases.Active() == 0
	})

	if interrupted.Load() != 1 {
		t.Fatalf("interrupt calls = %d, want 1", interrupted.Load())
	}
	termCalls, verifyCalls := procs.counts()
	if termCalls != 1 || verifyCalls != 1 {
		t.Fatalf("tool termination counts = %d/%d, want 1/1", termCalls, verifyCalls)
	}
	raw, err := os.ReadFile(filepath.Join(workspace, ".turns", turn.TurnID, resultFileName))
	if err != nil {
		t.Fatal(err)
	}
	var res turnResult
	if err := json.Unmarshal(raw, &res); err != nil || res.Status != "TIMED_OUT" {
		t.Fatalf("result = %s, want TIMED_OUT", raw)
	}
}

func TestRepeatedCancellationAndOldCancelDuringLaterTurn(t *testing.T) {
	workspace := t.TempDir()
	clock := newSidecarFakeClock(fixedTestNow)
	lr := &noopLeaseRunner{}

	// Pre-populate an older acknowledged turn (turn-0) and an older completed turn (turn-1).
	t0 := sampleDispatch("turn-0-acked", "REVIEW", fixedTestNow.Add(-10*time.Minute))
	t0Dir := seedTurnOnDisk(t, workspace, t0, &turnProgress{Phase: phaseOutcomeStored}, "")
	if err := writeFileAtomic(filepath.Join(t0Dir, ackFileName), []byte(`{"turn_id":"turn-0-acked","acknowledged_at":"2026-12-28T17:50:00Z"}`)); err != nil {
		t.Fatal(err)
	}

	t1 := sampleDispatch("turn-1-completed", "CODE", fixedTestNow.Add(-5*time.Minute))
	t1Dir := seedTurnOnDisk(t, workspace, t1, &turnProgress{Phase: phaseOutcomeStored}, "")
	t1Result := `{"turn_id":"turn-1-completed","mode":"CODE","status":"COMPLETED","outcome":"PUSHED","pr_number":7,"pushed_sha":"0123456789abcdef0123456789abcdef01234567"}`
	if err := writeFileAtomic(filepath.Join(t1Dir, resultFileName), []byte(t1Result)); err != nil {
		t.Fatal(err)
	}

	var interruptCount atomic.Int32
	ohServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		interruptCount.Add(1)
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, `{"status":"paused"}`)
	}))
	defer ohServer.Close()

	waitEntered := make(chan struct{}, 1)
	agent := &fakeAgent{
		submitFn: func(context.Context, dispatch, turnProgress) (PromptInspection, error) {
			return PromptInspection{Status: PromptRunning, ConversationID: "conv-2", RunID: "run-2"}, nil
		},
		waitFn: func(ctx context.Context, _ dispatch, _ turnProgress) (json.RawMessage, error) {
			select {
			case waitEntered <- struct{}{}:
			default:
			}
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	procs := &fakeProcessManager{exited: true}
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
		Interrupter:       newOpenHandsInterrupter(ohServer.URL, ohServer.Client()),
		Processes:         procs,
		ReconcileInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sc.Shutdown)

	// Start turn-2.
	t2 := sampleDispatch("turn-2-active", "CODE", fixedTestNow.Add(20*time.Minute))
	if rec := postTurn(t, sc.Handler(), mustJSON(t, t2)); rec.Code != http.StatusAccepted {
		t.Fatalf("POST turn-2 = %d, want 202", rec.Code)
	}
	<-waitEntered

	// Old cancellations arriving while turn-2 is active MUST NOT affect turn-2 or delete turn-1's result!
	if rec := postCancel(t, sc.Handler(), t0.TurnID); rec.Code != http.StatusGone {
		t.Fatalf("cancel acked turn-0 = %d, want 410", rec.Code)
	}
	if rec := postCancel(t, sc.Handler(), t1.TurnID); rec.Code != http.StatusOK || rec.Body.String() != t1Result {
		t.Fatalf("cancel completed turn-1 = %d (%q), want 200 with stored result", rec.Code, rec.Body.String())
	}
	if _, err := os.Stat(filepath.Join(t1Dir, resultFileName)); err != nil {
		t.Fatalf("cancel deleted completed turn-1 result.json: %v", err)
	}
	if rec := postCancel(t, sc.Handler(), "turn-nonexistent"); rec.Code != http.StatusNotFound {
		t.Fatalf("cancel unknown turn = %d, want 404", rec.Code)
	}

	// Confirm turn-2 is completely untouched: lease still active & renewing, zero interrupts!
	if leases.Active() != 1 || leases.Renewing() != 1 || interruptCount.Load() != 0 {
		t.Fatalf("old cancel disturbed turn-2: lease active=%d renewing=%d interrupts=%d",
			leases.Active(), leases.Renewing(), interruptCount.Load())
	}
	// Lease renewal for turn-2 still fires normally at 3m!
	clock.Advance(3 * time.Minute)
	waitUntil(t, "turn-2 lease renewed", func() bool {
		return len(lr.snapshotCalls()) == 2
	})

	// Now issue repeated concurrent cancellations for turn-2 itself.
	var wg sync.WaitGroup
	codes := make([]int, 6)
	for i := range 6 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			codes[idx] = postCancel(t, sc.Handler(), t2.TurnID).Code
		}(i)
	}
	wg.Wait()
	for i, code := range codes {
		if code != http.StatusAccepted && code != http.StatusOK {
			t.Fatalf("repeated cancel %d status = %d, want 202 or 200", i, code)
		}
	}

	if got := del.wait(t); got != t2.TurnID {
		t.Fatalf("delivered = %q, want %q", got, t2.TurnID)
	}
	waitUntil(t, "turn-2 terminated", func() bool {
		return leases.Active() == 0 && scIdle(sc)
	})

	// Repeated cancellation must execute interrupt and tool termination only once.
	if interruptCount.Load() != 1 {
		t.Fatalf("interrupt calls = %d, want 1", interruptCount.Load())
	}
	if termCalls, verifyCalls := procs.counts(); termCalls != 1 || verifyCalls != 1 {
		t.Fatalf("tool termination counts = %d/%d, want 1/1", termCalls, verifyCalls)
	}

	// Cancelling turn-2 again after it already terminated returns 200 with CANCELLED result
	// and never deletes result.json.
	rec := postCancel(t, sc.Handler(), t2.TurnID)
	if rec.Code != http.StatusOK {
		t.Fatalf("post-completion cancel = %d, want 200", rec.Code)
	}
	var res turnResult
	if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil || res.Status != "CANCELLED" {
		t.Fatalf("post-completion cancel body = %q", rec.Body.String())
	}
}
