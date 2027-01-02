//go:build integration

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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

	"github.com/dkh/mylca/internal/connectors"
	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/lease"
)

// lifecycleEnv bundles a temporary workspace, controlled clock, and local
// substitutes for the orchestrator callback, Sprites gateway & keep-awake CLI,
// GitHub publisher, and OpenHands Agent Server.
type lifecycleEnv struct {
	t         *testing.T
	workspace string
	clock     *sidecarFakeClock
	gateway   *fakeGateway

	leaseRunner *noopLeaseRunner
	orchSrv     *httptest.Server
	orchMu      sync.Mutex
	orchNotify  []string
	orchFailAll atomic.Bool

	ohHTTP         *httptest.Server
	ohMu           sync.Mutex
	ohInterruptErr bool
	ohInterrupts   []string
	ohPrompts      map[string]int // turnID -> prompt submission count
	ohConvs        map[string]string
	ohActiveConv   string
	ohWaitGate     map[string]chan struct{}
	ohWaitEntered  chan string

	procs    *fakeProcessManager
	agentSrv *fakeAgentServer

	pubMu         sync.Mutex
	pubConfirmed  map[string]json.RawMessage
	pubWrites     map[string]int
	pubReconciles map[string]int
	pubAfterWrite func(turnID string)
}

func newLifecycleEnv(t *testing.T, start time.Time) *lifecycleEnv {
	t.Helper()
	env := &lifecycleEnv{
		t:             t,
		workspace:     t.TempDir(),
		clock:         newSidecarFakeClock(start),
		gateway:       newFakeGateway(t),
		leaseRunner:   &noopLeaseRunner{},
		ohPrompts:     make(map[string]int),
		ohConvs:       make(map[string]string),
		ohActiveConv:  "conv-worker-1",
		ohWaitGate:    make(map[string]chan struct{}),
		ohWaitEntered: make(chan string, 16),
		procs:         &fakeProcessManager{exited: true},
		agentSrv:      &fakeAgentServer{exited: true},
		pubConfirmed:  make(map[string]json.RawMessage),
		pubWrites:     make(map[string]int),
		pubReconciles: make(map[string]int),
	}

	env.orchSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if len(body) != 0 {
			t.Errorf("orchestrator callback received non-empty body: %q", body)
		}
		if r.Header.Get("Authorization") != "" {
			t.Errorf("orchestrator callback received Authorization header")
		}
		env.orchMu.Lock()
		env.orchNotify = append(env.orchNotify, r.Method+" "+r.URL.Path)
		env.orchMu.Unlock()
		if env.orchFailAll.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(env.orchSrv.Close)

	env.ohHTTP = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		env.ohMu.Lock()
		env.ohInterrupts = append(env.ohInterrupts, r.Method+" "+r.URL.Path)
		fail := env.ohInterruptErr
		env.ohMu.Unlock()
		if fail {
			w.WriteHeader(http.StatusInternalServerError)
			fmt.Fprint(w, `{"status":"running"}`)
			return
		}
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, `{"status":"paused"}`)
	}))
	t.Cleanup(env.ohHTTP.Close)

	return env
}

// OpenHands AgentClient implementation backed by lifecycleEnv state.
func (e *lifecycleEnv) InspectPrompt(_ context.Context, turn dispatch, _ turnProgress) (PromptInspection, error) {
	e.ohMu.Lock()
	defer e.ohMu.Unlock()
	if e.ohPrompts[turn.TurnID] == 0 {
		return PromptInspection{Status: PromptAbsent, ConversationID: e.ohActiveConv}, nil
	}
	return PromptInspection{
		Status:         PromptRunning,
		ConversationID: e.ohConvs[turn.TurnID],
		RunID:          "run-" + turn.TurnID,
	}, nil
}

func (e *lifecycleEnv) SubmitPrompt(_ context.Context, turn dispatch, _ turnProgress) (PromptInspection, error) {
	e.ohMu.Lock()
	defer e.ohMu.Unlock()
	e.ohPrompts[turn.TurnID]++
	convID := e.ohActiveConv
	e.ohConvs[turn.TurnID] = convID
	return PromptInspection{
		Status:         PromptRunning,
		ConversationID: convID,
		RunID:          "run-" + turn.TurnID,
	}, nil
}

func (e *lifecycleEnv) WaitRun(ctx context.Context, turn dispatch, _ turnProgress) (json.RawMessage, error) {
	e.ohMu.Lock()
	gate := e.ohWaitGate[turn.TurnID]
	e.ohMu.Unlock()

	select {
	case e.ohWaitEntered <- turn.TurnID:
	default:
	}

	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return json.RawMessage(`{"turn_id":"` + turn.TurnID + `"}`), nil
}

// GitHub Publisher implementation backed by lifecycleEnv state.
func (e *lifecycleEnv) Reconcile(_ context.Context, turn dispatch, _ *github.WorkerAccess, _ turnProgress) (PublishReconciliation, error) {
	e.pubMu.Lock()
	defer e.pubMu.Unlock()
	e.pubReconciles[turn.TurnID]++
	if out, ok := e.pubConfirmed[turn.TurnID]; ok {
		return PublishReconciliation{Status: PublishConfirmed, Outcome: out}, nil
	}
	return PublishReconciliation{Status: PublishMissing}, nil
}

func (e *lifecycleEnv) Publish(_ context.Context, turn dispatch, _ *github.WorkerAccess, _ turnProgress) (json.RawMessage, error) {
	e.pubMu.Lock()
	e.pubWrites[turn.TurnID]++
	sha := fmt.Sprintf("%040x", e.pubWrites[turn.TurnID]+len(turn.TurnID))
	res := turnResult{
		TurnID:    turn.TurnID,
		Mode:      turn.Mode,
		Status:    resultStatusCompleted,
		Outcome:   "PUSHED",
		PRNumber:  7,
		PushedSHA: sha,
	}
	b, _ := json.Marshal(res)
	e.pubConfirmed[turn.TurnID] = b
	hook := e.pubAfterWrite
	e.pubMu.Unlock()

	if hook != nil {
		hook(turn.TurnID)
	}
	return b, nil
}

func (e *lifecycleEnv) setGate(turnID string) chan struct{} {
	ch := make(chan struct{})
	e.ohMu.Lock()
	e.ohWaitGate[turnID] = ch
	e.ohMu.Unlock()
	return ch
}

func (e *lifecycleEnv) waitForAgent(turnID string) {
	e.t.Helper()
	deadline := time.After(3 * time.Second)
	for {
		select {
		case got := <-e.ohWaitEntered:
			if got == turnID {
				return
			}
		case <-deadline:
			e.t.Fatalf("timed out waiting for agent WaitRun(%s)", turnID)
		}
	}
}

func (e *lifecycleEnv) notifyCount() int {
	e.orchMu.Lock()
	defer e.orchMu.Unlock()
	return len(e.orchNotify)
}

type runningSidecar struct {
	sc     *sidecar
	leases *lease.Manager
	srv    *httptest.Server
	drop   atomic.Bool
}

func (e *lifecycleEnv) startSidecar(recoverOnStart bool, notifyBackoff []time.Duration) *runningSidecar {
	e.t.Helper()
	cfg := testWorkerConfig(e.workspace)
	cfg.CallbackURL = e.orchSrv.URL

	leases, err := lease.New(lease.Options{
		TTL:        cfg.LeaseTTL,
		RenewEvery: cfg.LeaseRenewEvery,
		Runner:     e.leaseRunner,
		Clock:      e.clock,
	})
	if err != nil {
		e.t.Fatal(err)
	}
	sc, err := newSidecar(sidecarOptions{
		Config:            cfg,
		Gateway:           connectors.Gateway{Transport: e.gateway},
		Leases:            leases,
		Clock:             e.clock,
		Agent:             e,
		Publisher:         e,
		Deliverer:         newCallbackDeliverer(cfg.CallbackURL, e.orchSrv.Client(), e.clock, notifyBackoff),
		Interrupter:       newOpenHandsInterrupter(e.ohHTTP.URL, e.ohHTTP.Client()),
		Processes:         e.procs,
		AgentServer:       e.agentSrv,
		ReconcileInterval: 10 * time.Millisecond,
	})
	if err != nil {
		e.t.Fatal(err)
	}
	if recoverOnStart {
		if err := sc.Recover(e.t.Context()); err != nil {
			e.t.Fatalf("Recover failed: %v", err)
		}
	}

	rs := &runningSidecar{sc: sc, leases: leases}
	rs.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == turnsPath && rs.drop.CompareAndSwap(true, false) {
			rec := httptest.NewRecorder()
			sc.Handler().ServeHTTP(rec, r)
			if rec.Code != http.StatusAccepted {
				e.t.Errorf("dropped dispatch returned %d, want 202", rec.Code)
			}
			if hj, ok := w.(http.Hijacker); ok {
				if conn, _, err := hj.Hijack(); err == nil {
					_ = conn.Close()
				}
			}
			return
		}
		sc.Handler().ServeHTTP(w, r)
	}))
	e.t.Cleanup(rs.stop)
	return rs
}

func (r *runningSidecar) stop() {
	r.srv.Close()
	r.sc.Shutdown()
}

func (r *runningSidecar) httpDo(t *testing.T, method, path, body string) (int, string, error) {
	t.Helper()
	var rd io.Reader
	if body != "" {
		rd = strings.NewReader(body)
	}
	req, err := http.NewRequestWithContext(t.Context(), method, r.srv.URL+path, rd)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := r.srv.Client().Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, "", err
	}
	return resp.StatusCode, string(b), nil
}

// TestLifecycleLostResponseRetryAcrossRestartAndProgression covers E04-08 AC1:
// Submit a turn, lose the acceptance response, restart, retry with original
// deadline, verify one prompt and one publication, and verify duplicate POSTs
// progress through 202 -> 200 -> 410 across completion and acknowledgement.
func TestLifecycleLostResponseRetryAcrossRestartAndProgression(t *testing.T) {
	env := newLifecycleEnv(t, fixedTestNow)
	gate := env.setGate("turn-e04-08-1")

	rs1 := env.startSidecar(true, nil)
	rs1.drop.Store(true)

	origDeadline := fixedTestNow.Add(20 * time.Minute)
	turn := sampleDispatch("turn-e04-08-1", "CODE", origDeadline)
	payload := mustJSON(t, turn)

	// 1. Submit turn over HTTP and lose the acceptance response after server-side 202.
	if _, _, err := rs1.httpDo(t, http.MethodPost, turnsPath, payload); err == nil {
		t.Fatal("expected dropped TCP connection on initial POST")
	}
	env.waitForAgent(turn.TurnID)

	// 2. Restart sidecar while turn is still running (simulating sleep/restart before retry).
	rs1.stop()
	rs2 := env.startSidecar(true, nil)
	env.waitForAgent(turn.TurnID)

	// 3. Duplicate POST while running returns 202; changed deadline is rejected (409).
	if status, _, err := rs2.httpDo(t, http.MethodPost, turnsPath, payload); err != nil || status != http.StatusAccepted {
		t.Fatalf("retry while running = %d, %v; want 202", status, err)
	}
	changed := turn
	changed.DeadlineAt = origDeadline.Add(5 * time.Minute)
	if status, _, err := rs2.httpDo(t, http.MethodPost, turnsPath, mustJSON(t, changed)); err != nil || status != http.StatusConflict {
		t.Fatalf("retry with changed deadline = %d, %v; want 409", status, err)
	}

	// Verify persisted original deadline is untouched.
	rawDispatch, err := os.ReadFile(filepath.Join(env.workspace, ".turns", turn.TurnID, dispatchFileName))
	if err != nil {
		t.Fatal(err)
	}
	var stored dispatch
	if err := json.Unmarshal(rawDispatch, &stored); err != nil || !stored.DeadlineAt.Equal(origDeadline) {
		t.Fatalf("persisted deadline = %v, want %v", stored.DeadlineAt, origDeadline)
	}

	// 4. Complete the run and wait for orchestrator wake callback.
	close(gate)
	waitUntil(t, "orchestrator notified", func() bool { return env.notifyCount() == 1 })

	// Verify exactly one prompt and one GitHub publication occurred across the restart.
	env.ohMu.Lock()
	promptCount := env.ohPrompts[turn.TurnID]
	env.ohMu.Unlock()
	if promptCount != 1 {
		t.Fatalf("prompt count = %d, want 1", promptCount)
	}
	env.pubMu.Lock()
	pubCount := env.pubWrites[turn.TurnID]
	env.pubMu.Unlock()
	if pubCount != 1 {
		t.Fatalf("publication count = %d, want 1", pubCount)
	}

	// 5. Duplicate POST after completion returns 200 with stored result JSON.
	status, dupBody, err := rs2.httpDo(t, http.MethodPost, turnsPath, payload)
	if err != nil || status != http.StatusOK {
		t.Fatalf("duplicate POST after completion = %d, %v; want 200", status, err)
	}
	getStatus, getBody, err := rs2.httpDo(t, http.MethodGet, turnsPath+"/"+turn.TurnID+"/result", "")
	if err != nil || getStatus != http.StatusOK || getBody != dupBody {
		t.Fatalf("GET /result = %d (%q), want 200 matching %q", getStatus, getBody, dupBody)
	}

	// 6. Acknowledge via DELETE -> 204; duplicate POST now returns 410 Gone.
	if status, _, err := rs2.httpDo(t, http.MethodDelete, turnsPath+"/"+turn.TurnID, ""); err != nil || status != http.StatusNoContent {
		t.Fatalf("DELETE = %d, %v; want 204", status, err)
	}
	if status, _, err := rs2.httpDo(t, http.MethodPost, turnsPath, payload); err != nil || status != http.StatusGone {
		t.Fatalf("duplicate POST after DELETE = %d, %v; want 410", status, err)
	}
	if rs2.leases.Active() != 0 {
		t.Fatalf("lease still active after DELETE: %d", rs2.leases.Active())
	}
}

// TestLifecycleRestartNearDeadlineFallbackShutdownAndConversationResume covers E04-08 AC2:
// Restart near the deadline with a stuck tool and unresponsive Agent Server;
// verify interrupt attempt, fallback shutdown, blocked workspace reuse while
// exit is uncertain, and resuming the saved conversation only after recovery.
func TestLifecycleRestartNearDeadlineFallbackShutdownAndConversationResume(t *testing.T) {
	env := newLifecycleEnv(t, fixedTestNow)
	env.ohActiveConv = "conv-saved-e04-08"
	gate1 := env.setGate("turn-near-1")

	rs1 := env.startSidecar(true, nil)
	origDeadline := fixedTestNow.Add(20 * time.Minute)
	turn1 := sampleDispatch("turn-near-1", "CODE", origDeadline)
	if status, _, err := rs1.httpDo(t, http.MethodPost, turnsPath, mustJSON(t, turn1)); err != nil || status != http.StatusAccepted {
		t.Fatalf("POST turn1 = %d, %v; want 202", status, err)
	}
	env.waitForAgent(turn1.TurnID)

	// Advance clock to 3 seconds before the original 20m deadline, then restart sidecar.
	env.clock.Advance(19*time.Minute + 57*time.Second)
	rs1.stop()

	// Make OpenHands unresponsive to /interrupt and keep the tool process stuck!
	env.ohMu.Lock()
	env.ohInterruptErr = true
	env.ohMu.Unlock()
	env.procs.setExited(false)
	env.agentSrv.setExited(true) // Agent Server stops cleanly, tool remains stuck.

	rs2 := env.startSidecar(true, nil)
	env.waitForAgent(turn1.TurnID)

	// Advance 3s -> hits the original persisted deadline (not reset by restart!).
	env.clock.Advance(3 * time.Second)
	waitUntil(t, "uncertain termination due to stuck tool", func() bool {
		rs2.sc.mu.Lock()
		defer rs2.sc.mu.Unlock()
		return rs2.sc.active != nil && rs2.sc.active.uncertain
	})

	// Verify HTTP interrupt was attempted and fallback Agent Server shutdown ran.
	env.ohMu.Lock()
	gotInterrupts := slices.Clone(env.ohInterrupts)
	env.ohMu.Unlock()
	if !slices.Equal(gotInterrupts, []string{"POST /api/conversations/conv-saved-e04-08/interrupt"}) {
		t.Fatalf("interrupts = %v", gotInterrupts)
	}
	stops, verifies, restarts := env.agentSrv.snapshot()
	if stops != 1 || verifies != 1 || len(restarts) != 0 {
		t.Fatalf("agent server state = stops:%d verifies:%d restarts:%v", stops, verifies, restarts)
	}

	// While tool exit is uncertain: result stays pending (202), lease renewal stopped,
	// and workspace reuse for Turn 2 is REFUSED (409).
	if rs2.leases.Renewing() != 0 {
		t.Fatalf("lease still renewing past deadline: %d", rs2.leases.Renewing())
	}
	if status, _, err := rs2.httpDo(t, http.MethodGet, turnsPath+"/"+turn1.TurnID+"/result", ""); err != nil || status != http.StatusAccepted {
		t.Fatalf("GET /result while uncertain = %d, %v; want 202", status, err)
	}
	turn2 := sampleDispatch("turn-after-recovery", "CODE", env.clock.Now().Add(20*time.Minute))
	if status, _, err := rs2.httpDo(t, http.MethodPost, turnsPath, mustJSON(t, turn2)); err != nil || status != http.StatusConflict {
		t.Fatalf("Turn 2 while exit uncertain = %d, %v; want 409", status, err)
	}

	// Tool finally exits; restart into sidecar #3 so Recover() confirms termination.
	close(gate1)
	env.procs.setExited(true)
	rs2.stop()

	rs3 := env.startSidecar(true, nil)
	waitUntil(t, "turn1 TIMED_OUT published and workspace unlocked", func() bool {
		return scIdle(rs3.sc)
	})
	status, resBody, err := rs3.httpDo(t, http.MethodGet, turnsPath+"/"+turn1.TurnID+"/result", "")
	if err != nil || status != http.StatusOK {
		t.Fatalf("GET turn1 result after recovery = %d, %v; want 200", status, err)
	}
	var res1 turnResult
	if err := json.Unmarshal([]byte(resBody), &res1); err != nil || res1.Status != resultStatusTimedOut {
		t.Fatalf("turn1 result = %s, want TIMED_OUT", resBody)
	}
	if status, _, err := rs3.httpDo(t, http.MethodDelete, turnsPath+"/"+turn1.TurnID, ""); err != nil || status != http.StatusNoContent {
		t.Fatalf("DELETE turn1 = %d, %v; want 204", status, err)
	}

	// Now Turn 2 is accepted, restarts Agent Server against the saved conversation, and completes!
	beforeNotify := env.notifyCount()
	if status, _, err := rs3.httpDo(t, http.MethodPost, turnsPath, mustJSON(t, turn2)); err != nil || status != http.StatusAccepted {
		t.Fatalf("POST turn2 after recovery = %d, %v; want 202", status, err)
	}
	waitUntil(t, "turn2 notified", func() bool { return env.notifyCount() > beforeNotify })

	_, _, restarts = env.agentSrv.snapshot()
	if !slices.Equal(restarts, []string{"conv-saved-e04-08"}) {
		t.Fatalf("Agent Server restarts = %v, want [conv-saved-e04-08]", restarts)
	}
	env.ohMu.Lock()
	turn2Conv := env.ohConvs[turn2.TurnID]
	env.ohMu.Unlock()
	if turn2Conv != "conv-saved-e04-08" {
		t.Fatalf("turn2 conversation = %q, want conv-saved-e04-08", turn2Conv)
	}
}

// TestLifecycleInterruptedPublicationFailedNotificationsGraceExpiryAndRestart covers E04-08 AC3:
// Interrupt result publication between outcome.json and result.json, fail every
// notification attempt, let the 2-minute grace period expire, restart, and
// retrieve the completed result without rerunning the turn.
func TestLifecycleInterruptedPublicationFailedNotificationsGraceExpiryAndRestart(t *testing.T) {
	env := newLifecycleEnv(t, fixedTestNow)
	env.orchFailAll.Store(true)

	turn := sampleDispatch("turn-interrupt-pub", "CODE", fixedTestNow.Add(20*time.Minute))
	outcome := fmt.Sprintf(`{"turn_id":%q,"mode":"CODE","status":"COMPLETED","outcome":"PUSHED","pr_number":11,"pushed_sha":%q}`,
		turn.TurnID, validSHA)
	dir := seedTurnOnDisk(t, env.workspace, turn, &turnProgress{Phase: phaseOutcomeStored}, outcome)

	// Simulate crash mid-publication leaving a partial temp file and no result.json.
	partialTmp := filepath.Join(dir, ".tmp-crashed-publish")
	if err := os.WriteFile(partialTmp, []byte(`{"turn_id":"turn-interrupt-pub","stat`), 0o644); err != nil {
		t.Fatal(err)
	}

	backoff := []time.Duration{5 * time.Second, 10 * time.Second, 20 * time.Second}
	rs1 := env.startSidecar(true, backoff)

	// Wait for initial failed callback + drive all 3 backoff retries -> 4 failed attempts total.
	waitUntil(t, "initial failed callback", func() bool { return env.notifyCount() == 1 })
	for i, d := range backoff {
		want := i + 2
		waitUntil(t, "backoff timer active", func() bool {
			return slices.Contains(env.clock.ActiveTimerDurations(), d)
		})
		env.clock.Advance(d)
		waitUntil(t, "callback retry attempted", func() bool { return env.notifyCount() == want })
	}

	// Verify partial temp file was cleaned and neither OpenHands nor GitHub Publish reran.
	if _, err := os.Stat(partialTmp); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("partial temp file survived recovery: %v", err)
	}
	env.ohMu.Lock()
	prompts := env.ohPrompts[turn.TurnID]
	env.ohMu.Unlock()
	env.pubMu.Lock()
	writes := env.pubWrites[turn.TurnID]
	env.pubMu.Unlock()
	if prompts != 0 || writes != 0 {
		t.Fatalf("recovery reran turn after outcome persistence: prompts=%d writes=%d", prompts, writes)
	}

	// Let 2-minute grace period expire (35s already elapsed -> advance 90s).
	env.clock.Advance(90 * time.Second)
	waitUntil(t, "lease released after grace expiry", func() bool { return rs1.leases.Active() == 0 })

	// Restart sidecar after grace expiry & simulated sleep.
	rs1.stop()
	rs2 := env.startSidecar(true, backoff)
	if rs2.leases.Active() != 0 {
		t.Fatalf("completed turn acquired lease on restart: %d", rs2.leases.Active())
	}

	// Retrieve completed result over HTTP without rerunning the turn, then acknowledge.
	status, body, err := rs2.httpDo(t, http.MethodGet, turnsPath+"/"+turn.TurnID+"/result", "")
	if err != nil || status != http.StatusOK || body != outcome {
		t.Fatalf("GET /result after grace & restart = %d (%q), want 200 %q", status, body, outcome)
	}
	if status, _, err := rs2.httpDo(t, http.MethodDelete, turnsPath+"/"+turn.TurnID, ""); err != nil || status != http.StatusNoContent {
		t.Fatalf("DELETE = %d, %v; want 204", status, err)
	}
	if status, _, err := rs2.httpDo(t, http.MethodGet, turnsPath+"/"+turn.TurnID+"/result", ""); err != nil || status != http.StatusGone {
		t.Fatalf("GET /result after DELETE = %d, %v; want 410", status, err)
	}
}

// TestLifecycleSubsequentTurnAndDelayedAckIsolation covers E04-08 AC4:
// Start Turn 2 as soon as Turn 1 stops and its output is durable, then deliver
// a delayed DELETE for Turn 1 and prove Turn 2's files and lease stay intact.
func TestLifecycleSubsequentTurnAndDelayedAckIsolation(t *testing.T) {
	env := newLifecycleEnv(t, fixedTestNow)
	gate2 := env.setGate("turn-seq-2")

	rs := env.startSidecar(true, nil)

	// 1. Run Turn 1 to completion and durable result.json without acknowledging yet.
	t1 := sampleDispatch("turn-seq-1", "CODE", env.clock.Now().Add(20*time.Minute))
	if status, _, err := rs.httpDo(t, http.MethodPost, turnsPath, mustJSON(t, t1)); err != nil || status != http.StatusAccepted {
		t.Fatalf("POST turn1 = %d, %v; want 202", status, err)
	}
	waitUntil(t, "turn1 notified and workspace unlocked", func() bool {
		return env.notifyCount() == 1 && scIdle(rs.sc)
	})
	if rs.leases.Active() != 1 {
		t.Fatalf("turn1 grace lease should be active: %d", rs.leases.Active())
	}

	// 2. Start Turn 2 immediately while Turn 1 awaits acknowledgement.
	t2 := sampleDispatch("turn-seq-2", "CODE", env.clock.Now().Add(20*time.Minute))
	if status, _, err := rs.httpDo(t, http.MethodPost, turnsPath, mustJSON(t, t2)); err != nil || status != http.StatusAccepted {
		t.Fatalf("POST turn2 = %d, %v; want 202", status, err)
	}
	env.waitForAgent(t2.TurnID)
	if rs.leases.Active() != 2 {
		t.Fatalf("expected overlapping leases (turn1 grace + turn2 active), got %d", rs.leases.Active())
	}

	// 3. Delayed DELETE for Turn 1 arrives over HTTP while Turn 2 is running.
	if status, _, err := rs.httpDo(t, http.MethodDelete, turnsPath+"/"+t1.TurnID, ""); err != nil || status != http.StatusNoContent {
		t.Fatalf("delayed DELETE turn1 = %d, %v; want 204", status, err)
	}

	// Turn 1 is acknowledged (410), while Turn 2's files and lease are completely untouched!
	if status, _, err := rs.httpDo(t, http.MethodGet, turnsPath+"/"+t1.TurnID+"/result", ""); err != nil || status != http.StatusGone {
		t.Fatalf("GET turn1 after DELETE = %d, %v; want 410", status, err)
	}
	if rs.leases.Active() != 1 || rs.leases.Renewing() != 1 {
		t.Fatalf("delayed DELETE harmed turn2 lease: active=%d renewing=%d", rs.leases.Active(), rs.leases.Renewing())
	}
	for _, f := range []string{dispatchFileName, progressFileName} {
		if _, err := os.Stat(filepath.Join(env.workspace, ".turns", t2.TurnID, f)); err != nil {
			t.Fatalf("delayed DELETE removed turn2/%s: %v", f, err)
		}
	}

	// Prove Turn 2's lease continues renewing normally.
	callsBefore := len(env.leaseRunner.snapshotCalls())
	env.clock.Advance(3 * time.Minute)
	waitUntil(t, "turn2 lease renewed", func() bool {
		return len(env.leaseRunner.snapshotCalls()) > callsBefore
	})

	// 4. Finish Turn 2, fetch its result, and acknowledge it -> final lease releases.
	close(gate2)
	waitUntil(t, "turn2 notified", func() bool { return env.notifyCount() == 2 })

	status, body2, err := rs.httpDo(t, http.MethodGet, turnsPath+"/"+t2.TurnID+"/result", "")
	if err != nil || status != http.StatusOK {
		t.Fatalf("GET turn2 result = %d, %v; want 200", status, err)
	}
	var res2 turnResult
	if err := json.Unmarshal([]byte(body2), &res2); err != nil || res2.TurnID != t2.TurnID || res2.Status != resultStatusCompleted {
		t.Fatalf("unexpected turn2 result: %s", body2)
	}
	if status, _, err := rs.httpDo(t, http.MethodDelete, turnsPath+"/"+t2.TurnID, ""); err != nil || status != http.StatusNoContent {
		t.Fatalf("DELETE turn2 = %d, %v; want 204", status, err)
	}
	if rs.leases.Active() != 0 {
		t.Fatalf("lease leaked after turn2 acknowledgement: %d", rs.leases.Active())
	}
}
