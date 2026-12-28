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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dkh/mylca/internal/connectors"
	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/lease"
)

const validSHA = "0123456789abcdef0123456789abcdef01234567"

func getResult(t *testing.T, handler http.Handler, turnID string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, turnsPath+"/"+turnID+"/result", nil))
	return rec
}

func TestValidateModeSpecificResults(t *testing.T) {
	deadline := fixedTestNow.Add(20 * time.Minute)
	codeTurn := sampleDispatch("turn-code", "CODE", deadline)
	reviewTurn := sampleDispatch("turn-review", "REVIEW", deadline)
	replyTurn := sampleDispatch("turn-reply", "REPLY", deadline)
	noticeTurn := sampleDispatch("turn-notice", "NOTICE", deadline)

	validCases := []struct {
		name string
		turn dispatch
		raw  string
	}{
		{
			name: "CODE PUSHED with model and CI repair",
			turn: codeTurn,
			raw:  fmt.Sprintf(`{"turn_id":"turn-code","mode":"CODE","status":"COMPLETED","outcome":"PUSHED","pr_number":7,"pushed_sha":%q,"selected_model":"gpt-4.1-mini","ci_repair_ran":true}`, validSHA),
		},
		{
			name: "CODE NO_CHANGES without push",
			turn: codeTurn,
			raw:  `{"turn_id":"turn-code","mode":"CODE","status":"COMPLETED","outcome":"NO_CHANGES","pr_number":7,"comment_id":101,"reason":"already satisfied"}`,
		},
		{
			name: "CODE BLOCKED without push and with CI repair",
			turn: codeTurn,
			raw:  `{"turn_id":"turn-code","mode":"CODE","status":"COMPLETED","outcome":"BLOCKED","pr_number":7,"ci_repair_ran":true,"reason":"push rejected as oversized"}`,
		},
		{
			name: "CODE explicit FAILED with CI repair",
			turn: codeTurn,
			raw:  `{"turn_id":"turn-code","mode":"CODE","status":"FAILED","ci_repair_ran":true,"error":"verification failed"}`,
		},
		{
			name: "REVIEW COMMENT",
			turn: reviewTurn,
			raw:  `{"turn_id":"turn-review","mode":"REVIEW","status":"COMPLETED","outcome":"COMMENT","pr_number":7,"review_id":88}`,
		},
		{
			name: "REVIEW REQUEST_CHANGES",
			turn: reviewTurn,
			raw:  `{"turn_id":"turn-review","mode":"REVIEW","status":"COMPLETED","outcome":"REQUEST_CHANGES","pr_number":7,"review_id":89}`,
		},
		{
			name: "REVIEW SKIPPED",
			turn: reviewTurn,
			raw:  `{"turn_id":"turn-review","mode":"REVIEW","status":"COMPLETED","outcome":"SKIPPED","pr_number":7,"reason":"review request withdrawn"}`,
		},
		{
			name: "REPLY REPLIED with model selection",
			turn: replyTurn,
			raw:  `{"turn_id":"turn-reply","mode":"REPLY","status":"COMPLETED","outcome":"REPLIED","pr_number":7,"comment_id":55,"selected_model":"gemini-flash-lite"}`,
		},
		{
			name: "NOTICE NOTIFIED",
			turn: noticeTurn,
			raw:  `{"turn_id":"turn-notice","mode":"NOTICE","status":"COMPLETED","outcome":"NOTIFIED","pr_number":7,"comment_id":99}`,
		},
		{
			name: "NOTICE explicit TIMED_OUT",
			turn: noticeTurn,
			raw:  `{"turn_id":"turn-notice","mode":"NOTICE","status":"TIMED_OUT","error":"turn deadline exceeded"}`,
		},
	}

	for _, tc := range validCases {
		t.Run("valid/"+tc.name, func(t *testing.T) {
			got, err := validateAndMarshalResult(tc.turn, []byte(tc.raw))
			if err != nil {
				t.Fatalf("expected valid result, got error: %v", err)
			}
			if !json.Valid(got) {
				t.Fatalf("invalid marshaled JSON: %s", got)
			}
		})
	}

	invalidCases := []struct {
		name string
		turn dispatch
		raw  string
	}{
		{"mismatched turn_id", codeTurn, `{"turn_id":"other","mode":"CODE","status":"COMPLETED","outcome":"NO_CHANGES"}`},
		{"mismatched mode", codeTurn, `{"turn_id":"turn-code","mode":"REVIEW","status":"COMPLETED","outcome":"COMMENT","pr_number":7}`},
		{"unknown tool_output field", codeTurn, `{"turn_id":"turn-code","mode":"CODE","status":"COMPLETED","outcome":"NO_CHANGES","tool_output":"raw logs"}`},
		{"unknown conversation history field", codeTurn, `{"turn_id":"turn-code","mode":"CODE","status":"COMPLETED","outcome":"NO_CHANGES","conversation":[{"role":"user"}]}`},
		{"unknown credential field", codeTurn, `{"turn_id":"turn-code","mode":"CODE","status":"COMPLETED","outcome":"NO_CHANGES","token":"ghp_12345678901234567890"}`},
		{"trailing JSON", codeTurn, `{"turn_id":"turn-code","mode":"CODE","status":"COMPLETED","outcome":"NO_CHANGES"}{"extra":1}`},
		{"oversized payload", codeTurn, `{"turn_id":"turn-code","mode":"CODE","status":"FAILED","error":"` + strings.Repeat("x", maxResultBytes) + `"}`},
		{"credential in error", codeTurn, `{"turn_id":"turn-code","mode":"CODE","status":"FAILED","error":"failed with ghp_secretToken1234567890"}`},
		{"bearer token in reason", codeTurn, `{"turn_id":"turn-code","mode":"CODE","status":"COMPLETED","outcome":"BLOCKED","reason":"Bearer secret_token_value_12345"}`},
		{"multiline error", codeTurn, `{"turn_id":"turn-code","mode":"CODE","status":"FAILED","error":"line1\nline2"}`},
		{"CODE PUSHED missing PR", codeTurn, fmt.Sprintf(`{"turn_id":"turn-code","mode":"CODE","status":"COMPLETED","outcome":"PUSHED","pushed_sha":%q}`, validSHA)},
		{"CODE PUSHED short SHA", codeTurn, `{"turn_id":"turn-code","mode":"CODE","status":"COMPLETED","outcome":"PUSHED","pr_number":7,"pushed_sha":"deadbeef"}`},
		{"CODE PUSHED uppercase SHA", codeTurn, fmt.Sprintf(`{"turn_id":"turn-code","mode":"CODE","status":"COMPLETED","outcome":"PUSHED","pr_number":7,"pushed_sha":%q}`, strings.ToUpper(validSHA))},
		{"CODE NO_CHANGES invented push", codeTurn, fmt.Sprintf(`{"turn_id":"turn-code","mode":"CODE","status":"COMPLETED","outcome":"NO_CHANGES","pr_number":7,"pushed_sha":%q}`, validSHA)},
		{"CODE BLOCKED invented push", codeTurn, fmt.Sprintf(`{"turn_id":"turn-code","mode":"CODE","status":"COMPLETED","outcome":"BLOCKED","pr_number":7,"pushed_sha":%q,"reason":"blocked"}`, validSHA)},
		{"CODE BLOCKED missing reason", codeTurn, `{"turn_id":"turn-code","mode":"CODE","status":"COMPLETED","outcome":"BLOCKED","pr_number":7}`},
		{"CODE invalid outcome", codeTurn, `{"turn_id":"turn-code","mode":"CODE","status":"COMPLETED","outcome":"COMMENT","pr_number":7}`},
		{"REVIEW APPROVE forbidden", reviewTurn, `{"turn_id":"turn-review","mode":"REVIEW","status":"COMPLETED","outcome":"APPROVE","pr_number":7}`},
		{"REVIEW pushed_sha forbidden", reviewTurn, fmt.Sprintf(`{"turn_id":"turn-review","mode":"REVIEW","status":"COMPLETED","outcome":"COMMENT","pr_number":7,"pushed_sha":%q}`, validSHA)},
		{"REVIEW ci_repair_ran forbidden", reviewTurn, `{"turn_id":"turn-review","mode":"REVIEW","status":"COMPLETED","outcome":"COMMENT","pr_number":7,"ci_repair_ran":true}`},
		{"REVIEW missing PR", reviewTurn, `{"turn_id":"turn-review","mode":"REVIEW","status":"COMPLETED","outcome":"COMMENT"}`},
		{"REPLY pushed_sha forbidden", replyTurn, fmt.Sprintf(`{"turn_id":"turn-reply","mode":"REPLY","status":"COMPLETED","outcome":"REPLIED","pr_number":7,"pushed_sha":%q}`, validSHA)},
		{"REPLY review_id forbidden", replyTurn, `{"turn_id":"turn-reply","mode":"REPLY","status":"COMPLETED","outcome":"REPLIED","pr_number":7,"review_id":4}`},
		{"NOTICE selected_model forbidden", noticeTurn, `{"turn_id":"turn-notice","mode":"NOTICE","status":"COMPLETED","outcome":"NOTIFIED","pr_number":7,"selected_model":"gpt-4.1-mini"}`},
		{"NOTICE ci_repair_ran forbidden", noticeTurn, `{"turn_id":"turn-notice","mode":"NOTICE","status":"COMPLETED","outcome":"NOTIFIED","pr_number":7,"ci_repair_ran":true}`},
		{"COMPLETED with error", codeTurn, `{"turn_id":"turn-code","mode":"CODE","status":"COMPLETED","outcome":"NO_CHANGES","error":"oops"}`},
		{"FAILED without error", codeTurn, `{"turn_id":"turn-code","mode":"CODE","status":"FAILED"}`},
		{"FAILED with outcome", codeTurn, `{"turn_id":"turn-code","mode":"CODE","status":"FAILED","outcome":"BLOCKED","error":"failed"}`},
		{"unknown status", codeTurn, `{"turn_id":"turn-code","mode":"CODE","status":"PENDING"}`},
	}

	for _, tc := range invalidCases {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			if got, err := validateAndMarshalResult(tc.turn, []byte(tc.raw)); err == nil {
				t.Fatalf("expected error for %s, got valid JSON: %s", tc.name, got)
			}
		})
	}
}

func TestInvalidPublisherOutcomeRecordsExplicitFailureAndDoesNotRetryPublish(t *testing.T) {
	workspace := t.TempDir()
	agent := &fakeAgent{}
	pub := &fakePublisher{
		publishFn: func(_ context.Context, turn dispatch, _ *github.WorkerAccess, _ turnProgress) (json.RawMessage, error) {
			// Invalid CODE result: NO_CHANGES with an invented pushed_sha + disallowed tool_output.
			return json.RawMessage(fmt.Sprintf(
				`{"turn_id":%q,"mode":"CODE","status":"COMPLETED","outcome":"NO_CHANGES","pushed_sha":%q,"tool_output":"secret"}`,
				turn.TurnID, validSHA,
			)), nil
		},
	}
	del := newFakeDeliverer()
	sc := newRecoverySidecar(t, workspace, newFakeGateway(t), nil, nil, agent, pub, del, nil)

	turn := sampleDispatch("turn-invalid-pub", "CODE", fixedTestNow.Add(20*time.Minute))
	if rec := postTurn(t, sc.Handler(), mustJSON(t, turn)); rec.Code != http.StatusAccepted {
		t.Fatalf("POST = %d, want 202", rec.Code)
	}
	if got := del.wait(t); got != turn.TurnID {
		t.Fatalf("delivered = %q, want %q", got, turn.TurnID)
	}
	sc.Shutdown()

	if _, pubCalls := pub.counts(); pubCalls != 1 {
		t.Fatalf("invalid outcome retried Publish: %d calls, want 1", pubCalls)
	}

	// GET /result returns 200 OK with an explicit validated FAILED result, not corrupt JSON.
	rec := getResult(t, sc.Handler(), turn.TurnID)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /result = %d, want 200", rec.Code)
	}
	var res turnResult
	if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil {
		t.Fatalf("invalid JSON from GET /result: %v", err)
	}
	if res.Status != resultStatusFailed || res.Error == "" || res.PushedSHA != "" {
		t.Fatalf("unexpected failure result: %+v", res)
	}
	if strings.Contains(rec.Body.String(), "tool_output") || strings.Contains(rec.Body.String(), "secret") {
		t.Fatalf("disallowed field leaked into result.json: %s", rec.Body.String())
	}
}

func TestGetResultPendingCompletedFailureRepeatedReadsAndAck(t *testing.T) {
	workspace := t.TempDir()
	fg := newFakeGateway(t)

	waitEntered := make(chan struct{}, 1)
	releaseRun := make(chan struct{})
	agent := &fakeAgent{
		waitFn: func(ctx context.Context, _ dispatch, _ turnProgress) (json.RawMessage, error) {
			select {
			case waitEntered <- struct{}{}:
			default:
			}
			select {
			case <-releaseRun:
				return json.RawMessage(`{"ok":true}`), nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		},
	}
	pub := &fakePublisher{
		publishFn: func(_ context.Context, turn dispatch, _ *github.WorkerAccess, _ turnProgress) (json.RawMessage, error) {
			return json.RawMessage(fmt.Sprintf(
				`{"turn_id":%q,"mode":"CODE","status":"COMPLETED","outcome":"PUSHED","pr_number":14,"pushed_sha":%q,"selected_model":"gpt-4.1-mini","ci_repair_ran":true}`,
				turn.TurnID, validSHA,
			)), nil
		},
	}
	del := newFakeDeliverer()
	sc := newRecoverySidecar(t, workspace, fg, nil, nil, agent, pub, del, nil)
	handler := sc.Handler()

	// Unknown turn -> 404 Not Found.
	if rec := getResult(t, handler, "turn-unknown"); rec.Code != http.StatusNotFound {
		t.Fatalf("unknown GET /result = %d, want 404", rec.Code)
	}

	// Start a turn; while running, GET /result returns 202 Accepted (pending).
	turn := sampleDispatch("turn-get-result", "CODE", fixedTestNow.Add(20*time.Minute))
	if rec := postTurn(t, handler, mustJSON(t, turn)); rec.Code != http.StatusAccepted {
		t.Fatalf("POST = %d, want 202", rec.Code)
	}
	<-waitEntered

	if rec := getResult(t, handler, turn.TurnID); rec.Code != http.StatusAccepted {
		t.Fatalf("pending GET /result = %d, want 202", rec.Code)
	}

	// Finish execution and confirm repeated GETs return the exact same 200 OK result,
	// even during a Connector outage and across a sidecar restart.
	close(releaseRun)
	del.wait(t)
	sc.Shutdown()

	fg.mu.Lock()
	fg.listErr = errors.New("connector outage")
	fg.mu.Unlock()
	fg.resetCalls()

	sc2 := newRecoverySidecar(t, workspace, fg, nil, nil, &fakeAgent{}, &fakePublisher{}, newFakeDeliverer(), nil)
	if err := sc2.Recover(t.Context()); err != nil {
		t.Fatal(err)
	}
	var firstBody string
	for i := range 3 {
		rec := getResult(t, sc2.Handler(), turn.TurnID)
		if rec.Code != http.StatusOK {
			t.Fatalf("read %d GET /result = %d, want 200", i, rec.Code)
		}
		if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
			t.Fatalf("Content-Type = %q, want application/json", ct)
		}
		if i == 0 {
			firstBody = rec.Body.String()
		} else if rec.Body.String() != firstBody {
			t.Fatalf("read %d body changed: %q vs %q", i, rec.Body.String(), firstBody)
		}
	}
	if len(fg.snapshotCalls()) != 0 {
		t.Fatalf("GET /result contacted gateway: %v", fg.snapshotCalls())
	}

	var res turnResult
	if err := json.Unmarshal([]byte(firstBody), &res); err != nil {
		t.Fatal(err)
	}
	if res.Status != resultStatusCompleted || res.Outcome != "PUSHED" ||
		res.PRNumber != 14 || res.PushedSHA != validSHA ||
		res.SelectedModel != "gpt-4.1-mini" || !res.CIRepairRan {
		t.Fatalf("unexpected retrieved result: %+v", res)
	}

	// Once acknowledged (ack.json), GET /result returns 410 Gone.
	ackPath := filepath.Join(workspace, ".turns", turn.TurnID, ackFileName)
	if err := writeFileAtomic(ackPath, []byte(`{"turn_id":"turn-get-result","acknowledged_at":"2026-12-28T18:05:00Z"}`)); err != nil {
		t.Fatal(err)
	}
	if rec := getResult(t, sc2.Handler(), turn.TurnID); rec.Code != http.StatusGone {
		t.Fatalf("acked GET /result = %d, want 410", rec.Code)
	}
}

func TestInterruptedWriteRestartBetweenOutcomeAndPublicationAndConcurrentReaders(t *testing.T) {
	t.Run("interrupted temp write and restart between outcome.json and result.json", func(t *testing.T) {
		workspace := t.TempDir()
		turn := sampleDispatch("turn-interrupted-write", "CODE", fixedTestNow.Add(15*time.Minute))
		outcome := `{"turn_id":"turn-interrupted-write","mode":"CODE","status":"COMPLETED","outcome":"NO_CHANGES","pr_number":7}`
		dir := seedTurnOnDisk(t, workspace, turn, &turnProgress{Phase: phaseOutcomeStored}, outcome)

		// Simulate an interrupted atomic write that left a partial .tmp-* file before crash.
		tmpPartial := filepath.Join(dir, ".tmp-interrupted-12345")
		if err := os.WriteFile(tmpPartial, []byte(`{"turn_id":"turn-interrupted-write","mode":"CO`), 0o644); err != nil {
			t.Fatal(err)
		}

		// Before recovery publishes result.json, GET /result MUST report pending (202),
		// never exposing the partial temp file.
		scBefore := newRecoverySidecar(t, workspace, newFakeGateway(t), nil, nil, &fakeAgent{}, &fakePublisher{}, newFakeDeliverer(), nil)
		if rec := getResult(t, scBefore.Handler(), turn.TurnID); rec.Code != http.StatusAccepted {
			t.Fatalf("GET /result before publication = %d (%q), want 202", rec.Code, rec.Body.String())
		}
		scBefore.Shutdown()

		// Restart and run Recover: cleans up partial .tmp-*, atomically publishes result.json,
		// and delivers without rerunning agent or publisher.
		agent := &fakeAgent{}
		pub := &fakePublisher{}
		del := newFakeDeliverer()
		scAfter := newRecoverySidecar(t, workspace, newFakeGateway(t), nil, nil, agent, pub, del, nil)
		if err := scAfter.Recover(t.Context()); err != nil {
			t.Fatal(err)
		}
		if got := del.wait(t); got != turn.TurnID {
			t.Fatalf("delivered = %q, want %q", got, turn.TurnID)
		}
		scAfter.Shutdown()

		if _, err := os.Stat(tmpPartial); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("orphaned temp file not cleaned up: %v", err)
		}
		if inspect, submit, wait := agent.counts(); inspect != 0 || submit != 0 || wait != 0 {
			t.Fatalf("agent ran after outcome persistence: %d/%d/%d", inspect, submit, wait)
		}
		if recCalls, pubCalls := pub.counts(); recCalls != 0 || pubCalls != 0 {
			t.Fatalf("publisher ran after outcome persistence: %d/%d", recCalls, pubCalls)
		}

		rec := getResult(t, scAfter.Handler(), turn.TurnID)
		if rec.Code != http.StatusOK || rec.Body.String() != outcome {
			t.Fatalf("GET /result after recovery = %d (%q), want 200 %q", rec.Code, rec.Body.String(), outcome)
		}
	})

	t.Run("concurrent readers never observe partial JSON during publication", func(t *testing.T) {
		workspace := t.TempDir()
		turn := sampleDispatch("turn-concurrent-read", "REPLY", fixedTestNow.Add(15*time.Minute))
		expected := `{"turn_id":"turn-concurrent-read","mode":"REPLY","status":"COMPLETED","outcome":"REPLIED","pr_number":7,"comment_id":42}`

		releasePublish := make(chan struct{})
		agent := &fakeAgent{}
		pub := &fakePublisher{
			publishFn: func(context.Context, dispatch, *github.WorkerAccess, turnProgress) (json.RawMessage, error) {
				<-releasePublish
				return json.RawMessage(expected), nil
			},
		}
		del := newFakeDeliverer()
		sc := newRecoverySidecar(t, workspace, newFakeGateway(t), nil, nil, agent, pub, del, nil)
		handler := sc.Handler()

		if rec := postTurn(t, handler, mustJSON(t, turn)); rec.Code != http.StatusAccepted {
			t.Fatalf("POST = %d, want 202", rec.Code)
		}

		var stopReaders atomic.Bool
		var sawPending, sawCompleted atomic.Int64
		var wg sync.WaitGroup
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for !stopReaders.Load() {
					rec := getResult(t, handler, turn.TurnID)
					switch rec.Code {
					case http.StatusAccepted:
						sawPending.Add(1)
					case http.StatusOK:
						if !json.Valid(rec.Body.Bytes()) || rec.Body.String() != expected {
							t.Errorf("observed partial or mismatched JSON: %q", rec.Body.String())
							return
						}
						sawCompleted.Add(1)
					default:
						t.Errorf("unexpected status during publication: %d (%q)", rec.Code, rec.Body.String())
						return
					}
				}
			}()
		}

		// Let readers observe pending state, then release publication.
		waitUntil(t, "readers observed pending", func() bool { return sawPending.Load() > 0 })
		close(releasePublish)
		del.wait(t)
		waitUntil(t, "readers observed completed result", func() bool { return sawCompleted.Load() > 0 })
		stopReaders.Store(true)
		wg.Wait()
	})

	t.Run("uncertain termination keeps GET /result pending while confirmed failure returns 200", func(t *testing.T) {
		workspace := t.TempDir()
		clock := newSidecarFakeClock(fixedTestNow)
		lr := &noopLeaseRunner{}

		waitEntered := make(chan struct{}, 1)
		agent := &fakeAgent{
			submitFn: func(context.Context, dispatch, turnProgress) (PromptInspection, error) {
				return PromptInspection{Status: PromptRunning, ConversationID: "conv-res", RunID: "run-res"}, nil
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
		ohServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			fmt.Fprint(w, `{"paused":true}`)
		}))
		defer ohServer.Close()

		procs := &fakeProcessManager{exited: false}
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

		turn := sampleDispatch("turn-uncertain-res", "CODE", fixedTestNow.Add(20*time.Minute))
		if rec := postTurn(t, sc.Handler(), mustJSON(t, turn)); rec.Code != http.StatusAccepted {
			t.Fatalf("POST = %d, want 202", rec.Code)
		}
		<-waitEntered

		if rec := postCancel(t, sc.Handler(), turn.TurnID); rec.Code != http.StatusAccepted {
			t.Fatalf("cancel = %d, want 202", rec.Code)
		}
		waitUntil(t, "uncertain termination", func() bool {
			sc.mu.Lock()
			defer sc.mu.Unlock()
			return sc.active != nil && sc.active.uncertain
		})

		// Uncertain termination -> pending (202), NOT a completed failure!
		if rec := getResult(t, sc.Handler(), turn.TurnID); rec.Code != http.StatusAccepted {
			t.Fatalf("GET /result while uncertain = %d, want 202", rec.Code)
		}

		// Once tool exits and termination confirms -> 200 OK with CANCELLED failure JSON!
		procs.setExited(true)
		if rec := postCancel(t, sc.Handler(), turn.TurnID); rec.Code != http.StatusAccepted {
			t.Fatalf("retry cancel = %d, want 202", rec.Code)
		}
		del.wait(t)
		waitUntil(t, "idle after cancel", func() bool { return scIdle(sc) })

		rec := getResult(t, sc.Handler(), turn.TurnID)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /result after confirmed cancel = %d, want 200", rec.Code)
		}
		var res turnResult
		if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil || res.Status != resultStatusCancelled || res.Error == "" {
			t.Fatalf("unexpected cancelled result: %s, %v", rec.Body.String(), err)
		}
	})
}
