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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dkh/mylca/internal/connectors"
	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/lease"
)

func getResult(t *testing.T, handler http.Handler, turnID string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, turnsPath+"/"+turnID+"/result", nil))
	return rec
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
