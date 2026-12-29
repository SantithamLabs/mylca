package installer

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func waitForRunDone(t *testing.T, eng *Engine, runID string) RunSnapshot {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		snap, ok := eng.Get(runID)
		if ok && (snap.Status == RunSucceeded || snap.Status == RunFailed || snap.Status == RunCanceled) {
			return snap
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for run %s to finish", runID)
	return RunSnapshot{}
}

func TestEngineStepOrderingDependencyGatingRetryAndRedaction(t *testing.T) {
	var step1Calls atomic.Int32
	var step2Calls atomic.Int32
	var step3Calls atomic.Int32

	cfg, errs := ValidateInstallConfig(sampleValidInstallConfig())
	if len(errs) != 0 {
		t.Fatalf("ValidateInstallConfig: %v", errs)
	}

	eng := NewEngine(&Lifecycle{}, func(ValidatedConfig) []StepSpec {
		// Deliberately register out of topological order to verify DAG sorting.
		return []StepSpec{
			{
				ID:        "step-3",
				Title:     "Step 3",
				DependsOn: []string{"step-2"},
				Run: func(_ context.Context, rs *RunState) error {
					step3Calls.Add(1)
					rs.Logf("step 3 done")
					return nil
				},
			},
			{
				ID:    "step-1",
				Title: "Step 1",
				Run: func(_ context.Context, rs *RunState) error {
					step1Calls.Add(1)
					basic := base64.StdEncoding.EncodeToString([]byte(rs.Config.Raw.GitHubBotLogin + ":" + rs.Config.Raw.GitHubPAT))
					rs.Logf("using pat=%s basic=%s webhook=%s", rs.Config.Raw.GitHubPAT, basic, rs.Config.Raw.GitHubWebhookSecret)
					return nil
				},
			},
			{
				ID:        "step-2",
				Title:     "Step 2",
				DependsOn: []string{"step-1"},
				Run: func(_ context.Context, rs *RunState) error {
					if step2Calls.Add(1) == 1 {
						return errors.New("transient failure with key sk-secret-openai-key")
					}
					rs.Logf("step 2 succeeded on retry")
					return nil
				},
			},
		}
	})

	snap, err := eng.Start(cfg, nil, "fm2_extra_fly_secret")
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	done1 := waitForRunDone(t, eng, snap.ID)
	if done1.Status != RunFailed {
		t.Fatalf("first run status = %s, want failed", done1.Status)
	}
	if done1.Steps[0].ID != "step-1" || done1.Steps[1].ID != "step-2" || done1.Steps[2].ID != "step-3" {
		t.Fatalf("unexpected step order: %v, %v, %v", done1.Steps[0].ID, done1.Steps[1].ID, done1.Steps[2].ID)
	}
	if done1.Steps[0].Status != StepSucceeded || done1.Steps[1].Status != StepFailed || done1.Steps[2].Status != StepSkipped {
		t.Fatalf("unexpected step statuses: %s, %s, %s", done1.Steps[0].Status, done1.Steps[1].Status, done1.Steps[2].Status)
	}

	// Verify secret redaction in logs and error strings.
	rawJSON, _ := json.Marshal(done1)
	raw := string(rawJSON)
	basic := base64.StdEncoding.EncodeToString([]byte(cfg.Raw.GitHubBotLogin + ":" + cfg.Raw.GitHubPAT))
	for _, secret := range []string{
		cfg.Raw.GitHubPAT,
		basic,
		cfg.Raw.GitHubWebhookSecret,
		"sk-secret-openai-key",
		"fm2_extra_fly_secret",
	} {
		if strings.Contains(raw, secret) {
			t.Fatalf("run snapshot leaked secret %q", secret)
		}
	}
	if !strings.Contains(done1.Steps[1].Error, "[REDACTED]") {
		t.Errorf("expected redacted marker in step-2 error, got %q", done1.Steps[1].Error)
	}

	// Retry from failed step: step-1 must NOT re-run; step-2 and step-3 should succeed.
	if _, err := eng.Retry(snap.ID); err != nil {
		t.Fatalf("Retry: %v", err)
	}
	done2 := waitForRunDone(t, eng, snap.ID)
	if done2.Status != RunSucceeded || done2.ProgressPercent != 100 {
		t.Fatalf("retry status = %s (%d%%), want succeeded (100%%)", done2.Status, done2.ProgressPercent)
	}
	if step1Calls.Load() != 1 || step2Calls.Load() != 2 || step3Calls.Load() != 1 {
		t.Fatalf("unexpected call counts: step1=%d step2=%d step3=%d", step1Calls.Load(), step2Calls.Load(), step3Calls.Load())
	}
}

func TestEngineSingleRunConcurrencyAndCancellation(t *testing.T) {
	cfg, errs := ValidateInstallConfig(sampleValidInstallConfig())
	if len(errs) != 0 {
		t.Fatalf("ValidateInstallConfig: %v", errs)
	}

	started := make(chan struct{})
	eng := NewEngine(&Lifecycle{}, func(ValidatedConfig) []StepSpec {
		return []StepSpec{
			{
				ID:    "wait-step",
				Title: "Wait",
				Run: func(ctx context.Context, _ *RunState) error {
					close(started)
					<-ctx.Done()
					return ctx.Err()
				},
			},
		}
	})

	snap, err := eng.Start(cfg, nil)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	<-started

	// Concurrent second run must be rejected with ErrRunActive.
	if _, err := eng.Start(cfg, nil); !errors.Is(err, ErrRunActive) {
		t.Fatalf("second Start err = %v, want ErrRunActive", err)
	}

	if err := eng.Cancel(snap.ID); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	done := waitForRunDone(t, eng, snap.ID)
	if done.Status != RunCanceled {
		t.Fatalf("canceled run status = %s, want canceled", done.Status)
	}
}

func TestSSEStreamAndReconnectSnapshotReplay(t *testing.T) {
	srv, err := NewServer(Options{
		Port:             0,
		CSRFToken:        "csrf-sse",
		GitHubAPIBaseURL: readyGitHub(t).URL,
		CredentialDetector: CredentialDetector{
			LookupEnv: func(k string) (string, bool) {
				if k == "FLY_API_TOKEN" {
					return "fm2_sse_token", true
				}
				return "", false
			},
		},
		StepSpecs: func(ValidatedConfig) []StepSpec {
			return []StepSpec{
				{
					ID:    "only-step",
					Title: "Only Step",
					Run: func(_ context.Context, rs *RunState) error {
						rs.Logf("hello sse")
						return nil
					},
				},
			}
		},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	baseURL, err := srv.Listen()
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve() }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		<-serveDone
	})

	body, _ := json.Marshal(sampleValidInstallConfig())
	req, _ := http.NewRequest(http.MethodPost, baseURL+"/api/runs", strings.NewReader(string(body)))
	req.Header.Set("Origin", baseURL)
	req.Header.Set(csrfHeaderName, "csrf-sse")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /api/runs: %v", err)
	}
	var started RunSnapshot
	_ = json.NewDecoder(resp.Body).Decode(&started)
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST /api/runs status = %d, want 202", resp.StatusCode)
	}

	// Wait for completion, then reconnect to SSE and verify snapshot replay includes logs.
	waitForRunDone(t, srv.engine, started.ID)

	sseResp, err := http.Get(baseURL + "/api/runs/" + started.ID + "/events")
	if err != nil {
		t.Fatalf("GET SSE: %v", err)
	}
	defer sseResp.Body.Close()
	if ct := sseResp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("SSE Content-Type = %q, want text/event-stream", ct)
	}

	scanner := bufio.NewScanner(sseResp.Body)
	var sawSnapshot bool
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "data: ") {
			var ev ProgressEvent
			if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ev); err != nil {
				t.Fatalf("unmarshal SSE data: %v", err)
			}
			if ev.Type == "snapshot" && ev.Snapshot != nil && ev.Snapshot.Status == RunSucceeded {
				if len(ev.Snapshot.Steps) == 1 && len(ev.Snapshot.Steps[0].Logs) == 1 && ev.Snapshot.Steps[0].Logs[0].Message == "hello sse" {
					sawSnapshot = true
				}
			}
		}
	}
	if !sawSnapshot {
		t.Fatalf("did not receive replayed snapshot with logs over SSE")
	}
}

func TestOrderStepsRejectsCyclesAndUnknownDeps(t *testing.T) {
	if _, err := orderSteps([]StepSpec{
		{ID: "a", DependsOn: []string{"b"}},
		{ID: "b", DependsOn: []string{"a"}},
	}); err == nil {
		t.Fatalf("expected cycle error")
	}
	if _, err := orderSteps([]StepSpec{
		{ID: "a", DependsOn: []string{"missing"}},
	}); err == nil {
		t.Fatalf("expected unknown dependency error")
	}
}
