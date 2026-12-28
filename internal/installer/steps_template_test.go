package installer

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	spritesdk "github.com/superfly/sprites-go/v2"
)

func TestWorkerTemplateEnvContainsNoSecrets(t *testing.T) {
	cfg, errs := ValidateInstallConfig(sampleValidInstallConfig())
	if len(errs) != 0 {
		t.Fatalf("ValidateInstallConfig: %v", errs)
	}
	env := WorkerTemplateEnv(cfg, "conn_api", "conn_git")
	if env["GITHUB_API_CONNECTOR_ID"] != "conn_api" || env["GITHUB_GIT_CONNECTOR_ID"] != "conn_git" {
		t.Fatalf("missing connector IDs in worker env: %+v", env)
	}
	raw, _ := json.Marshal(env)
	for _, secret := range cfg.Secrets() {
		if strings.Contains(string(raw), secret) {
			t.Fatalf("WorkerTemplateEnv leaked secret %q", secret)
		}
	}
}

func TestProvisionTemplateStepHappyPathAndFailedAuditAbortsCheckpoint(t *testing.T) {
	runCase := func(t *testing.T, failAudit bool) (RunSnapshot, bool, bool, map[string]any) {
		t.Helper()
		var mu sync.Mutex
		var createdPayload map[string]any
		var sidecarEnv map[string]any
		var checkpointCalled, stopCalled bool

		spritesServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			defer mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/v1/sprites/worker-template":
				w.WriteHeader(http.StatusNotFound)
			case r.Method == http.MethodPost && r.URL.Path == "/v1/sprites":
				_ = json.NewDecoder(r.Body).Decode(&createdPayload)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"id":      "sp_tmpl",
					"name":    "worker-template",
					"backend": "sprites_2",
				})
			case r.Method == http.MethodPost && r.URL.Path == "/v1/sprites/worker-template/policy/network":
				_ = json.NewEncoder(w).Encode(map[string]any{"rules": []any{}})
			case r.Method == http.MethodPut && r.URL.Path == "/v1/sprites/worker-template/fs/write":
				_ = json.NewEncoder(w).Encode(map[string]any{"path": r.URL.Query().Get("path"), "size": 10})
			case r.Method == http.MethodPut && r.URL.Path == "/v1/sprites/worker-template/services/sidecar":
				var svc map[string]any
				_ = json.NewDecoder(r.Body).Decode(&svc)
				if proc, ok := svc["process"].(map[string]any); ok {
					if env, ok := proc["env"].(map[string]any); ok {
						sidecarEnv = env
					}
				}
				w.Header().Set("Content-Type", "application/x-ndjson")
				_, _ = w.Write([]byte(`{"type":"complete"}` + "\n"))
			case r.Method == http.MethodPost && r.URL.Path == "/v1/sprites/worker-template/checkpoint":
				checkpointCalled = true
				w.Header().Set("Content-Type", "application/x-ndjson")
				_, _ = w.Write([]byte(`{"type":"info","data":"creating checkpoint"}` + "\n"))
				_, _ = w.Write([]byte(`{"type":"info","data":"ID: v1-ckpt-42"}` + "\n"))
			case r.Method == http.MethodPost && r.URL.Path == "/v1/sprites/worker-template/stop":
				stopCalled = true
				w.Header().Set("Content-Type", "application/x-ndjson")
				_, _ = w.Write([]byte(`{"type":"stopped"}` + "\n"))
			default:
				http.NotFound(w, r)
			}
		}))
		defer spritesServer.Close()

		flyClient, err := NewFlyClient(FlyClientOptions{
			Token:          "fm2_tmpl_token",
			SpritesBaseURL: spritesServer.URL,
		})
		if err != nil {
			t.Fatalf("NewFlyClient: %v", err)
		}
		cfg, errs := ValidateInstallConfig(sampleValidInstallConfig())
		if len(errs) != 0 {
			t.Fatalf("ValidateInstallConfig: %v", errs)
		}
		cfg.Raw.PromptsDir = "" // avoid disk dependency in unit test

		fakeExec := func(_ context.Context, _ *spritesdk.Client, _ string, script string, logLine func(string)) error {
			if failAudit && strings.Contains(script, "pre-checkpoint secret") {
				logLine("AUDIT FAILED: secret found")
				return errors.New("exit status 1")
			}
			logLine("exec ok")
			return nil
		}

		eng := NewEngine(&Lifecycle{}, func(ValidatedConfig) []StepSpec {
			return []StepSpec{
				{
					ID:    "provision-connectors",
					Title: "Stub connectors",
					Run: func(_ context.Context, rs *RunState) error {
						rs.UpdateArtifacts(func(a *RunArtifacts) {
							a.GitHubAPIConnectorID = "conn_api"
							a.GitHubGitConnectorID = "conn_git"
						})
						return nil
					},
				},
				provisionTemplateStep(fakeExec),
			}
		})

		snap, err := eng.Start(cfg, flyClient, "fm2_tmpl_token")
		if err != nil {
			t.Fatalf("Start: %v", err)
		}
		done := waitForRunDone(t, eng, snap.ID)
		return done, checkpointCalled, stopCalled, sidecarEnv
	}

	t.Run("creates sprites_2 template, sets non-secret env, checkpoints and stops", func(t *testing.T) {
		done, ckptCalled, stopCalled, sidecarEnv := runCase(t, false)
		if done.Status != RunSucceeded {
			t.Fatalf("run failed: %s", done.Error)
		}
		if !ckptCalled || !stopCalled {
			t.Fatalf("expected checkpoint and stop to run: ckpt=%v stop=%v", ckptCalled, stopCalled)
		}
		if done.Artifacts.CheckpointID != "v1-ckpt-42" {
			t.Fatalf("CheckpointID = %q, want v1-ckpt-42", done.Artifacts.CheckpointID)
		}
		if sidecarEnv["GITHUB_API_CONNECTOR_ID"] != "conn_api" || sidecarEnv["GITHUB_GIT_CONNECTOR_ID"] != "conn_git" {
			t.Fatalf("unexpected sidecar env: %+v", sidecarEnv)
		}
	})

	t.Run("aborts before checkpoint when pre-checkpoint audit fails", func(t *testing.T) {
		done, ckptCalled, stopCalled, _ := runCase(t, true)
		if done.Status != RunFailed {
			t.Fatalf("expected run failure on failed audit, got %s", done.Status)
		}
		if ckptCalled || stopCalled {
			t.Fatalf("checkpoint/stop must not run after failed audit: ckpt=%v stop=%v", ckptCalled, stopCalled)
		}
		if done.Artifacts.CheckpointID != "" {
			t.Fatalf("expected empty CheckpointID on failed audit, got %q", done.Artifacts.CheckpointID)
		}
	})
}
