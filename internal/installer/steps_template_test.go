package installer

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	spritesdk "github.com/superfly/sprites-go/v2"
)

func TestBinaryDelivery(t *testing.T) {
	cfg := sampleValidInstallConfig()
	cfg.GlueRouterBinaryPath = t.TempDir()
	cfg.WorkerSidecarBinaryPath = cfg.GlueRouterBinaryPath + "/missing"
	_, errs := ValidateInstallConfig(cfg)
	if errs["glue_router_binary_path"] == "" || errs["worker_sidecar_binary_path"] == "" {
		t.Fatalf("invalid binary overrides accepted: %v", errs)
	}
	for machine, want := range map[string]string{"x86_64": "amd64", "aarch64": "arm64"} {
		run := func(_ context.Context, _ *spritesdk.Client, _, _ string, emit func(string)) error {
			emit(machine)
			return nil
		}
		var got string
		build := func(_ context.Context, name, arch, path string) error {
			got = arch
			return nil // no output: must fail before any upload/checkpoint
		}
		err := uploadBinary(t.Context(), nil, "worker-template", "worker-sidecar", "", run, build)
		if got != want || err == nil || !strings.Contains(err.Error(), "worker-sidecar binary") {
			t.Fatalf("arch=%q, missing output error=%v", got, err)
		}
	}
}

func TestTemplateToolchain(t *testing.T) {
	for _, script := range []string{templateNixInstallScript, templateToolsScript, templateWarmShellScript, templateAuditScript} {
		if out, err := exec.Command("bash", "-n", "-c", script).CombinedOutput(); err != nil {
			t.Fatalf("invalid script: %s", out)
		}
	}
	for _, required := range []string{"devenv", "direnv", "cachix", "git", "python313", "uv", "openhands-agent-server==1.73.1", nixpkgsRev} {
		if !strings.Contains(templateToolsScript, required) {
			t.Errorf("missing %s", required)
		}
	}
	if !strings.Contains(templateWarmShellScript, "devenv shell --") || !strings.Contains(templateAuditScript, "127.0.0.1:8000/ready") {
		t.Fatal("missing shell warm-up or Agent Server readiness gate")
	}
}

func TestWorkerTemplateEnvContainsNoSecrets(t *testing.T) {
	cfg, errs := ValidateInstallConfig(sampleValidInstallConfig())
	if len(errs) != 0 {
		t.Fatalf("ValidateInstallConfig: %v", errs)
	}
	cfg.Raw.OrchestratorSpriteName = "my-router"
	env := WorkerTemplateEnv(cfg, "conn_api", "conn_git")
	if env["CALLBACK_URL"] != "http://callback--my-router.sprite.internal" {
		t.Fatalf("incorrect private callback address: %s", env["CALLBACK_URL"])
	}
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
			case r.Method == http.MethodPut && r.URL.Path == "/v1/sprites/worker-template/services/nix-daemon":
				w.Header().Set("Content-Type", "application/x-ndjson")
				_, _ = w.Write([]byte(`{"type":"complete"}` + "\n"))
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
		cfg.Raw.PromptsDir = "../../deploy/prompts"
		cfg.Raw.WorkerSidecarBinaryPath = "steps_template_test.go"

		workspace := t.TempDir()
		project := filepath.Join(workspace, "project")
		if err := os.Mkdir(project, 0700); err != nil {
			t.Fatal(err)
		}
		sentinel := filepath.Join(project, "keep.txt")
		if failAudit {
			if err := os.WriteFile(sentinel, []byte("existing checkout"), 0600); err != nil {
				t.Fatal(err)
			}
		}

		fakeExec := func(ctx context.Context, _ *spritesdk.Client, _ string, script string, logLine func(string)) error {
			if script != templateAuditScript {
				return nil
			}
			script = strings.NewReplacer(
				"/workspace/", `"$PWD"/`,
				"/root/.git-credentials", `"$PWD"/root-git-credentials`,
				"/home/sprite/.git-credentials", `"$PWD"/sprite-git-credentials`,
			).Replace(script)
			cmd := exec.CommandContext(ctx, "bash", "-c", "curl() { :; }\n"+script)
			cmd.Dir = workspace
			cmd.Env = []string{"PATH=" + os.Getenv("PATH")}
			out, err := cmd.CombinedOutput()
			logLine(strings.TrimSpace(string(out)))
			return err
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
		if failAudit {
			if data, err := os.ReadFile(sentinel); err != nil || string(data) != "existing checkout" {
				t.Fatalf("audit affected existing checkout: %q, %v", data, err)
			}
		} else if _, err := os.Lstat(project); !os.IsNotExist(err) {
			t.Fatalf("checkpoint would retain /workspace/project: %v", err)
		}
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
		if sidecarEnv["MYLCA_AGENT_SERVER"] != "/opt/mylca/agent/bin/agent-server" {
			t.Fatal("sidecar must manage the pinned loopback server")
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
