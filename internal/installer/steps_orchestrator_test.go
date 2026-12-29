package installer

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	spritesdk "github.com/superfly/sprites-go/v2"
)

func TestOrchestratorEnvExcludesGitAndAdminSecrets(t *testing.T) {
	cfg, errs := ValidateInstallConfig(sampleValidInstallConfig())
	if len(errs) != 0 {
		t.Fatalf("ValidateInstallConfig: %v", errs)
	}
	env := OrchestratorEnv(cfg, "conn_api", "v1-ckpt", "scoped_sprites_tok_123")
	if env["GITHUB_API_CONNECTOR_ID"] != "conn_api" || env["WORKER_TEMPLATE_CHECKPOINT_ID"] != "v1-ckpt" || env["SPRITES_API_TOKEN"] != "scoped_sprites_tok_123" {
		t.Fatalf("missing expected orchestrator env keys: %+v", env)
	}
	if _, hasGit := env["GITHUB_GIT_CONNECTOR_ID"]; hasGit {
		t.Fatalf("orchestrator env must not contain GITHUB_GIT_CONNECTOR_ID")
	}
	raw, _ := json.Marshal(env)
	for _, forbidden := range []string{
		cfg.Raw.GitHubPAT,
		"AIza-secret-gemini-key",
		"sk-secret-openai-key",
	} {
		if strings.Contains(string(raw), forbidden) {
			t.Fatalf("orchestrator env leaked forbidden secret %q", forbidden)
		}
	}
}

func TestProvisionOrchestratorStepGrantsStatePreservationAndCron(t *testing.T) {
	var mu sync.Mutex
	var updatedExisting bool
	var createdGrants, replacedGrants []string
	var cronPayload map[string]any
	var webhookEnv map[string]any
	var tokenPayload map[string]any

	spritesServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/sprites/orchestrator":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":      "sp_orch",
				"name":    "orchestrator",
				"backend": "sprites_2",
				"url":     "https://orchestrator.sprites.app",
			})
		case r.Method == http.MethodPut && r.URL.Path == "/v1/sprites/orchestrator":
			updatedExisting = true
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":      "sp_orch",
				"name":    "orchestrator",
				"backend": "sprites_2",
				"url":     "https://orchestrator.sprites.app",
			})
		case r.Method == http.MethodPut && r.URL.Path == "/v1/sprites/orchestrator/fs/write":
			_, _ = w.Write([]byte(`{"size":10}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/tokens":
			_ = json.NewDecoder(r.Body).Decode(&tokenPayload)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":    "tok_scoped_1",
				"token": "spr_scoped_secret_value",
			})
		case r.Method == http.MethodPut && r.URL.Path == "/v1/sprites/orchestrator/services/webhook":
			var svc map[string]any
			_ = json.NewDecoder(r.Body).Decode(&svc)
			if proc, ok := svc["process"].(map[string]any); ok {
				if env, ok := proc["env"].(map[string]any); ok {
					webhookEnv = env
				}
			}
			w.Header().Set("Content-Type", "application/x-ndjson")
			_, _ = w.Write([]byte(`{"type":"complete"}` + "\n"))
		case r.Method == http.MethodPut && r.URL.Path == "/v1/sprites/orchestrator/services/callback":
			w.Header().Set("Content-Type", "application/x-ndjson")
			_, _ = w.Write([]byte(`{"type":"complete"}` + "\n"))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/service-grants":
			// Simulate one pre-existing grant to verify idempotent replace vs create.
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": []map[string]any{
					{"id": "orch-to-worker-sidecar"},
				},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/service-grants":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			id, _ := body["id"].(string)
			createdGrants = append(createdGrants, id)
			w.Header().Set("Content-Type", "application/x-ndjson")
			_, _ = w.Write([]byte(`{"type":"grant"}` + "\n"))
		case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/v1/service-grants/"):
			parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/v1/service-grants/"), "/")
			if len(parts) == 2 {
				replacedGrants = append(replacedGrants, parts[1])
			}
			w.Header().Set("Content-Type", "application/x-ndjson")
			_, _ = w.Write([]byte(`{"type":"grant"}` + "\n"))
		case r.Method == http.MethodPut && r.URL.Path == "/v1/sprites/orchestrator/automations/daily-sweeper":
			_ = json.NewDecoder(r.Body).Decode(&cronPayload)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"automation": map[string]any{"name": "daily-sweeper"},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer spritesServer.Close()

	flyClient, err := NewFlyClient(FlyClientOptions{
		Token:          "fm2_admin_token_never_on_guest",
		SpritesBaseURL: spritesServer.URL,
	})
	if err != nil {
		t.Fatalf("NewFlyClient: %v", err)
	}
	cfg, errs := ValidateInstallConfig(sampleValidInstallConfig())
	if len(errs) != 0 {
		t.Fatalf("ValidateInstallConfig: %v", errs)
	}

	cfg.Raw.GlueRouterBinaryPath = "steps_orchestrator_test.go"
	fakeExec := func(_ context.Context, _ *spritesdk.Client, _ string, script string, _ func(string)) error {
		if strings.Contains(script, "rm ") {
			t.Errorf("reprovisioning must not remove existing state: %q", script)
		}
		return nil
	}

	eng := NewEngine(&Lifecycle{}, func(ValidatedConfig) []StepSpec {
		return []StepSpec{
			{
				ID:    "provision-connectors",
				Title: "Stub connectors",
				Run: func(_ context.Context, rs *RunState) error {
					rs.UpdateArtifacts(func(a *RunArtifacts) { a.GitHubAPIConnectorID = "conn_api" })
					return nil
				},
			},
			{
				ID:        "provision-template",
				Title:     "Stub template",
				DependsOn: []string{"provision-connectors"},
				Run: func(_ context.Context, rs *RunState) error {
					rs.UpdateArtifacts(func(a *RunArtifacts) { a.CheckpointID = "v1-ckpt" })
					return nil
				},
			},
			provisionOrchestratorStep(fakeExec),
		}
	})

	snap, err := eng.Start(cfg, flyClient, "fm2_admin_token_never_on_guest")
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	done := waitForRunDone(t, eng, snap.ID)
	if done.Status != RunSucceeded {
		t.Fatalf("run failed: %s", done.Error)
	}
	if !updatedExisting {
		t.Errorf("expected existing orchestrator Sprite to be updated in place")
	}
	if len(replacedGrants) != 1 || replacedGrants[0] != "orch-to-worker-sidecar" {
		t.Errorf("replacedGrants = %v, want [orch-to-worker-sidecar]", replacedGrants)
	}
	if len(createdGrants) != 3 {
		t.Errorf("createdGrants = %v, want 3 newly created grants", createdGrants)
	}
	if webhookEnv["SPRITES_API_TOKEN"] != "spr_scoped_secret_value" {
		t.Errorf("orchestrator did not receive scoped SPRITES_API_TOKEN")
	}
	if webhookEnv["SPRITES_API_TOKEN"] == "fm2_admin_token_never_on_guest" {
		t.Errorf("admin Fly token must never be placed on orchestrator")
	}
	if tokenPayload == nil || tokenPayload["ttl"] == nil {
		t.Errorf("expected short-lived TTL on minted SPRITES_API_TOKEN: %+v", tokenPayload)
	}
	if cronPayload == nil {
		t.Errorf("expected daily sweeper automation to be registered")
	}
	if done.Artifacts.WebhookURL != "https://orchestrator.sprites.app/webhooks/github" {
		t.Errorf("WebhookURL = %q, want https://orchestrator.sprites.app/webhooks/github", done.Artifacts.WebhookURL)
	}
	// Ensure scoped token was scrubbed from all snapshot logs/artifacts.
	raw, _ := json.Marshal(done)
	if strings.Contains(string(raw), "spr_scoped_secret_value") {
		t.Errorf("scoped SPRITES_API_TOKEN leaked into run snapshot")
	}
}
