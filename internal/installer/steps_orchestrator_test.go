package installer

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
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
	env := orchestratorEnv(cfg, "conn_api", "v1-ckpt", orchestratorSpriteTokens{control: "fork_token", workerRead: "worker_read_token"})
	if env["GITHUB_API_CONNECTOR_ID"] != "conn_api" || env["WORKER_TEMPLATE_CHECKPOINT_ID"] != "v1-ckpt" || env["SPRITES_API_TOKEN"] != "fork_token" || env["SPRITES_WORKER_READ_TOKEN"] != "worker_read_token" {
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
	var cronWrites int
	var sweepEnv map[string]any
	var webhookEnv map[string]any
	type tokenScope struct {
		Sprites    map[string][]string `json:"sprites"`
		NamePrefix string              `json:"name_prefix"`
		TTL        int64               `json:"ttl"`
	}
	var tokenScopes []tokenScope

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
			if r.URL.Query().Get("path") == "/var/lib/orchestrator/sweep.json.new" {
				if err := json.NewDecoder(r.Body).Decode(&sweepEnv); err != nil || r.URL.Query().Get("mode") != "0600" {
					t.Errorf("sweep config not private valid JSON: mode=%q, err=%v", r.URL.Query().Get("mode"), err)
				}
			}
			_, _ = w.Write([]byte(`{"size":10}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/tokens":
			var scope tokenScope
			if err := json.NewDecoder(r.Body).Decode(&scope); err != nil {
				http.Error(w, "invalid token request", http.StatusBadRequest)
				return
			}
			for name := range scope.Sprites {
				if name != "*" && name != "orchestrator" && name != "worker-template" {
					w.WriteHeader(http.StatusBadRequest)
					_ = json.NewEncoder(w).Encode(map[string]string{"error": "unknown sprite " + name})
					return
				}
			}
			tokenScopes = append(tokenScopes, scope)
			id, token := "tok_control", "spr_scoped_secret_value"
			if scope.NamePrefix == "wk-" {
				id, token = "tok_worker_read", "spr_worker_read_secret"
			}
			_ = json.NewEncoder(w).Encode(map[string]string{"id": id, "token": token})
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
			cronWrites++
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
	stateDir := filepath.Join(t.TempDir(), "orchestrator")
	fakeExec := func(ctx context.Context, _ *spritesdk.Client, _ string, script string, logLine func(string)) error {
		command, ok := strings.CutSuffix(script, " "+orchestratorStateDir)
		if !ok {
			return nil
		}
		// Model /var/lib requiring sudo, but run the real install on a local directory.
		cmd := exec.CommandContext(ctx, "bash", "-c", `
mkdir() { echo 'mkdir: Permission denied' >&2; return 1; }
install() { echo 'install: Permission denied' >&2; return 1; }
sudo() { test "$1" = -n || return 1; shift; command "$@"; }
`+command+` "$1"`, "bash", stateDir)
		out, err := cmd.CombinedOutput()
		if err != nil {
			logLine(strings.TrimSpace(string(out)))
		}
		return err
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
	info, err := os.Stat(stateDir)
	if err != nil || info.Mode().Perm() != 0700 {
		t.Fatalf("expected a private state directory: %v, %v", info, err)
	}
	dbPath := filepath.Join(stateDir, "state.db")
	state := "persistent router state"
	if err := os.WriteFile(dbPath, []byte(state), 0600); err != nil {
		t.Fatal(err)
	}
	if len(replacedGrants) != 1 || replacedGrants[0] != "orch-to-worker-sidecar" {
		t.Errorf("replacedGrants = %v, want [orch-to-worker-sidecar]", replacedGrants)
	}
	if len(createdGrants) != 3 {
		t.Errorf("createdGrants = %v, want 3 newly created grants", createdGrants)
	}
	if webhookEnv["SPRITES_API_TOKEN"] != "spr_scoped_secret_value" || webhookEnv["SPRITES_WORKER_READ_TOKEN"] != "spr_worker_read_secret" {
		t.Error("orchestrator did not receive both scoped Sprites credentials")
	}
	wantScopes := []tokenScope{
		{TTL: 30 * 24 * 3600, Sprites: map[string][]string{
			"*": {"create"}, "worker-template": {"read", "fork"}, "orchestrator": {"read"},
		}},
		{TTL: 30 * 24 * 3600, NamePrefix: "wk-", Sprites: map[string][]string{"*": {"read"}}},
	}
	if !reflect.DeepEqual(tokenScopes, wantScopes) {
		t.Errorf("token scopes = %+v, want %+v", tokenScopes, wantScopes)
	}
	wantCron := map[string]any{
		"enabled": true,
		"when":    map[string]any{"type": "cron", "expression": "0 3 * * *", "timezone": "UTC"},
		"action":  map[string]any{"type": "exec", "argv": []any{"/usr/local/bin/glue-router", "--sweep-once"}, "after": "sleep_if_woken"},
	}
	if !reflect.DeepEqual(cronPayload, wantCron) {
		t.Errorf("unexpected daily Automation: %v", cronPayload)
	}
	delete(webhookEnv, "GITHUB_WEBHOOK_SECRET")
	if !reflect.DeepEqual(sweepEnv, webhookEnv) {
		t.Error("sweep configuration differs from the router's non-webhook settings")
	}
	if done.Artifacts.WebhookURL != "https://orchestrator.sprites.app/webhooks/github" {
		t.Errorf("WebhookURL = %q, want https://orchestrator.sprites.app/webhooks/github", done.Artifacts.WebhookURL)
	}
	// Neither deployment credential should appear in snapshot logs/artifacts.
	raw, _ := json.Marshal(done)
	for _, token := range []string{"spr_scoped_secret_value", "spr_worker_read_secret"} {
		if strings.Contains(string(raw), token) {
			t.Error("scoped Sprites token leaked into run snapshot")
		}
	}
	snap, err = eng.Start(cfg, flyClient, "fm2_admin_token_never_on_guest")
	if err != nil {
		t.Fatal(err)
	}
	if done := waitForRunDone(t, eng, snap.ID); done.Status != RunSucceeded || cronWrites != 2 {
		t.Fatalf("reprovision did not upsert the same Automation: status=%s, PUT count=%d", done.Status, cronWrites)
	}
	if got, err := os.ReadFile(dbPath); err != nil || string(got) != state {
		t.Fatalf("reprovision changed the existing database: %q, %v", got, err)
	}
}
