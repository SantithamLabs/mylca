package installer

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	spritesdk "github.com/superfly/sprites-go/v2"
)

func TestInstallerEndToEndFlowAndRetry(t *testing.T) {
	// Mock public orchestrator endpoint (/healthz returns 204; internal route returns 404).
	publicOrch := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		http.NotFound(w, r)
	}))
	defer publicOrch.Close()

	// Mock Fly GraphQL identity endpoint.
	gqlServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "FlyV1 fm2_e2e_flyctl_token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"viewer": map[string]any{
					"email": "operator@acme.dev",
					"organizations": map[string]any{
						"nodes": []map[string]string{
							{"slug": "acme-dev", "name": "Acme Dev"},
						},
					},
				},
			},
		})
	}))
	defer gqlServer.Close()

	// Mock GitHub API for bot PAT verification.
	ghServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/user" || r.Header.Get("Authorization") != "token ghp_super_secret_pat_123" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("X-OAuth-Scopes", "repo, workflow")
		_ = json.NewEncoder(w).Encode(map[string]string{"login": "mylca-bot"})
	}))
	defer ghServer.Close()

	// Stateful mock Sprites 2 control-plane.
	var mu sync.Mutex
	spritesState := map[string]map[string]any{}
	var forkedWorkers []string
	var deletedWorkers []string
	var smokeExecAttempt atomic.Int32

	spritesServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/sprites":
			list := make([]map[string]any, 0, len(spritesState))
			for _, sp := range spritesState {
				list = append(list, sp)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"sprites": list})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/sprites":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			name, _ := body["name"].(string)
			sp := map[string]any{
				"id":      "sp_" + name,
				"name":    name,
				"backend": "sprites_2",
				"status":  "running",
			}
			if name == "orchestrator" {
				sp["url"] = publicOrch.URL
			}
			spritesState[name] = sp
			_ = json.NewEncoder(w).Encode(sp)

		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v1/sprites/"):
			name := strings.TrimPrefix(r.URL.Path, "/v1/sprites/")
			if sp, ok := spritesState[name]; ok {
				_ = json.NewEncoder(w).Encode(sp)
			} else {
				w.WriteHeader(http.StatusNotFound)
			}

		case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/v1/sprites/") && !strings.Contains(strings.TrimPrefix(r.URL.Path, "/v1/sprites/"), "/"):
			name := strings.TrimPrefix(r.URL.Path, "/v1/sprites/")
			sp := spritesState[name]
			if sp == nil {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(sp)

		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/v1/sprites/"):
			name := strings.TrimPrefix(r.URL.Path, "/v1/sprites/")
			delete(spritesState, name)
			deletedWorkers = append(deletedWorkers, name)
			w.WriteHeader(http.StatusNoContent)

		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/policy/network"):
			_ = json.NewEncoder(w).Encode(map[string]any{"rules": []any{}})

		case r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/fs/write"):
			_ = json.NewEncoder(w).Encode(map[string]any{"path": r.URL.Query().Get("path"), "size": 42})

		case r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/services/"):
			w.Header().Set("Content-Type", "application/x-ndjson")
			_, _ = w.Write([]byte(`{"type":"complete"}` + "\n"))

		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/checkpoint"):
			w.Header().Set("Content-Type", "application/x-ndjson")
			_, _ = w.Write([]byte(`{"type":"info","data":"ID: v1-e2e"}` + "\n"))

		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/stop"):
			name := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/sprites/"), "/stop")
			if sp := spritesState[name]; sp != nil {
				sp["status"] = "cold"
			}
			w.Header().Set("Content-Type", "application/x-ndjson")
			_, _ = w.Write([]byte(`{"type":"stopped"}` + "\n"))

		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/fork"):
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			newName, _ := body["new_sprite_name"].(string)
			forkedWorkers = append(forkedWorkers, newName)
			spritesState[newName] = map[string]any{"id": "sp_" + newName, "name": newName, "backend": "sprites_2", "status": "running"}
			w.Header().Set("Content-Type", "application/x-ndjson")
			_, _ = w.Write([]byte(`{"type":"complete"}` + "\n"))

		case r.Method == http.MethodGet && r.URL.Path == "/v1/oauth/connections":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"connections": []map[string]any{
					{"id": "conn_gh_e2e", "provider": "github"},
				},
			})

		case r.Method == http.MethodPatch && strings.HasPrefix(r.URL.Path, "/v1/oauth/connections/"):
			id := strings.TrimPrefix(r.URL.Path, "/v1/oauth/connections/")
			_ = json.NewEncoder(w).Encode(map[string]any{"connection": map[string]any{"id": id, "provider": "github"}})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/oauth/connections/custom_api":
			_ = json.NewEncoder(w).Encode(map[string]any{"connection": map[string]any{"id": "conn_git_e2e", "provider": "custom_api"}})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/oauth/connections/api_key":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			prov, _ := body["provider"].(string)
			_ = json.NewEncoder(w).Encode(map[string]any{"connection": map[string]any{"id": "conn_" + prov, "provider": prov}})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/tokens":
			_ = json.NewEncoder(w).Encode(map[string]any{"id": "tok_e2e", "token": "spr_scoped_e2e_secret"})

		case r.Method == http.MethodGet && r.URL.Path == "/v1/service-grants":
			_ = json.NewEncoder(w).Encode(map[string]any{"data": []any{}})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/service-grants":
			w.Header().Set("Content-Type", "application/x-ndjson")
			_, _ = w.Write([]byte(`{"type":"grant"}` + "\n"))

		case r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/automations/"):
			_ = json.NewEncoder(w).Encode(map[string]any{"automation": map[string]any{"name": "daily-sweeper"}})

		default:
			http.NotFound(w, r)
		}
	}))
	defer spritesServer.Close()

	// Fake Sprite exec: fails first smoke check to exercise teardown + retry, succeeds on retry.
	fakeExec := func(_ context.Context, _ *spritesdk.Client, spriteName, script string, logLine func(string)) error {
		if strings.HasPrefix(spriteName, "wk-smoke-") {
			if smokeExecAttempt.Add(1) == 1 {
				return errors.New("simulated transient smoke failure")
			}
			logLine(`GATEWAY_LIST={"connections":[{"id":"conn_gh_e2e","provider":"github"},{"id":"conn_git_e2e","provider":"custom_api"},{"id":"conn_gemini","provider":"gemini"},{"id":"conn_openai","provider":"openai"}]}`)
			logLine("SMOKE_OK")
			return nil
		}
		logLine("ok: " + spriteName)
		return nil
	}

	srv, err := NewServer(Options{
		Port:             0,
		CSRFToken:        "csrf-e2e",
		FlyGraphQLURL:    gqlServer.URL,
		SpritesBaseURL:   spritesServer.URL,
		GitHubAPIBaseURL: ghServer.URL,
		SpriteExec:       fakeExec,
		CredentialDetector: CredentialDetector{
			LookupEnv:   func(string) (string, bool) { return "", false },
			UserHomeDir: func() (string, error) { return "/home/dev", nil },
			ReadFile:    func(string) ([]byte, error) { return []byte("access_token: fm2_e2e_flyctl_token\n"), nil },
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

	postJSON := func(path string, payload any) *http.Response {
		t.Helper()
		b, _ := json.Marshal(payload)
		req, _ := http.NewRequest(http.MethodPost, baseURL+path, strings.NewReader(string(b)))
		req.Header.Set("Origin", baseURL)
		req.Header.Set(csrfHeaderName, "csrf-e2e")
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST %s: %v", path, err)
		}
		return resp
	}

	// 1. Auth discovery from ~/.fly/config.yml.
	authResp, err := http.Get(baseURL + "/api/auth/status")
	if err != nil {
		t.Fatalf("GET /api/auth/status: %v", err)
	}
	var authStatus AuthStatusResponse
	_ = json.NewDecoder(authResp.Body).Decode(&authStatus)
	authResp.Body.Close()
	if !authStatus.Authenticated || authStatus.Source != TokenSourceFlyConfig {
		t.Fatalf("unexpected auth status: %+v", authStatus)
	}

	// 2. Preflight.
	cfg := sampleValidInstallConfig()
	cfg.PromptsDir = "../../deploy/prompts"
	cfg.GlueRouterBinaryPath = "e2e_test.go"
	cfg.WorkerSidecarBinaryPath = "e2e_test.go"
	pfResp := postJSON("/api/preflight", cfg)
	if pfResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/preflight = %d, want 200", pfResp.StatusCode)
	}
	pfResp.Body.Close()

	// 3. Start run -> first verify step fails, disposable Worker MUST still be destroyed.
	startResp := postJSON("/api/runs", cfg)
	if startResp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST /api/runs = %d, want 202", startResp.StatusCode)
	}
	var runSnap RunSnapshot
	_ = json.NewDecoder(startResp.Body).Decode(&runSnap)
	startResp.Body.Close()

	done1 := waitForRunDone(t, srv.engine, runSnap.ID)
	if done1.Status != RunFailed {
		t.Fatalf("expected initial run to fail at verify-deployment, got %s", done1.Status)
	}
	mu.Lock()
	if len(forkedWorkers) != 1 || len(deletedWorkers) != 1 || forkedWorkers[0] != deletedWorkers[0] {
		t.Fatalf("disposable Worker was not cleaned up after failed check: forked=%v deleted=%v", forkedWorkers, deletedWorkers)
	}
	mu.Unlock()

	// 4. Retry from failed step -> verify-deployment succeeds and SSE streams completion.
	retryResp := postJSON("/api/runs/"+runSnap.ID+"/retry", map[string]any{})
	if retryResp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST /api/runs/%s/retry = %d, want 202", runSnap.ID, retryResp.StatusCode)
	}
	retryResp.Body.Close()

	sseResp, err := http.Get(baseURL + "/api/runs/" + runSnap.ID + "/events")
	if err != nil {
		t.Fatalf("GET SSE: %v", err)
	}
	var finalSnap *RunSnapshot
	scanner := bufio.NewScanner(sseResp.Body)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "data: ") {
			var ev ProgressEvent
			if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ev); err == nil {
				if ev.Snapshot != nil {
					finalSnap = ev.Snapshot
				}
			}
		}
	}
	sseResp.Body.Close()

	if finalSnap == nil || finalSnap.Status != RunSucceeded || !finalSnap.Artifacts.VerificationPassed {
		t.Fatalf("expected succeeded final snapshot with verification passed, got %+v", finalSnap)
	}
	if finalSnap.Artifacts.WebhookURL != publicOrch.URL+"/webhooks/github" {
		t.Fatalf("unexpected WebhookURL: %q", finalSnap.Artifacts.WebhookURL)
	}
	if finalSnap.Artifacts.CheckpointID != "v1-e2e" || len(finalSnap.Artifacts.Grants) != 4 {
		t.Fatalf("unexpected artifacts: %+v", finalSnap.Artifacts)
	}

	// Verify no secrets leaked anywhere in final snapshot.
	rawFinal, _ := json.Marshal(finalSnap)
	for _, secret := range []string{
		"fm2_e2e_flyctl_token",
		"spr_scoped_e2e_secret",
		cfg.GitHubPAT,
		cfg.GitHubWebhookSecret,
		"AIza-secret-gemini-key",
		"sk-secret-openai-key",
	} {
		if strings.Contains(string(rawFinal), secret) {
			t.Fatalf("final snapshot leaked secret %q", secret)
		}
	}

	// Both disposable smoke Workers must have been destroyed.
	mu.Lock()
	if len(forkedWorkers) != 2 || len(deletedWorkers) != 2 {
		t.Fatalf("expected 2 forked and 2 deleted smoke Workers, got forked=%v deleted=%v", forkedWorkers, deletedWorkers)
	}
	mu.Unlock()
}
