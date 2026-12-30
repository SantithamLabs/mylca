package installer

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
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

	ghServer := readyGitHub(t)

	// Stateful mock Sprites 2 control-plane.
	var mu sync.Mutex
	// A prior install configured a protected Git Connector name prefix and checkpointed the template.
	gitPolicy := map[string]any{"sprite_labels": []any{"role=worker"}, "name_prefix": "wk-"}
	spritesState := map[string]map[string]any{
		"worker-template": {"id": "sp_worker-template", "name": "worker-template", "backend": "sprites_2", "status": "cold"},
	}
	var forkedWorkers []string
	var deletedWorkers []string
	failures := []string{"ambiguous", "isolation", "sidecar", "callback", "sandbox", "https", "egress", "destroy"}
	currentFailure := func() string {
		if n := len(forkedWorkers); n > 0 && n <= len(failures) {
			return failures[n-1]
		}
		return ""
	}

	spritesServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil || bytes.Contains(body, []byte(auditOperator)) || strings.Contains(r.Header.Get("Authorization"), auditOperator) {
			t.Error("operator credential reached Sprites or unreadable request")
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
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

		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/policy/network"):
			if currentFailure() == "egress" {
				_, _ = w.Write([]byte(`{"rules":[{"action":"deny"}]}`))
			} else {
				_, _ = w.Write([]byte(`{"rules":[]}`))
			}
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v1/sprites/"):
			name := strings.TrimPrefix(r.URL.Path, "/v1/sprites/")
			if strings.HasPrefix(name, "wk-smoke-") && r.Header.Get("Authorization") != "Bearer spr_worker_read_e2e_secret" {
				http.Error(w, "Worker inspection requires scoped read token", http.StatusForbidden)
				return
			}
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

		case r.Method == http.MethodDelete:
			t.Error("must not use admin deletion instead of the orchestrator grant")
			w.WriteHeader(http.StatusForbidden)

		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/policy/network"):
			_ = json.NewEncoder(w).Encode(map[string]any{"rules": []any{}})

		case r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/fs/write"):
			_ = json.NewEncoder(w).Encode(map[string]any{"path": r.URL.Query().Get("path"), "size": 42})

		case r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/services/"):
			w.Header().Set("Content-Type", "application/x-ndjson")
			_, _ = w.Write([]byte(`{"type":"complete"}` + "\n"))

		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/checkpoint"):
			var checkpoint struct {
				ID string `json:"id"`
			}
			if err := json.NewDecoder(r.Body).Decode(&checkpoint); err != nil {
				http.Error(w, "invalid checkpoint request", http.StatusBadRequest)
				return
			}
			if checkpoint.ID == "v1" {
				w.WriteHeader(http.StatusConflict)
				_, _ = io.WriteString(w, `{"error":"checkpoint_already_exists"}`)
				return
			}
			w.Header().Set("Content-Type", "application/x-ndjson")
			_, _ = io.WriteString(w, `{"type":"info","data":"ID: v2"}`+"\n")

		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/stop"):
			name := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/sprites/"), "/stop")
			if sp := spritesState[name]; sp != nil {
				sp["status"] = "cold"
			}
			w.Header().Set("Content-Type", "application/x-ndjson")
			_, _ = w.Write([]byte(`{"type":"stopped"}` + "\n"))

		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/fork"):
			if r.Header.Get("Authorization") != "Bearer spr_scoped_e2e_secret" {
				http.Error(w, "fork requires scoped control token", http.StatusForbidden)
				return
			}
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body["id"] != "v2" {
				http.NotFound(w, r)
				return
			}
			newName, _ := body["new_sprite_name"].(string)
			if !strings.HasPrefix(newName, "wk-smoke-") {
				t.Errorf("unexpected disposable Worker name %q", newName)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if prefix, _ := gitPolicy["name_prefix"].(string); prefix != "" && strings.HasPrefix(newName, prefix) {
				w.WriteHeader(http.StatusForbidden)
				_, _ = io.WriteString(w, `{"error":"this token cannot choose a sprite name covered by a grant or access policy"}`)
				return
			}
			forkedWorkers = append(forkedWorkers, newName)
			spritesState[newName] = map[string]any{"id": "sp_" + newName, "name": newName, "backend": "sprites_2", "status": "running"}
			w.Header().Set("Content-Type", "application/x-ndjson")
			_, _ = w.Write([]byte(`{"type":"complete"}` + "\n"))

		case r.Method == http.MethodGet && r.URL.Path == "/v1/oauth/connections":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"connections": []map[string]any{
					{"id": "conn_gh_e2e", "provider": "github"},
					{"id": "conn_git_e2e", "provider": "custom_api", "access_policy": gitPolicy, "provider_info": map[string]any{"base_api_url": "https://github.com"}},
				},
			})

		case r.Method == http.MethodPatch && r.URL.Path == "/v1/oauth/connections/conn_gh_e2e":
			_ = json.NewEncoder(w).Encode(map[string]any{"connection": map[string]any{"id": "conn_gh_e2e", "provider": "github"}})

		case r.Method == http.MethodPatch && r.URL.Path == "/v1/oauth/connections/conn_git_e2e":
			var request struct {
				AccessPolicy map[string]any `json:"access_policy"`
			}
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.AccessPolicy == nil {
				http.Error(w, "missing replacement Git policy", http.StatusBadRequest)
				return
			}
			gitPolicy = request.AccessPolicy
			_ = json.NewEncoder(w).Encode(map[string]any{"connection": map[string]any{"id": "conn_git_e2e", "provider": "custom_api", "access_policy": gitPolicy}})

		case r.Method == http.MethodPut && r.URL.Path == "/v1/oauth/connections/custom_api/conn_git_e2e":
			_ = json.NewEncoder(w).Encode(map[string]any{"connection": map[string]any{"id": "conn_git_e2e", "provider": "custom_api"}})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/oauth/connections/api_key":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			prov, _ := body["provider"].(string)
			_ = json.NewEncoder(w).Encode(map[string]any{"connection": map[string]any{"id": "conn_" + prov, "provider": prov}})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/tokens":
			var scope struct {
				NamePrefix string `json:"name_prefix"`
			}
			if err := json.NewDecoder(r.Body).Decode(&scope); err != nil {
				http.Error(w, "invalid token request", http.StatusBadRequest)
				return
			}
			if scope.NamePrefix == "wk-" {
				_ = json.NewEncoder(w).Encode(map[string]string{"id": "tok_read_e2e", "token": "spr_worker_read_e2e_secret"})
			} else {
				_ = json.NewEncoder(w).Encode(map[string]string{"id": "tok_e2e", "token": "spr_scoped_e2e_secret"})
			}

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

	fakeExec := func(_ context.Context, _ *spritesdk.Client, spriteName, script string, logLine func(string)) error {
		mu.Lock()
		defer mu.Unlock()
		if name, ok := strings.CutPrefix(script, "sprite-env sprite destroy "); ok {
			if spriteName != "orchestrator" || name != forkedWorkers[len(forkedWorkers)-1] {
				t.Errorf("incorrect teardown: %s on %s", script, spriteName)
			}
			if currentFailure() == "destroy" {
				return errors.New("grant denied")
			}
			delete(spritesState, name)
			deletedWorkers = append(deletedWorkers, name)
			return nil
		}
		if len(forkedWorkers) == 0 {
			return nil
		}
		return simulateSmoke(spriteName, script, currentFailure(), logLine)
	}

	srv, err := NewServer(Options{
		Port:             0,
		CSRFToken:        "csrf-e2e",
		FlyGraphQLURL:    gqlServer.URL,
		SpritesBaseURL:   spritesServer.URL,
		GitHubAPIBaseURL: ghServer.URL,
		SpriteExec:       fakeExec,
		CredentialDetector: CredentialDetector{
			LookupEnv: func(k string) (string, bool) {
				if k == "FLY_API_TOKEN" {
					return "fm2_e2e_flyctl_token", true
				}
				return "", false
			},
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

	// 1. Auth discovery from FLY_API_TOKEN.
	authResp, err := http.Get(baseURL + "/api/auth/status")
	if err != nil {
		t.Fatalf("GET /api/auth/status: %v", err)
	}
	var authStatus AuthStatusResponse
	_ = json.NewDecoder(authResp.Body).Decode(&authStatus)
	authResp.Body.Close()
	if !authStatus.Authenticated || authStatus.Source != TokenSourceEnv {
		t.Fatalf("unexpected auth status: %+v", authStatus)
	}

	// 2. Preflight.
	cfg := sampleValidInstallConfig()
	cfg.PromptsDir = "../../deploy/prompts"
	cfg.GlueRouterBinaryPath = "e2e_test.go"
	cfg.WorkerSidecarBinaryPath = "e2e_test.go"
	in := auditRequest{InstallConfig: cfg, OperatorToken: auditOperator}
	pfResp := postJSON("/api/preflight", in)
	if pfResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/preflight = %d, want 200", pfResp.StatusCode)
	}
	pfBody, _ := io.ReadAll(pfResp.Body)
	if bytes.Contains(pfBody, []byte(auditOperator)) || !bytes.Contains(pfBody, []byte(`"name":"Organization base permissions","status":"passed"`)) {
		t.Fatal("missing privileged preflight check or leaked operator credential")
	}
	if bytes.Contains(pfBody, []byte(`"name":"Organization webhook"`)) {
		t.Fatal("preflight included the post-installation webhook check")
	}
	pfResp.Body.Close()

	// 3. Start run -> first verify step fails, disposable Worker MUST still be destroyed.
	startResp := postJSON("/api/runs", in)
	if startResp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST /api/runs = %d, want 202", startResp.StatusCode)
	}
	var runSnap RunSnapshot
	_ = json.NewDecoder(startResp.Body).Decode(&runSnap)
	startResp.Body.Close()

	for i, failure := range failures {
		done := waitForRunDone(t, srv.engine, runSnap.ID)
		if done.Status != RunFailed || done.Artifacts.VerificationPassed {
			t.Fatalf("%s: expected failed verification, got %+v", failure, done)
		}
		mu.Lock()
		if len(forkedWorkers) != i+1 {
			t.Fatalf("%s: no new fork: %s", failure, done.Error)
		}
		name := forkedWorkers[i]
		if failure == "destroy" {
			if !strings.Contains(done.Error, name) {
				t.Fatalf("cleanup error must identify %s: %s", name, done.Error)
			}
		} else if len(deletedWorkers) != i+1 || deletedWorkers[i] != name {
			t.Fatalf("%s: missing teardown for %s", failure, name)
		}
		mu.Unlock()
		retryResp := postJSON("/api/runs/"+runSnap.ID+"/retry", map[string]any{})
		if retryResp.StatusCode != http.StatusAccepted {
			t.Fatalf("retry after %s = %d", failure, retryResp.StatusCode)
		}
		retryResp.Body.Close()
	}

	sseResp, err := http.Get(baseURL + "/api/runs/" + runSnap.ID + "/events")
	if err != nil {
		t.Fatalf("GET SSE: %v", err)
	}
	var finalSnap *RunSnapshot
	scanner := bufio.NewScanner(sseResp.Body)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.Contains(line, auditOperator) {
			t.Fatal("operator token leaked in SSE")
		}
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
	if finalSnap.Artifacts.CheckpointID != "v2" || len(finalSnap.Artifacts.Grants) != 4 {
		t.Fatalf("unexpected artifacts: %+v", finalSnap.Artifacts)
	}

	// No hook exists yet. A refresh checks the deployment without changing its success.
	handoff := postJSON("/api/runs/"+runSnap.ID+"/github-readiness", map[string]string{"github_operator_token": auditOperator})
	defer handoff.Body.Close()
	var report readinessReport
	if err := json.NewDecoder(handoff.Body).Decode(&report); err != nil || handoff.StatusCode != http.StatusOK {
		t.Fatalf("handoff refresh: %d %v", handoff.StatusCode, err)
	}
	var missingHook bool
	for _, check := range report.Checks {
		if check.Name == "Organization webhook" && check.Status == failed {
			missingHook = true
		}
	}
	if !missingHook {
		t.Fatal("missing hook was not detected at handoff")
	}

	// Verify no secrets leaked anywhere in final snapshot.
	rawFinal, _ := json.Marshal(finalSnap)
	for _, secret := range []string{
		"fm2_e2e_flyctl_token",
		"spr_scoped_e2e_secret",
		"spr_worker_read_e2e_secret",
		"gateway-private-field",
		auditOperator,
		cfg.GitHubPAT,
		cfg.GitHubWebhookSecret,
		"AIza-secret-gemini-key",
		"sk-secret-openai-key",
	} {
		if strings.Contains(string(rawFinal), secret) {
			t.Fatalf("final snapshot leaked secret %q", secret)
		}
	}

	mu.Lock()
	defer mu.Unlock()
	if len(forkedWorkers) != len(failures)+1 || len(deletedWorkers) != len(failures) || deletedWorkers[len(deletedWorkers)-1] != forkedWorkers[len(failures)] {
		t.Fatalf("unexpected teardown: forked=%v deleted=%v", forkedWorkers, deletedWorkers)
	}
}
