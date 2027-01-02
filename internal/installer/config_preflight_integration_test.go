//go:build integration

package installer

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestPreflightClassificationAndSecretMasking(t *testing.T) {
	spritesServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/sprites":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"sprites": []map[string]any{
					{"id": "sp_orch", "name": "orchestrator", "backend": "sprites_2"},
					{"id": "sp_old", "name": "legacy-template", "backend": "sprites_1"},
				},
			})
		case "/v1/oauth/connections":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"connections": []map[string]any{
					{"id": "conn_gh_oauth", "provider": "github", "name": "GitHub Bot"},
					{"id": "conn_gemini", "provider": "gemini", "name": "Gemini"},
				},
			})
		case "/v1/service-grants":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": []map[string]any{
					{"id": "orch-to-worker-sidecar"},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer spritesServer.Close()

	srv, err := NewServer(Options{
		Port:             8090,
		CSRFToken:        "csrf-preflight",
		GitHubAPIBaseURL: readyGitHub(t).URL,
		SpritesBaseURL:   spritesServer.URL,
		CredentialDetector: CredentialDetector{
			LookupEnv: func(k string) (string, bool) {
				if k == "FLY_API_TOKEN" {
					return "fm2_secret_fly_token", true
				}
				return "", false
			},
		},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	t.Run("classifies create, update, reuse and masks secrets", func(t *testing.T) {
		cfg := sampleValidInstallConfig()
		body, _ := json.Marshal(cfg)
		req := httptest.NewRequest(http.MethodPost, "/api/preflight", strings.NewReader(string(body)))
		req.Host = "127.0.0.1:8090"
		req.Header.Set("Origin", "http://127.0.0.1:8090")
		req.Header.Set(csrfHeaderName, "csrf-preflight")
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("POST /api/preflight = %d, want 200 (body: %s)", rec.Code, rec.Body.String())
		}
		raw := rec.Body.String()
		for _, secret := range []string{
			"fm2_secret_fly_token",
			cfg.GitHubWebhookSecret,
			cfg.GitHubPAT,
			"AIza-secret-gemini-key",
			"sk-secret-openai-key",
		} {
			if strings.Contains(raw, secret) {
				t.Fatalf("preflight response leaked secret %q", secret)
			}
		}

		var resp struct {
			Valid bool          `json:"valid"`
			Plan  PreflightPlan `json:"plan"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("unmarshal preflight: %v", err)
		}
		if !resp.Valid || resp.Plan.HasConflicts {
			t.Fatalf("expected conflict-free plan, got %+v", resp.Plan)
		}
		actions := make(map[string]PreflightAction)
		for _, it := range resp.Plan.Items {
			actions[it.Kind+":"+it.Name] = it.Action
		}
		want := map[string]PreflightAction{
			"sprite:orchestrator":             PreflightUpdate,
			"sprite:worker-template":          PreflightCreate,
			"connector:github-oauth":          PreflightReuse,
			"connector:github-git-custom-api": PreflightCreate,
			"connector:model:gemini":          PreflightUpdate,
			"connector:model:openai":          PreflightCreate,
			"grant:orch-to-worker-sidecar":    PreflightReuse,
			"grant:worker-to-orch-callback":   PreflightCreate,
		}
		for k, wantAct := range want {
			if actions[k] != wantAct {
				t.Errorf("plan item %s action = %q, want %q", k, actions[k], wantAct)
			}
		}
	})

	t.Run("flags non-sprites_2 sprite as conflict", func(t *testing.T) {
		cfg := sampleValidInstallConfig()
		cfg.WorkerTemplateName = "legacy-template"
		body, _ := json.Marshal(cfg)
		req := httptest.NewRequest(http.MethodPost, "/api/preflight", strings.NewReader(string(body)))
		req.Host = "127.0.0.1:8090"
		req.Header.Set("Origin", "http://127.0.0.1:8090")
		req.Header.Set(csrfHeaderName, "csrf-preflight")
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("POST /api/preflight = %d, want 200", rec.Code)
		}
		var resp struct {
			Plan PreflightPlan `json:"plan"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if !resp.Plan.HasConflicts {
			t.Fatalf("expected HasConflicts=true for sprites_1 template")
		}
	})

	t.Run("generates random webhook secret", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/api/config/webhook-secret", nil)
		req.Host = "127.0.0.1:8090"
		req.Header.Set("Origin", "http://127.0.0.1:8090")
		req.Header.Set(csrfHeaderName, "csrf-preflight")
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("POST /api/config/webhook-secret = %d, want 200", rec.Code)
		}
		var res map[string]string
		if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if len(res["secret"]) != 64 {
			t.Fatalf("expected 64-char hex secret, got len=%d", len(res["secret"]))
		}
	})
}
