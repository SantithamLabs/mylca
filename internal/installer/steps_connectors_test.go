package installer

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
)

func TestEncodeGitBasicCredentialHasNoTrailingNewline(t *testing.T) {
	got := EncodeGitBasicCredential("mylca-bot", "ghp_abc123")
	if strings.ContainsAny(got, "\r\n") {
		t.Fatalf("encoded basic credential contains newline: %q", got)
	}
	decoded, err := base64.StdEncoding.DecodeString(got)
	if err != nil {
		t.Fatalf("decode base64: %v", err)
	}
	if string(decoded) != "mylca-bot:ghp_abc123" {
		t.Fatalf("decoded = %q, want mylca-bot:ghp_abc123", string(decoded))
	}
}

func TestVerifyGitHubPATChecksOwnerAndScopes(t *testing.T) {
	t.Run("accepts matching owner with repo and workflow scopes", func(t *testing.T) {
		gh := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/user" || r.Header.Get("Authorization") != "Bearer ghp_ok" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			w.Header().Set("X-OAuth-Scopes", "repo, workflow")
			_ = json.NewEncoder(w).Encode(map[string]string{"login": "mylca-bot"})
		}))
		defer gh.Close()

		info, err := VerifyGitHubPAT(context.Background(), gh.Client(), gh.URL, "ghp_ok", "MYLCA-BOT")
		if err != nil {
			t.Fatalf("VerifyGitHubPAT: %v", err)
		}
		if info.Login != "mylca-bot" || len(info.Scopes) != 2 {
			t.Fatalf("unexpected PAT info: %+v", info)
		}
	})

	t.Run("rejects wrong owner", func(t *testing.T) {
		gh := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("X-OAuth-Scopes", "repo, workflow")
			_ = json.NewEncoder(w).Encode(map[string]string{"login": "wrong-user"})
		}))
		defer gh.Close()

		if _, err := VerifyGitHubPAT(context.Background(), gh.Client(), gh.URL, "ghp_wrong", "mylca-bot"); err == nil || !strings.Contains(err.Error(), "owner") {
			t.Fatalf("expected owner mismatch error, got %v", err)
		}
	})

	t.Run("rejects missing workflow scope", func(t *testing.T) {
		gh := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("X-OAuth-Scopes", "repo")
			_ = json.NewEncoder(w).Encode(map[string]string{"login": "mylca-bot"})
		}))
		defer gh.Close()

		if _, err := VerifyGitHubPAT(context.Background(), gh.Client(), gh.URL, "ghp_noscope", "mylca-bot"); err == nil || !strings.Contains(err.Error(), "workflow") {
			t.Fatalf("expected missing workflow scope error, got %v", err)
		}
	})
}

func TestProvisionConnectorsStepIdempotencyAndPolicies(t *testing.T) {
	gh := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("X-OAuth-Scopes", "repo, workflow")
		_ = json.NewEncoder(w).Encode(map[string]string{"login": "mylca-bot"})
	}))
	defer gh.Close()

	var mu sync.Mutex
	var customCreated, customUpdated int
	var gotGitPayload map[string]any
	var gotGitPolicy map[string]any
	var gotOAuthPolicy map[string]any
	var gotOpenRouterKey string
	var gotOpenRouterLabels []string
	var existingCustom bool

	spritesServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/oauth/connections":
			conns := []map[string]any{
				{"id": "conn_gh", "provider": "github"},
			}
			if existingCustom {
				conns = append(conns, map[string]any{
					"id":            "conn_git_1",
					"provider":      "custom_api",
					"provider_info": map[string]any{"base_api_url": "https://github.com"},
				})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"connections": conns})
		case r.Method == http.MethodPatch && r.URL.Path == "/v1/oauth/connections/conn_gh":
			_ = json.NewDecoder(r.Body).Decode(&gotOAuthPolicy)
			_ = json.NewEncoder(w).Encode(map[string]any{"connection": map[string]any{"id": "conn_gh", "provider": "github"}})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/oauth/connections/custom_api":
			customCreated++
			existingCustom = true
			_ = json.NewDecoder(r.Body).Decode(&gotGitPayload)
			_ = json.NewEncoder(w).Encode(map[string]any{"connection": map[string]any{"id": "conn_git_1", "provider": "custom_api"}})
		case r.Method == http.MethodPut && r.URL.Path == "/v1/oauth/connections/custom_api/conn_git_1":
			customUpdated++
			_ = json.NewEncoder(w).Encode(map[string]any{"connection": map[string]any{"id": "conn_git_1", "provider": "custom_api"}})
		case r.Method == http.MethodPatch && r.URL.Path == "/v1/oauth/connections/conn_git_1":
			_ = json.NewDecoder(r.Body).Decode(&gotGitPolicy)
			_ = json.NewEncoder(w).Encode(map[string]any{"connection": map[string]any{"id": "conn_git_1", "provider": "custom_api"}})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/oauth/connections/api_key":
			var body struct {
				Provider     string `json:"provider"`
				APIKey       string `json:"api_key"`
				AccessPolicy struct {
					SpriteLabels []string `json:"sprite_labels"`
				} `json:"access_policy"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body.Provider == "openrouter" {
				gotOpenRouterKey = body.APIKey
				gotOpenRouterLabels = body.AccessPolicy.SpriteLabels
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"connection": map[string]any{"id": "conn_" + body.Provider, "provider": body.Provider}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer spritesServer.Close()

	flyClient, err := NewFlyClient(FlyClientOptions{
		Token:          "fm2_test_token",
		SpritesBaseURL: spritesServer.URL,
	})
	if err != nil {
		t.Fatalf("NewFlyClient: %v", err)
	}
	in := sampleValidInstallConfig()
	in.DefaultModel = "via-openrouter"
	in.Models = []ModelEntry{{Alias: in.DefaultModel, ConnectorProvider: "openrouter", UpstreamModel: "openai/gpt-4.1-mini"}}
	if _, errs := ValidateInstallConfig(in); errs["provider_api_keys.openrouter"] == "" {
		t.Fatal("missing OpenRouter API key was accepted")
	}
	const openRouterKey = "sk-or-v1-fixture"
	in.ProviderAPIKeys = map[string]string{"openrouter": openRouterKey}
	cfg, errs := ValidateInstallConfig(in)
	if len(errs) != 0 {
		t.Fatalf("ValidateInstallConfig: %v", errs)
	}

	eng := NewEngine(&Lifecycle{}, func(ValidatedConfig) []StepSpec {
		return []StepSpec{provisionConnectorsStep(gh.URL, gh.Client())}
	})

	// First run creates the Custom API Git Connector and model Connectors.
	snap1, err := eng.Start(cfg, flyClient, "fm2_test_token")
	if err != nil {
		t.Fatalf("Start 1: %v", err)
	}
	done1 := waitForRunDone(t, eng, snap1.ID)
	if done1.Status != RunSucceeded {
		t.Fatalf("run 1 failed: %s", done1.Error)
	}
	if done1.Artifacts.GitHubAPIConnectorID != "conn_gh" || done1.Artifacts.GitHubGitConnectorID != "conn_git_1" {
		t.Fatalf("unexpected connector artifacts: %+v", done1.Artifacts)
	}
	if done1.Artifacts.ModelConnectorIDs["openrouter"] != "conn_openrouter" {
		t.Fatalf("unexpected model connector artifacts: %+v", done1.Artifacts.ModelConnectorIDs)
	}
	if gotOpenRouterKey != openRouterKey || strings.Join(gotOpenRouterLabels, ",") != "role=worker" {
		t.Fatal("OpenRouter Connector must receive the supplied key and be restricted to Workers")
	}
	if !strings.Contains(string(cfg.ModelsYAML), "upstream_model: openai/gpt-4.1-mini") || strings.Contains(string(cfg.ModelsYAML), openRouterKey) {
		t.Fatal("Worker catalog must contain the full OpenRouter model ID and no key")
	}
	if gotGitPayload["base_api_url"] != "https://github.com" || gotGitPayload["auth_method"] != "header" || gotGitPayload["auth_header_prefix"] != "Basic" {
		t.Fatalf("unexpected git connector payload: %+v", gotGitPayload)
	}
	wantEncoded := EncodeGitBasicCredential(cfg.Raw.GitHubBotLogin, cfg.Raw.GitHubPAT)
	if gotGitPayload["access_token"] != wantEncoded {
		t.Fatalf("git access_token mismatch")
	}

	// Second run updates the existing Custom API Connector in place (no duplicate).
	snap2, err := eng.Start(cfg, flyClient, "fm2_test_token")
	if err != nil {
		t.Fatalf("Start 2: %v", err)
	}
	done2 := waitForRunDone(t, eng, snap2.ID)
	if done2.Status != RunSucceeded {
		t.Fatalf("run 2 failed: %s", done2.Error)
	}
	if customCreated != 1 || customUpdated != 1 {
		t.Fatalf("expected 1 create and 1 in-place update, got created=%d updated=%d", customCreated, customUpdated)
	}
	apiPolicy, _ := gotOAuthPolicy["access_policy"].(map[string]any)
	endpoints, _ := apiPolicy["allowed_endpoints"].([]any)
	wantMembership := "/orgs/" + cfg.Raw.GitHubOrgLogin + "/memberships/*"
	foundMembership := false
	for _, endpoint := range endpoints {
		if endpoint == wantMembership {
			foundMembership = true
			break
		}
	}
	if !foundMembership {
		t.Fatalf("expected OAuth policy to allow %s", wantMembership)
	}
	wantGitPolicy := map[string]any{
		"sprite_labels": []any{"role=worker"},
		"allowed_endpoints": []any{
			"/" + cfg.Raw.GitHubOrgLogin + "/*",
			"/" + cfg.Raw.GitHubBotLogin + "/*",
		},
	}
	if !reflect.DeepEqual(gotGitPayload["access_policy"], wantGitPolicy) ||
		!reflect.DeepEqual(gotGitPolicy["access_policy"], wantGitPolicy) {
		t.Fatalf("Git policy on create = %v, on update = %v, want %v", gotGitPayload["access_policy"], gotGitPolicy["access_policy"], wantGitPolicy)
	}
}
