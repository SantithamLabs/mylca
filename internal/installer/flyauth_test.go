package installer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

func TestCredentialDetectorPrecedenceAndMalformedConfig(t *testing.T) {
	t.Run("FLY_API_TOKEN takes precedence over flyctl config and cli", func(t *testing.T) {
		d := CredentialDetector{
			LookupEnv: func(k string) (string, bool) {
				if k == "FLY_API_TOKEN" {
					return "  fm2_env_token  ", true
				}
				return "", false
			},
			UserHomeDir: func() (string, error) { return "/home/dev", nil },
			ReadFile:    func(string) ([]byte, error) { return []byte("access_token: fm2_cfg_token\n"), nil },
			LookPath:    func(string) (string, error) { return "/usr/local/bin/flyctl", nil },
			RunFlyAuthToken: func(context.Context, string) (string, error) {
				return "fm2_cli_token\n", nil
			},
		}
		got, err := d.Detect(context.Background())
		if err != nil {
			t.Fatalf("Detect: %v", err)
		}
		if got.Token != "fm2_env_token" || got.Source != TokenSourceEnv {
			t.Fatalf("got %+v, want env token", got)
		}
	})

	t.Run("reads ~/.fly/config.yml when env unset", func(t *testing.T) {
		d := CredentialDetector{
			LookupEnv:   func(string) (string, bool) { return "", false },
			UserHomeDir: func() (string, error) { return "/home/dev", nil },
			ReadFile: func(path string) ([]byte, error) {
				if !strings.HasSuffix(path, ".fly/config.yml") {
					t.Fatalf("unexpected path %q", path)
				}
				return []byte("access_token: fm2_cfg_token\n"), nil
			},
			LookPath: func(string) (string, error) { return "/usr/local/bin/flyctl", nil },
			RunFlyAuthToken: func(context.Context, string) (string, error) {
				return "fm2_cli_token", nil
			},
		}
		got, err := d.Detect(context.Background())
		if err != nil {
			t.Fatalf("Detect: %v", err)
		}
		if got.Token != "fm2_cfg_token" || got.Source != TokenSourceFlyConfig {
			t.Fatalf("got %+v, want flyctl config token", got)
		}
	})

	t.Run("falls back to flyctl auth token when config.yml is malformed", func(t *testing.T) {
		d := CredentialDetector{
			LookupEnv:   func(string) (string, bool) { return "", false },
			UserHomeDir: func() (string, error) { return "/home/dev", nil },
			ReadFile:    func(string) ([]byte, error) { return []byte(":::not valid yaml\t["), nil },
			LookPath: func(bin string) (string, error) {
				if bin == "flyctl" {
					return "/usr/local/bin/flyctl", nil
				}
				return "", errors.New("not found")
			},
			RunFlyAuthToken: func(context.Context, string) (string, error) {
				return "fm2_cli_token\n", nil
			},
		}
		got, err := d.Detect(context.Background())
		if err != nil {
			t.Fatalf("Detect: %v", err)
		}
		if got.Token != "fm2_cli_token" || got.Source != TokenSourceFlyCLI {
			t.Fatalf("got %+v, want flyctl cli token", got)
		}
	})

	t.Run("returns TokenSourceNone when config missing and flyctl unavailable", func(t *testing.T) {
		d := CredentialDetector{
			LookupEnv:   func(string) (string, bool) { return "", false },
			UserHomeDir: func() (string, error) { return "/home/dev", nil },
			ReadFile:    func(string) ([]byte, error) { return nil, os.ErrNotExist },
			LookPath:    func(string) (string, error) { return "", errors.New("not found") },
		}
		got, err := d.Detect(context.Background())
		if err != nil {
			t.Fatalf("Detect: %v", err)
		}
		if got.Token != "" || got.Source != TokenSourceNone {
			t.Fatalf("got %+v, want empty none", got)
		}
	})
}

func TestFlyClientIdentityOrgsAndSpritesHeaderEnforcement(t *testing.T) {
	var seenAuthHeader string
	gqlServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenAuthHeader = r.Header.Get("Authorization")
		if seenAuthHeader == "FlyV1 fm2_expired" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"viewer": map[string]any{
					"email": "operator@example.com",
					"organizations": map[string]any{
						"nodes": []map[string]string{
							{"slug": "acme-dev", "name": "Acme Dev", "type": "SHARED"},
							{"slug": "personal", "name": "Personal", "type": "PERSONAL"},
						},
					},
				},
			},
		})
	}))
	defer gqlServer.Close()

	var seenVersion, seenOrg string
	spritesServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenVersion = r.Header.Get("Sprites-Api-Version")
		seenOrg = r.Header.Get("Fly-Organization")
		if r.URL.Path != "/v1/sprites" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"sprites": []map[string]any{
				{"id": "sp_1", "name": "orchestrator", "backend": "sprites_2"},
			},
		})
	}))
	defer spritesServer.Close()

	t.Run("verifies identity and checks Sprites 2 with required headers", func(t *testing.T) {
		client, err := NewFlyClient(FlyClientOptions{
			Token:          "fm2_valid_token",
			GraphQLURL:     gqlServer.URL,
			SpritesBaseURL: spritesServer.URL,
		})
		if err != nil {
			t.Fatalf("NewFlyClient: %v", err)
		}
		ident, err := client.VerifyIdentity(context.Background())
		if err != nil {
			t.Fatalf("VerifyIdentity: %v", err)
		}
		if seenAuthHeader != "FlyV1 fm2_valid_token" {
			t.Fatalf("Authorization = %q, want FlyV1 prefix", seenAuthHeader)
		}
		if ident.Email != "operator@example.com" || len(ident.Organizations) != 2 || ident.Organizations[0].Slug != "acme-dev" {
			t.Fatalf("unexpected identity: %+v", ident)
		}

		avail, err := client.CheckSpritesAvailability(context.Background(), "acme-dev")
		if err != nil {
			t.Fatalf("CheckSpritesAvailability: %v", err)
		}
		if !avail.Available || avail.SpriteCount != 1 {
			t.Fatalf("unexpected availability: %+v", avail)
		}
		if seenVersion != RequiredSpritesAPIVer {
			t.Fatalf("Sprites-Api-Version = %q, want %q", seenVersion, RequiredSpritesAPIVer)
		}
		if seenOrg != "acme-dev" {
			t.Fatalf("Fly-Organization = %q, want acme-dev", seenOrg)
		}
	})

	t.Run("maps unauthorized response to ErrUnauthenticated", func(t *testing.T) {
		client, err := NewFlyClient(FlyClientOptions{
			Token:          "fm2_expired",
			GraphQLURL:     gqlServer.URL,
			SpritesBaseURL: spritesServer.URL,
		})
		if err != nil {
			t.Fatalf("NewFlyClient: %v", err)
		}
		if _, err := client.VerifyIdentity(context.Background()); !errors.Is(err, ErrUnauthenticated) {
			t.Fatalf("VerifyIdentity err = %v, want ErrUnauthenticated", err)
		}
	})
}

func TestAuthEndpointsNeverLeakTokenAndSupportReauth(t *testing.T) {
	const initialToken = "fm2_expired_secret_token"
	const manualToken = "fm2_fresh_secret_token"

	gqlServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "FlyV1 "+manualToken {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"viewer": map[string]any{
					"email": "dev@example.com",
					"organizations": map[string]any{
						"nodes": []map[string]string{
							{"slug": "my-org", "name": "My Org"},
						},
					},
				},
			},
		})
	}))
	defer gqlServer.Close()

	spritesServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"sprites": []any{}})
	}))
	defer spritesServer.Close()

	srv, err := NewServer(Options{
		Port:           8090,
		CSRFToken:      "csrf-auth",
		FlyGraphQLURL:  gqlServer.URL,
		SpritesBaseURL: spritesServer.URL,
		CredentialDetector: CredentialDetector{
			LookupEnv: func(k string) (string, bool) {
				if k == "FLY_API_TOKEN" {
					return initialToken, true
				}
				return "", false
			},
		},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	// 1. Initial GET /api/auth/status reports expired token without leaking it.
	req := httptest.NewRequest(http.MethodGet, "/api/auth/status", nil)
	req.Host = "127.0.0.1:8090"
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/auth/status = %d, want 200", rec.Code)
	}
	if strings.Contains(rec.Body.String(), initialToken) {
		t.Fatalf("GET /api/auth/status leaked token in body")
	}
	var st AuthStatusResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &st); err != nil {
		t.Fatalf("unmarshal status: %v", err)
	}
	if st.Authenticated || st.Source != TokenSourceEnv || st.Error == "" {
		t.Fatalf("unexpected initial auth status: %+v", st)
	}

	// 2. Submit valid manual token via POST /api/auth/token.
	payload := bytes.NewBufferString(`{"token":"` + manualToken + `"}`)
	postReq := httptest.NewRequest(http.MethodPost, "/api/auth/token", payload)
	postReq.Host = "127.0.0.1:8090"
	postReq.Header.Set("Origin", "http://127.0.0.1:8090")
	postReq.Header.Set(csrfHeaderName, "csrf-auth")
	postRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(postRec, postReq)
	if postRec.Code != http.StatusOK {
		t.Fatalf("POST /api/auth/token = %d, want 200 (body: %s)", postRec.Code, postRec.Body.String())
	}
	if strings.Contains(postRec.Body.String(), manualToken) {
		t.Fatalf("POST /api/auth/token leaked manual token in body")
	}
	var st2 AuthStatusResponse
	if err := json.Unmarshal(postRec.Body.Bytes(), &st2); err != nil {
		t.Fatalf("unmarshal post status: %v", err)
	}
	if !st2.Authenticated || st2.Source != TokenSourceManual || st2.Email != "dev@example.com" || st2.SelectedOrg != "my-org" {
		t.Fatalf("unexpected authenticated status: %+v", st2)
	}

	// 3. Check Sprites 2 availability for selected org.
	orgReq := httptest.NewRequest(http.MethodPost, "/api/auth/check-org", strings.NewReader(`{"organization":"my-org"}`))
	orgReq.Host = "127.0.0.1:8090"
	orgReq.Header.Set("Origin", "http://127.0.0.1:8090")
	orgReq.Header.Set(csrfHeaderName, "csrf-auth")
	orgRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(orgRec, orgReq)
	if orgRec.Code != http.StatusOK {
		t.Fatalf("POST /api/auth/check-org = %d, want 200 (body: %s)", orgRec.Code, orgRec.Body.String())
	}
	var avail SpritesAvailability
	if err := json.Unmarshal(orgRec.Body.Bytes(), &avail); err != nil {
		t.Fatalf("unmarshal avail: %v", err)
	}
	if !avail.Available || avail.Organization != "my-org" {
		t.Fatalf("unexpected avail: %+v", avail)
	}
}
