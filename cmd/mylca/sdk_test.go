//go:build integration

package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/dkh/mylca/internal/installer"
	spritesdk "github.com/superfly/sprites-go/v2"
)

func TestSpritesSDKConfigurationAndCheckpoint(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-token" || r.Header.Get("Fly-Organization") != "test-org" || r.Header.Get("Sprites-Api-Version") != installer.RequiredSpritesAPIVer {
			t.Error("SDK request lost authentication, organization, or API version")
		}
		requests.Add(1)
		switch r.Method + " " + r.URL.Path {
		case "GET /v1/sprites/router/services/webhook":
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"data":{"description":"keep me","desired_state":"running","endpoint":{"port":8080,"protocol":"http"},"process":{"argv":["/opt/glue-router","--x"],"cwd":"/srv","env":{"KEEP_ME":"fixture-only-secret"}},"needs":["dep"],"restart":"on-failure","stop_grace_ms":1000,"stop_signal":"SIGINT","exposure":"authenticated"}}`)
		case "PUT /v1/sprites/router/services/webhook":
			var payload struct {
				Description string
				Needs       []string
				StopGrace   int    `json:"stop_grace_ms"`
				StopSignal  string `json:"stop_signal"`
				Process     struct {
					Cwd  string
					Argv []string
					Env  map[string]string
				}
			}
			if json.NewDecoder(r.Body).Decode(&payload) != nil || payload.Description != "keep me" || payload.StopGrace != 1000 || payload.StopSignal != "SIGINT" || payload.Process.Cwd != "/srv" || !slices.Equal(payload.Needs, []string{"dep"}) || !slices.Equal(payload.Process.Argv, []string{"/opt/glue-router", "--x"}) || payload.Process.Env["KEEP_ME"] != testSecret || payload.Process.Env[checkpointKey] != "v14" {
				t.Error("SDK service replacement lost configuration")
			}
			w.Header().Set("Content-Type", "application/x-ndjson")
			fmt.Fprintln(w, `{"type":"complete"}`)
		case "POST /v1/sprites/template/checkpoint":
			w.Header().Set("Content-Type", "application/x-ndjson")
			fmt.Fprintln(w, `{"type":"info","data":"  ID: v14"}`)
			fmt.Fprintln(w, `{"type":"complete"}`)
		case "POST /v1/sprites/truncated/checkpoint":
			w.Header().Set("Content-Type", "application/x-ndjson")
			fmt.Fprintln(w, `{"type":"info","data":"  ID: v14"}`)
		default:
			t.Errorf("unexpected SDK request: %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	fly, err := installer.NewFlyClient(installer.FlyClientOptions{Token: "FlyV1 test-token", SpritesBaseURL: server.URL, HTTPClient: server.Client(), DisableSpritesTokenMinting: true})
	if err != nil {
		t.Fatal(err)
	}
	s := newSDKSprites(fly, "test-org")
	service, err := s.service(t.Context(), "router", "webhook", routerProgram)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.setEnv(t.Context(), "router", "webhook", service, patchedEnv(service.env, map[string]string{checkpointKey: "v14"})); err != nil {
		t.Fatal(err)
	}
	if id, err := s.checkpoint(t.Context(), "template", "test"); err != nil || id != "v14" {
		t.Fatalf("confirmed checkpoint: %q, %v", id, err)
	}
	if id, err := s.checkpoint(t.Context(), "truncated", "test"); err == nil || strings.TrimSpace(id) != "" {
		t.Fatalf("accepted truncated checkpoint stream: %q, %v", id, err)
	}
	if requests.Load() != 4 {
		t.Fatalf("SDK performed %d requests", requests.Load())
	}
}

func TestSpritesSDKRevokeMintedChild(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-token" || r.Header.Get("Fly-Organization") != "test-org" {
			t.Error("token request lost management authentication or organization")
		}
		switch r.Method + " " + r.URL.Path {
		case "POST /v1/tokens":
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(w, `{"id":%q,"token":%q}`, newControlID, newControlToken)
		case "DELETE /v1/tokens/" + newControlID:
			http.Error(w, newControlToken, http.StatusForbidden)
		default:
			t.Errorf("unexpected token request: %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	fly, err := installer.NewFlyClient(installer.FlyClientOptions{Token: "FlyV1 test-token", SpritesBaseURL: server.URL, HTTPClient: server.Client(), DisableSpritesTokenMinting: true})
	if err != nil {
		t.Fatal(err)
	}
	s := newSDKSprites(fly, "test-org")
	token, err := s.mintToken(t.Context(), "test", spritesdk.TokenCreateParams{TTL: spritesdk.Some(int64(3600))})
	if err != nil {
		t.Fatal(err)
	}
	err = s.revokeToken(t.Context(), token.ID)
	if err == nil || !strings.Contains(err.Error(), newControlID) || !strings.Contains(err.Error(), "HTTP 403") || strings.Contains(err.Error(), newControlToken) {
		t.Fatal("revocation failure must identify the child without exposing credentials")
	}
}

func TestSpritesSDKIdentifyAndRevokeDeployedChild(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Sprites-Api-Version") != installer.RequiredSpritesAPIVer {
			t.Error("token request lost API version")
		}
		switch r.Method + " " + r.URL.Path {
		case "GET /v1/tokens/self":
			switch r.Header.Get("Authorization") {
			case "Bearer " + oldControlToken:
				fmt.Fprintf(w, `{"id":%q}`, oldControlID)
			case "Bearer " + oldWorkerToken:
				fmt.Fprint(w, `{"id":"some-root"}`)
			case "Bearer " + expiredToken:
				w.WriteHeader(http.StatusUnauthorized)
			case "Bearer " + oldSweepToken:
				http.Error(w, oldSweepToken, http.StatusBadGateway)
			default:
				t.Error("token lookup did not authenticate as a deployed token")
				w.WriteHeader(http.StatusInternalServerError)
			}
		case "DELETE /v1/tokens/" + oldControlID:
			if r.Header.Get("Authorization") != "Bearer test-token" || r.Header.Get("Fly-Organization") != "test-org" {
				t.Error("revocation did not use organization management authentication")
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected token request: %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	fly, err := installer.NewFlyClient(installer.FlyClientOptions{Token: "FlyV1 test-token", SpritesBaseURL: server.URL, HTTPClient: server.Client(), DisableSpritesTokenMinting: true})
	if err != nil {
		t.Fatal(err)
	}
	s := newSDKSprites(fly, "test-org")
	if id, err := s.childTokenID(t.Context(), oldControlToken); err != nil || id != oldControlID {
		t.Fatalf("could not identify deployed child: %v", err)
	} else if err := s.revokeToken(t.Context(), id); err != nil {
		t.Fatal(err)
	}
	if id, err := s.childTokenID(t.Context(), expiredToken); err != nil || id != "" {
		t.Fatal("inactive credential should not require revocation")
	}
	if id, err := s.childTokenID(t.Context(), oldWorkerToken); err == nil || id != "" || !strings.Contains(err.Error(), "non-child token") {
		t.Fatal("root credentials must not be revoked")
	}
	if id, err := s.childTokenID(t.Context(), oldSweepToken); err == nil || id != "" ||
		!strings.Contains(err.Error(), "HTTP 502") || strings.Contains(err.Error(), oldSweepToken) {
		t.Fatal("lookup failures must be reported without exposing the deployed token")
	}
}
