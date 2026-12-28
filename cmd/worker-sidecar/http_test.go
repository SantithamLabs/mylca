package main

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/connectors"
)

type fakeGateway struct {
	t          *testing.T
	mu         sync.Mutex
	listStatus int
	listBody   string
	listErr    error
	listHeader http.Header
	userRoutes map[string]gatewayReply
	calls      []string
}

type gatewayReply struct {
	status int
	body   string
	header http.Header
	err    error
}

func newFakeGateway(t *testing.T) *fakeGateway {
	t.Helper()
	return &fakeGateway{
		t:          t,
		listStatus: http.StatusOK,
		listBody: `{"connections":[
			{"id":"oauth-bot","provider":"github","connection_type":"oauth","allowed":true,"gateway_base_url":"http://sprite.internal/v1/gateway/oauth-v1"},
			{"id":"git-bot","provider":"custom_api","connection_type":"api_key","allowed":true,"gateway_base_url":"http://sprite.internal/v1/gateway/git-v1"}
		]}`,
		userRoutes: map[string]gatewayReply{
			"/v1/gateway/oauth-v1/user": {status: http.StatusOK, body: `{"login":"Helper-Bot","id":99}`},
		},
	}
}

func (g *fakeGateway) RoundTrip(req *http.Request) (*http.Response, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if req.URL.Scheme != "http" || req.URL.Host != "sprite.internal" {
		g.t.Errorf("request bypassed internal gateway: %s", req.URL)
	}
	if len(req.Header.Values("Authorization")) > 0 || len(req.Header.Values("Proxy-Authorization")) > 0 {
		g.t.Errorf("gateway request carried credentials: %v", req.Header)
	}
	g.calls = append(g.calls, req.Method+" "+req.URL.Path)

	w := httptest.NewRecorder()
	if req.URL.Path == "/v1/gateway/list" {
		if g.listErr != nil {
			return nil, g.listErr
		}
		for k, vals := range g.listHeader {
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(g.listStatus)
		fmt.Fprint(w, g.listBody)
		return w.Result(), nil
	}

	reply, ok := g.userRoutes[req.URL.Path]
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		fmt.Fprint(w, `{"message":"unexpected gateway route"}`)
		return w.Result(), nil
	}
	if reply.err != nil {
		return nil, reply.err
	}
	for k, vals := range reply.header {
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(reply.status)
	fmt.Fprint(w, reply.body)
	return w.Result(), nil
}

func (g *fakeGateway) snapshotCalls() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.calls)
}

func (g *fakeGateway) resetCalls() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.calls = nil
}

func testWorkerConfig() config.Worker {
	return config.Worker{
		GitHubBotLogin:       "helper-bot",
		GitHubOrgID:          42,
		GitHubAPIConnectorID: "oauth-bot",
		GitHubGitConnectorID: "git-bot",
	}
}

func turnBody(mode string) string {
	return fmt.Sprintf(`{"turn_id":"turn-1","mode":%q,"model":"gemini-flash-lite","event":{"delivery_id":"d1","event_type":"issues","action":"assigned","repo_id":12,"repo_full_name":"org/repo"},"deadline_at":"2026-12-28T19:00:00Z"}`, mode)
}

func assertDirEmpty(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("unexpected files persisted in workspace %s: %v", dir, entries)
	}
}

func TestReadinessAndLocalRoutesDuringConnectorOutage(t *testing.T) {
	workspace := t.TempDir()
	t.Chdir(workspace)

	fg := newFakeGateway(t)
	fg.listErr = errors.New("gateway unreachable")
	handler := newHandler(config.Worker{GitHubBotLogin: "helper-bot"}, connectors.Gateway{Transport: fg})

	for _, tc := range []struct {
		name   string
		method string
		path   string
		want   int
	}{
		{"readiness GET", http.MethodGet, "/readyz", http.StatusNoContent},
		{"readiness HEAD", http.MethodHead, "/readyz", http.StatusNoContent},
		{"result retrieval", http.MethodGet, turnsPath + "/turn-1/result", http.StatusNotFound},
		{"acknowledgement", http.MethodDelete, turnsPath + "/turn-1", http.StatusNotFound},
		{"cancellation", http.MethodPost, turnsPath + "/turn-1/cancel", http.StatusNotFound},
		{"no credential init endpoint", http.MethodPost, "/internal/v1/credentials", http.StatusNotFound},
		{"no credential rotate endpoint", http.MethodPost, "/internal/v1/rotate", http.StatusNotFound},
		{"no token endpoint", http.MethodPost, "/tokens", http.StatusNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(tc.method, tc.path, nil))
			if rec.Code != tc.want {
				t.Errorf("%s %s = %d, want %d", tc.method, tc.path, rec.Code, tc.want)
			}
		})
	}

	if calls := fg.snapshotCalls(); len(calls) != 0 {
		t.Fatalf("local routes contacted connector gateway: %v", calls)
	}
	assertDirEmpty(t, workspace)
}

func TestRejectCredentialsInProtocol(t *testing.T) {
	workspace := t.TempDir()
	t.Chdir(workspace)

	fg := newFakeGateway(t)
	handler := newHandler(testWorkerConfig(), connectors.Gateway{Transport: fg})

	const secret = "ghp_super_secret_token"

	for _, tc := range []struct {
		name string
		req  func() *http.Request
	}{
		{
			name: "authorization header on readyz",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodGet, "/readyz", nil)
				r.Header.Set("Authorization", "Bearer "+secret)
				return r
			},
		},
		{
			name: "duplicate authorization header with empty first value",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodGet, "/readyz", nil)
				r.Header.Add("Authorization", "")
				r.Header.Add("Authorization", "Bearer "+secret)
				return r
			},
		},
		{
			name: "proxy authorization header on turn",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodPost, turnsPath, strings.NewReader(turnBody("NOTICE")))
				r.Header.Set("Proxy-Authorization", "Basic "+secret)
				return r
			},
		},
		{
			name: "cookie header on result",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodGet, turnsPath+"/turn-1/result", nil)
				r.Header.Set("Cookie", "session="+secret)
				return r
			},
		},
		{
			name: "query string token on readyz",
			req: func() *http.Request {
				return httptest.NewRequest(http.MethodGet, "/readyz?token="+secret, nil)
			},
		},
		{
			name: "body on cancel",
			req: func() *http.Request {
				return httptest.NewRequest(http.MethodPost, turnsPath+"/turn-1/cancel", strings.NewReader(`{"token":"`+secret+`"}`))
			},
		},
		{
			name: "body on credential endpoint",
			req: func() *http.Request {
				return httptest.NewRequest(http.MethodPost, "/internal/v1/credentials", strings.NewReader(`{"github_token":"`+secret+`"}`))
			},
		},
		{
			name: "unknown github_token field in turn dispatch",
			req: func() *http.Request {
				return httptest.NewRequest(http.MethodPost, turnsPath, strings.NewReader(`{"turn_id":"t1","mode":"CODE","github_token":"`+secret+`"}`))
			},
		},
		{
			name: "unknown webhook_secret field in turn dispatch",
			req: func() *http.Request {
				return httptest.NewRequest(http.MethodPost, turnsPath, strings.NewReader(`{"turn_id":"t1","mode":"NOTICE","webhook_secret":"`+secret+`"}`))
			},
		},
		{
			name: "unknown sprites_api_token field in turn dispatch",
			req: func() *http.Request {
				return httptest.NewRequest(http.MethodPost, turnsPath, strings.NewReader(`{"turn_id":"t1","mode":"NOTICE","sprites_api_token":"`+secret+`"}`))
			},
		},
		{
			name: "unknown model_api_key field in turn dispatch",
			req: func() *http.Request {
				return httptest.NewRequest(http.MethodPost, turnsPath, strings.NewReader(`{"turn_id":"t1","mode":"CODE","model_api_key":"`+secret+`"}`))
			},
		},
		{
			name: "unknown connector_id override in turn dispatch",
			req: func() *http.Request {
				return httptest.NewRequest(http.MethodPost, turnsPath, strings.NewReader(`{"turn_id":"t1","mode":"CODE","connector_id":"attacker"}`))
			},
		},
		{
			name: "unknown nested token field in event",
			req: func() *http.Request {
				return httptest.NewRequest(http.MethodPost, turnsPath, strings.NewReader(`{"turn_id":"t1","mode":"NOTICE","event":{"token":"`+secret+`"}}`))
			},
		},
		{
			name: "trailing JSON object",
			req: func() *http.Request {
				return httptest.NewRequest(http.MethodPost, turnsPath, strings.NewReader(turnBody("NOTICE")+`{"extra":1}`))
			},
		},
		{
			name: "invalid mode",
			req: func() *http.Request {
				return httptest.NewRequest(http.MethodPost, turnsPath, strings.NewReader(turnBody("ROTATE")))
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, tc.req())
			if rec.Code != http.StatusBadRequest {
				t.Errorf("status = %d, want 400 (body=%q)", rec.Code, rec.Body.String())
			}
			if strings.Contains(rec.Body.String(), secret) {
				t.Errorf("response echoed secret: %q", rec.Body.String())
			}
		})
	}

	if calls := fg.snapshotCalls(); len(calls) != 0 {
		t.Fatalf("rejected requests contacted gateway: %v", calls)
	}
	assertDirEmpty(t, workspace)
}

func TestTurnDiscoveryConditionalGitAndFailClosed(t *testing.T) {
	// Ensure ambient secret environment variables are never used as a local fallback.
	t.Setenv("GITHUB_TOKEN", "ghp_ambient_local_token")
	t.Setenv("GH_TOKEN", "ghp_ambient_local_token")
	t.Setenv("GITHUB_WEBHOOK_SECRET", "ambient_webhook_secret")
	t.Setenv("SPRITES_API_TOKEN", "ambient_sprites_token")
	t.Setenv("FLY_API_TOKEN", "ambient_fly_token")
	t.Setenv("OPENAI_API_KEY", "sk-ambient-openai")
	t.Setenv("GEMINI_API_KEY", "ambient-gemini")

	for _, mode := range []string{"CODE", "REVIEW", "REPLY", "NOTICE"} {
		t.Run("valid "+mode, func(t *testing.T) {
			fg := newFakeGateway(t)
			handler := newHandler(testWorkerConfig(), connectors.Gateway{Transport: fg})
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, turnsPath, strings.NewReader(turnBody(mode))))
			if rec.Code != http.StatusNotImplemented {
				t.Fatalf("mode %s status = %d, want 501 after successful discovery (body=%q)", mode, rec.Code, rec.Body.String())
			}
			want := []string{"GET /v1/gateway/list", "GET /v1/gateway/oauth-v1/user"}
			if got := fg.snapshotCalls(); !slices.Equal(got, want) {
				t.Fatalf("mode %s calls = %v, want %v", mode, got, want)
			}
		})
	}

	// When the Git Connector is absent or restricted, NOTICE still succeeds while Git-requiring modes fail closed.
	t.Run("NOTICE without Git connector vs Git modes", func(t *testing.T) {
		fg := newFakeGateway(t)
		fg.listBody = `{"connections":[{"id":"oauth-bot","provider":"github","connection_type":"oauth","gateway_base_url":"http://sprite.internal/v1/gateway/oauth-v1"}],
			"restricted":[{"id":"git-bot","provider":"custom_api"}]}`
		handler := newHandler(testWorkerConfig(), connectors.Gateway{Transport: fg})

		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, turnsPath, strings.NewReader(turnBody("NOTICE"))))
		if rec.Code != http.StatusNotImplemented {
			t.Fatalf("NOTICE without git connector = %d, want 501", rec.Code)
		}

		for _, mode := range []string{"CODE", "REVIEW", "REPLY"} {
			fg.resetCalls()
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, turnsPath, strings.NewReader(turnBody(mode))))
			if rec.Code != http.StatusServiceUnavailable {
				t.Fatalf("%s without git connector = %d, want 503", mode, rec.Code)
			}
			// Must fail closed on discovery before calling /user.
			if got := fg.snapshotCalls(); !slices.Equal(got, []string{"GET /v1/gateway/list"}) {
				t.Fatalf("%s calls = %v, want discovery only", mode, got)
			}
		}
	})

	const sentinel = "ghp_leaked_sentinel"
	for _, tc := range []struct {
		name  string
		setup func(*fakeGateway)
	}{
		{"wrong account", func(fg *fakeGateway) {
			fg.userRoutes["/v1/gateway/oauth-v1/user"] = gatewayReply{status: http.StatusOK, body: `{"login":"someone-else-` + sentinel + `"}`}
		}},
		{"discovery outage", func(fg *fakeGateway) {
			fg.listErr = errors.New("network down: " + sentinel)
		}},
		{"discovery 503", func(fg *fakeGateway) {
			fg.listStatus = http.StatusServiceUnavailable
			fg.listBody = sentinel
		}},
		{"external gateway URL", func(fg *fakeGateway) {
			fg.listBody = `{"connections":[
				{"id":"oauth-bot","provider":"github","gateway_base_url":"https://api.github.com/` + sentinel + `"},
				{"id":"git-bot","provider":"custom_api","gateway_base_url":"http://sprite.internal/v1/gateway/git-v1"}
			]}`
		}},
		{"user endpoint denied", func(fg *fakeGateway) {
			fg.userRoutes["/v1/gateway/oauth-v1/user"] = gatewayReply{status: http.StatusForbidden, body: sentinel}
		}},
		{"user endpoint redirect", func(fg *fakeGateway) {
			fg.userRoutes["/v1/gateway/oauth-v1/user"] = gatewayReply{
				status: http.StatusFound,
				header: http.Header{"Location": {"https://api.github.com/user?" + sentinel}},
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fg := newFakeGateway(t)
			tc.setup(fg)
			handler := newHandler(testWorkerConfig(), connectors.Gateway{Transport: fg})
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, turnsPath, strings.NewReader(turnBody("CODE"))))
			if rec.Code != http.StatusServiceUnavailable {
				t.Fatalf("status = %d, want 503", rec.Code)
			}
			if strings.Contains(rec.Body.String(), sentinel) {
				t.Fatalf("response leaked sensitive gateway data: %q", rec.Body.String())
			}
		})
	}
}

func TestHostRotationAndSidecarRestartRecoveryOverHTTP(t *testing.T) {
	workspace := t.TempDir()
	t.Chdir(workspace)

	t.Setenv("GITHUB_BOT_LOGIN", "helper-bot")
	t.Setenv("GITHUB_ORG_ID", "42")
	t.Setenv("GITHUB_API_CONNECTOR_ID", "oauth-bot")
	t.Setenv("GITHUB_GIT_CONNECTOR_ID", "git-bot")

	fg := newFakeGateway(t)
	startSidecar := func() *httptest.Server {
		t.Helper()
		cfg, err := config.LoadWorker()
		if err != nil {
			t.Fatal(err)
		}
		return httptest.NewServer(newHandler(cfg, connectors.Gateway{Transport: fg}))
	}

	do := func(client *http.Client, method, url, body string) (int, string) {
		t.Helper()
		var r io.Reader
		if body != "" {
			r = strings.NewReader(body)
		}
		req, err := http.NewRequestWithContext(t.Context(), method, url, r)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode, string(b)
	}

	srv := startSidecar()
	client := srv.Client()

	// 1. Initial discovery works on v1 prefixes.
	if status, _ := do(client, http.MethodGet, srv.URL+"/readyz", ""); status != http.StatusNoContent {
		t.Fatalf("readyz = %d, want 204", status)
	}
	if status, body := do(client, http.MethodPost, srv.URL+turnsPath, turnBody("CODE")); status != http.StatusNotImplemented {
		t.Fatalf("initial turn = %d (%q), want 501", status, body)
	}

	// 2. Connector outage: readiness & local ops stay up while turns fail closed.
	fg.mu.Lock()
	fg.listStatus = http.StatusServiceUnavailable
	fg.listBody = "outage"
	fg.mu.Unlock()
	fg.resetCalls()

	if status, _ := do(client, http.MethodGet, srv.URL+"/readyz", ""); status != http.StatusNoContent {
		t.Fatalf("readyz during outage = %d, want 204", status)
	}
	if status, _ := do(client, http.MethodGet, srv.URL+turnsPath+"/turn-1/result", ""); status != http.StatusNotFound {
		t.Fatalf("result during outage = %d, want 404", status)
	}
	if status, _ := do(client, http.MethodDelete, srv.URL+turnsPath+"/turn-1", ""); status != http.StatusNotFound {
		t.Fatalf("delete during outage = %d, want 404", status)
	}
	if status, _ := do(client, http.MethodPost, srv.URL+turnsPath+"/turn-1/cancel", ""); status != http.StatusNotFound {
		t.Fatalf("cancel during outage = %d, want 404", status)
	}
	if calls := fg.snapshotCalls(); len(calls) != 0 {
		t.Fatalf("local ops called gateway during outage: %v", calls)
	}
	if status, _ := do(client, http.MethodPost, srv.URL+turnsPath, turnBody("CODE")); status != http.StatusServiceUnavailable {
		t.Fatalf("turn during outage = %d, want 503", status)
	}

	// 3. Host rotates both Connectors to v2; running sidecar recovers on next turn with no credential push.
	fg.mu.Lock()
	fg.listStatus = http.StatusOK
	fg.listBody = `{"connections":[
		{"id":"oauth-bot","provider":"github","connection_type":"oauth","allowed":true,"gateway_base_url":"http://sprite.internal/v1/gateway/oauth-v2"},
		{"id":"git-bot","provider":"custom_api","connection_type":"api_key","allowed":true,"gateway_base_url":"http://sprite.internal/v1/gateway/git-v2"}
	]}`
	fg.userRoutes["/v1/gateway/oauth-v2/user"] = gatewayReply{status: http.StatusOK, body: `{"login":"helper-bot","id":99}`}
	fg.mu.Unlock()
	fg.resetCalls()

	if status, body := do(client, http.MethodPost, srv.URL+turnsPath, turnBody("CODE")); status != http.StatusNotImplemented {
		t.Fatalf("post-rotation turn = %d (%q), want 501", status, body)
	}
	wantV2 := []string{"GET /v1/gateway/list", "GET /v1/gateway/oauth-v2/user"}
	if got := fg.snapshotCalls(); !slices.Equal(got, wantV2) {
		t.Fatalf("post-rotation calls = %v, want %v", got, wantV2)
	}

	// 4. Sidecar restarts and host rotates again to v3; sidecar starts cleanly and rediscovers on turn.
	srv.Close()
	fg.mu.Lock()
	fg.listBody = `{"connections":[
		{"id":"oauth-bot","provider":"github","connection_type":"oauth","allowed":true,"gateway_base_url":"http://sprite.internal/v1/gateway/oauth-v3"},
		{"id":"git-bot","provider":"custom_api","connection_type":"api_key","allowed":true,"gateway_base_url":"http://sprite.internal/v1/gateway/git-v3"}
	]}`
	fg.userRoutes["/v1/gateway/oauth-v3/user"] = gatewayReply{status: http.StatusOK, body: `{"login":"HELPER-BOT","id":99}`}
	fg.mu.Unlock()
	fg.resetCalls()

	srv = startSidecar()
	defer srv.Close()
	client = srv.Client()

	if status, _ := do(client, http.MethodGet, srv.URL+"/readyz", ""); status != http.StatusNoContent {
		t.Fatalf("readyz after restart = %d, want 204", status)
	}
	if calls := fg.snapshotCalls(); len(calls) != 0 {
		t.Fatalf("startup/readyz should not call gateway: %v", calls)
	}
	if status, body := do(client, http.MethodPost, srv.URL+turnsPath, turnBody("REVIEW")); status != http.StatusNotImplemented {
		t.Fatalf("turn after restart = %d (%q), want 501", status, body)
	}
	wantV3 := []string{"GET /v1/gateway/list", "GET /v1/gateway/oauth-v3/user"}
	if got := fg.snapshotCalls(); !slices.Equal(got, wantV3) {
		t.Fatalf("post-restart calls = %v, want %v", got, wantV3)
	}

	assertDirEmpty(t, workspace)
}
