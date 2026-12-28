package github

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/connectors"
)

type fakeWorkerGateway struct {
	t           *testing.T
	mu          sync.Mutex
	listStatus  int
	listBody    string
	listErr     error
	listHeader  http.Header
	userRoutes  map[string]fakeResponse
	calls       []string
}

type fakeResponse struct {
	status int
	body   string
	header http.Header
	err    error
}

func newFakeWorkerGateway(t *testing.T) *fakeWorkerGateway {
	t.Helper()
	return &fakeWorkerGateway{
		t:          t,
		listStatus: http.StatusOK,
		listBody: `{"connections":[
			{"id":"oauth-bot","provider":"github","connection_type":"oauth","allowed":true,"gateway_base_url":"http://sprite.internal/v1/gateway/oauth-v1"},
			{"id":"git-bot","provider":"custom_api","connection_type":"api_key","allowed":true,"gateway_base_url":"http://sprite.internal/v1/gateway/git-v1"}
		]}`,
		userRoutes: map[string]fakeResponse{
			"/v1/gateway/oauth-v1/user": {status: http.StatusOK, body: `{"login":"Helper-Bot","id":99}`},
		},
	}
}

func (g *fakeWorkerGateway) RoundTrip(req *http.Request) (*http.Response, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if req.URL.Scheme != "http" || req.URL.Host != "sprite.internal" {
		g.t.Errorf("request bypassed internal gateway: %s", req.URL)
	}
	if len(req.Header.Values("Authorization")) > 0 || len(req.Header.Values("Proxy-Authorization")) > 0 {
		g.t.Errorf("outbound request included credentials: %v", req.Header)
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

	resp, ok := g.userRoutes[req.URL.Path]
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		fmt.Fprint(w, `{"message":"unexpected path"}`)
		return w.Result(), nil
	}
	if resp.err != nil {
		return nil, resp.err
	}
	for k, vals := range resp.header {
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(resp.status)
	fmt.Fprint(w, resp.body)
	return w.Result(), nil
}

func (g *fakeWorkerGateway) snapshotCalls() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.calls)
}

func (g *fakeWorkerGateway) resetCalls() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.calls = nil
}

func workerCfg() config.Worker {
	return config.Worker{
		GitHubBotLogin:       "helper-bot",
		GitHubOrgID:          42,
		GitHubAPIConnectorID: "oauth-bot",
		GitHubGitConnectorID: "git-bot",
	}
}

func TestConnectWorkerDiscoveryAndConditionalGit(t *testing.T) {
	fg := newFakeWorkerGateway(t)
	gw := connectors.Gateway{Transport: fg}

	access, err := ConnectWorker(t.Context(), gw, workerCfg(), true)
	if err != nil {
		t.Fatalf("ConnectWorker(needsGit=true) failed: %v", err)
	}
	if access.API == nil {
		t.Fatal("expected verified API client")
	}
	if access.GitBaseURL != "http://sprite.internal/v1/gateway/git-v1/" {
		t.Fatalf("GitBaseURL = %q, want trailing-slash gateway URL", access.GitBaseURL)
	}
	wantCalls := []string{"GET /v1/gateway/list", "GET /v1/gateway/oauth-v1/user"}
	if got := fg.snapshotCalls(); !slices.Equal(got, wantCalls) {
		t.Fatalf("calls = %v, want %v", got, wantCalls)
	}

	// Ensure WorkerAccess cannot serialize API or gateway details into JSON.
	raw, err := json.Marshal(access)
	if err != nil || string(raw) != "{}" {
		t.Fatalf("json.Marshal(WorkerAccess) = %q, %v; want {}", raw, err)
	}

	// API-only turns (NOTICE) must succeed even when Git Connector is unconfigured or restricted.
	fg.resetCalls()
	fg.listBody = `{"connections":[
		{"id":"oauth-bot","provider":"github","connection_type":"oauth","gateway_base_url":"http://sprite.internal/v1/gateway/oauth-v1"}
	],"restricted":[
		{"id":"git-bot","provider":"custom_api","connection_type":"api_key"}
	]}`
	apiOnlyCfg := workerCfg()
	apiOnlyCfg.GitHubGitConnectorID = ""
	access, err = ConnectWorker(t.Context(), gw, apiOnlyCfg, false)
	if err != nil {
		t.Fatalf("ConnectWorker(needsGit=false) failed: %v", err)
	}
	if access.API == nil || access.GitBaseURL != "" {
		t.Fatalf("unexpected API-only access: %+v", access)
	}
	// Even with GitHubGitConnectorID configured but restricted, needsGit=false still works.
	access, err = ConnectWorker(t.Context(), gw, workerCfg(), false)
	if err != nil || access.GitBaseURL != "" {
		t.Fatalf("needsGit=false with restricted git connector = %+v, %v", access, err)
	}
}

func TestConnectWorkerFailsClosedWithoutNetworkOnMissingConfig(t *testing.T) {
	fg := newFakeWorkerGateway(t)
	gw := connectors.Gateway{Transport: fg}

	for _, tc := range []struct {
		name     string
		cfg      config.Worker
		needsGit bool
	}{
		{"missing bot login", config.Worker{GitHubAPIConnectorID: "oauth-bot"}, false},
		{"missing API ID", config.Worker{GitHubBotLogin: "helper-bot", GitHubGitConnectorID: "git-bot"}, true},
		{"missing Git ID when needed", config.Worker{GitHubBotLogin: "helper-bot", GitHubAPIConnectorID: "oauth-bot"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fg.resetCalls()
			access, err := ConnectWorker(t.Context(), gw, tc.cfg, tc.needsGit)
			if err == nil || access != nil {
				t.Fatalf("expected failure, got %+v, %v", access, err)
			}
			if calls := fg.snapshotCalls(); len(calls) != 0 {
				t.Fatalf("expected zero network calls, got %v", calls)
			}
		})
	}
}

func TestConnectWorkerFailsClosed(t *testing.T) {
	const sentinel = "ghp_secret_sentinel_value"
	for _, tc := range []struct {
		name     string
		needsGit bool
		setup    func(*fakeWorkerGateway)
	}{
		{
			name:     "discovery network outage",
			needsGit: true,
			setup: func(fg *fakeWorkerGateway) {
				fg.listErr = errors.New("dial tcp: " + sentinel)
			},
		},
		{
			name:     "discovery 503 outage",
			needsGit: true,
			setup: func(fg *fakeWorkerGateway) {
				fg.listStatus = http.StatusServiceUnavailable
				fg.listBody = sentinel
			},
		},
		{
			name:     "discovery redirect",
			needsGit: false,
			setup: func(fg *fakeWorkerGateway) {
				fg.listStatus = http.StatusFound
				fg.listHeader = http.Header{"Location": {"https://api.github.com/?" + sentinel}}
			},
		},
		{
			name:     "missing OAuth connector",
			needsGit: false,
			setup: func(fg *fakeWorkerGateway) {
				fg.listBody = `{"connections":[{"id":"git-bot","provider":"custom_api","gateway_base_url":"http://sprite.internal/v1/gateway/git-v1"}]}`
			},
		},
		{
			name:     "restricted OAuth connector",
			needsGit: false,
			setup: func(fg *fakeWorkerGateway) {
				fg.listBody = `{"restricted":[{"id":"oauth-bot","provider":"github"}]}`
			},
		},
		{
			name:     "denied allowed=false OAuth connector",
			needsGit: false,
			setup: func(fg *fakeWorkerGateway) {
				fg.listBody = `{"connections":[{"id":"oauth-bot","provider":"github","allowed":false,"gateway_base_url":"http://sprite.internal/v1/gateway/oauth-v1"}]}`
			},
		},
		{
			name:     "ambiguous duplicate OAuth connector",
			needsGit: false,
			setup: func(fg *fakeWorkerGateway) {
				fg.listBody = `{"connections":[
					{"id":"oauth-bot","provider":"github","gateway_base_url":"http://sprite.internal/v1/gateway/oauth-v1"},
					{"id":"oauth-bot","provider":"github","gateway_base_url":"http://sprite.internal/v1/gateway/oauth-v2"}
				]}`
			},
		},
		{
			name:     "missing Git connector when needed",
			needsGit: true,
			setup: func(fg *fakeWorkerGateway) {
				fg.listBody = `{"connections":[{"id":"oauth-bot","provider":"github","gateway_base_url":"http://sprite.internal/v1/gateway/oauth-v1"}]}`
			},
		},
		{
			name:     "restricted Git connector when needed",
			needsGit: true,
			setup: func(fg *fakeWorkerGateway) {
				fg.listBody = `{"connections":[{"id":"oauth-bot","provider":"github","gateway_base_url":"http://sprite.internal/v1/gateway/oauth-v1"}],
					"restricted":[{"id":"git-bot","provider":"custom_api"}]}`
			},
		},
		{
			name:     "Git connector wrong provider",
			needsGit: true,
			setup: func(fg *fakeWorkerGateway) {
				fg.listBody = `{"connections":[
					{"id":"oauth-bot","provider":"github","gateway_base_url":"http://sprite.internal/v1/gateway/oauth-v1"},
					{"id":"git-bot","provider":"github","gateway_base_url":"http://sprite.internal/v1/gateway/git-v1"}
				]}`
			},
		},
		{
			name:     "identical OAuth and Git gateway URLs",
			needsGit: true,
			setup: func(fg *fakeWorkerGateway) {
				fg.listBody = `{"connections":[
					{"id":"oauth-bot","provider":"github","gateway_base_url":"http://sprite.internal/v1/gateway/shared"},
					{"id":"git-bot","provider":"custom_api","gateway_base_url":"http://sprite.internal/v1/gateway/shared/"}
				]}`
			},
		},
		{
			name:     "external Git gateway URL",
			needsGit: true,
			setup: func(fg *fakeWorkerGateway) {
				fg.listBody = `{"connections":[
					{"id":"oauth-bot","provider":"github","gateway_base_url":"http://sprite.internal/v1/gateway/oauth-v1"},
					{"id":"git-bot","provider":"custom_api","gateway_base_url":"https://github.com/org"}
				]}`
			},
		},
		{
			name:     "wrong account on GET /user",
			needsGit: true,
			setup: func(fg *fakeWorkerGateway) {
				fg.userRoutes["/v1/gateway/oauth-v1/user"] = fakeResponse{
					status: http.StatusOK,
					body:   `{"login":"other-user-` + sentinel + `"}`,
				}
			},
		},
		{
			name:     "empty login on GET /user",
			needsGit: false,
			setup: func(fg *fakeWorkerGateway) {
				fg.userRoutes["/v1/gateway/oauth-v1/user"] = fakeResponse{
					status: http.StatusOK,
					body:   `{"id":99}`,
				}
			},
		},
		{
			name:     "unauthorized GET /user",
			needsGit: true,
			setup: func(fg *fakeWorkerGateway) {
				fg.userRoutes["/v1/gateway/oauth-v1/user"] = fakeResponse{
					status: http.StatusUnauthorized,
					body:   `{"message":"bad credentials ` + sentinel + `"}`,
				}
			},
		},
		{
			name:     "redirect on GET /user",
			needsGit: false,
			setup: func(fg *fakeWorkerGateway) {
				fg.userRoutes["/v1/gateway/oauth-v1/user"] = fakeResponse{
					status: http.StatusFound,
					header: http.Header{"Location": {"https://api.github.com/user?" + sentinel}},
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fg := newFakeWorkerGateway(t)
			tc.setup(fg)
			access, err := ConnectWorker(t.Context(), connectors.Gateway{Transport: fg}, workerCfg(), tc.needsGit)
			if err == nil || access != nil {
				t.Fatalf("expected failure, got %+v, %v", access, err)
			}
			if strings.Contains(err.Error(), sentinel) {
				t.Fatalf("error leaked sensitive content: %v", err)
			}
		})
	}
}

func TestConnectWorkerHostRotationRecovery(t *testing.T) {
	fg := newFakeWorkerGateway(t)
	gw := connectors.Gateway{Transport: fg}

	// First turn succeeds on v1 prefixes.
	first, err := ConnectWorker(t.Context(), gw, workerCfg(), true)
	if err != nil {
		t.Fatalf("initial connect failed: %v", err)
	}
	if first.GitBaseURL != "http://sprite.internal/v1/gateway/git-v1/" {
		t.Fatalf("initial GitBaseURL = %q", first.GitBaseURL)
	}

	// Outage / revoked token on v1 fails closed.
	fg.userRoutes["/v1/gateway/oauth-v1/user"] = fakeResponse{status: http.StatusUnauthorized, body: `{"message":"revoked"}`}
	if _, err := ConnectWorker(t.Context(), gw, workerCfg(), true); err == nil {
		t.Fatal("expected failure during rotation outage")
	}

	// Host rotates both Connectors to v2 prefixes; next turn rediscovers without credential push.
	fg.resetCalls()
	fg.listBody = `{"connections":[
		{"id":"oauth-bot","provider":"github","connection_type":"oauth","allowed":true,"gateway_base_url":"http://sprite.internal/v1/gateway/oauth-v2"},
		{"id":"git-bot","provider":"custom_api","connection_type":"api_key","allowed":true,"gateway_base_url":"http://sprite.internal/v1/gateway/git-v2/"}
	]}`
	fg.userRoutes["/v1/gateway/oauth-v2/user"] = fakeResponse{status: http.StatusOK, body: `{"login":"helper-bot","id":99}`}

	rotated, err := ConnectWorker(t.Context(), gw, workerCfg(), true)
	if err != nil {
		t.Fatalf("post-rotation connect failed: %v", err)
	}
	if rotated.GitBaseURL != "http://sprite.internal/v1/gateway/git-v2/" {
		t.Fatalf("rotated GitBaseURL = %q", rotated.GitBaseURL)
	}
	wantCalls := []string{"GET /v1/gateway/list", "GET /v1/gateway/oauth-v2/user"}
	if got := fg.snapshotCalls(); !slices.Equal(got, wantCalls) {
		t.Fatalf("post-rotation calls = %v, want %v", got, wantCalls)
	}
}
