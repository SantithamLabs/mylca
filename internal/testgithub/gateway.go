// Package testgithub provides a local transport for the Sprite gateway and GitHub SDK.
package testgithub

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/dkh/mylca/internal/config"
)

const gatewayPrefix = "/v1/gateway/oauth-bot/"
const Discovery = `{"connections":[{"id":"oauth-bot","provider":"github","connection_type":"oauth","gateway_base_url":"http://sprite.internal/v1/gateway/oauth-bot"}]}`
const Upstream = `{"id":12,"name":"current","owner":{"type":"Organization","id":42,"login":"org"},
	"visibility":"private","default_branch":"trunk","permissions":{"pull":true,"push":false}}`
const Fork = `{"id":44,"name":"current","owner":{"login":"HELPER","id":99},"parent":{"id":12},
	"visibility":"private","permissions":{"push":true},"default_branch":"trunk"}`

const Member = `{"state":"active","organization":{"id":42},"user":{"login":"maintainer","id":123}}`

// Exercise the real SDK and discovery paths without a network or credentials.
type Gateway struct {
	t          *testing.T
	BeforeFork func()
	Config     config.Config
	mu         sync.Mutex
	routes     map[string]string
	Calls      []string
	PostStatus int
}

func New(t *testing.T) *Gateway {
	t.Helper()
	return &Gateway{t: t, PostStatus: 202, Config: config.Config{
		GitHubBotLogin: "helper", GitHubOrgID: 42, GitHubAPIConnectorID: "oauth-bot", DefaultModel: "configured",
	}, routes: map[string]string{
		"list": Discovery, "user": `{"login":"Helper","id":99}`,
		"orgs/org/memberships/maintainer": Member,
		"repositories/12":                 Upstream, "repos/helper/current": Fork, "repositories/44": Fork,
		"repos/org/current/issues/1":               `{"number":1,"assignees":[{"login":"other"},{"login":"HELPER"}]}`,
		"repos/org/current/issues/2":               `{"number":2,"assignees":[{"login":"helper"}]}`,
		"repos/HELPER/current/git/ref/heads/trunk": `{"ref":"refs/heads/trunk","object":{"sha":"abc"}}`,
		"repos/HELPER/current/git/commits/abc":     `{"sha":"abc"}`,
	}}
}

// SetRoute changes the response for subsequent requests, including timed retries.
func (f *Gateway) SetRoute(key, response string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.routes[key] = response
}

func (f *Gateway) RoundTrip(req *http.Request) (*http.Response, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if req.URL.Scheme != "http" || req.URL.Host != "sprite.internal" || req.Header.Get("Authorization") != "" {
		f.t.Errorf("request outside the credential-free gateway: %s", req.URL)
	}
	key := strings.TrimPrefix(req.URL.Path, gatewayPrefix)
	if req.URL.Path == "/v1/gateway/list" {
		key = "list"
	} else if key == req.URL.Path {
		f.t.Errorf("missing gateway prefix: %s", req.URL)
	}
	w := httptest.NewRecorder()
	w.Header().Set("Content-Type", "application/json")
	if key == "user/repos" {
		q := req.URL.Query()
		if q.Get("visibility") != "public" || q.Get("affiliation") != "collaborator,organization_member" {
			f.t.Errorf("wrong grants query: %s", req.URL)
		}
		key += "/" + q.Get("page")
		if key == "user/repos/1" && f.routes["user/repos/2"] != "" {
			w.Header().Set("Link", `<https://api.github.com/user/repos?page=2>; rel="next"`)
		}
	}
	f.Calls = append(f.Calls, key)
	if key == "repos/org/current/forks" && req.Method == "POST" {
		var body map[string]any
		if err := json.NewDecoder(req.Body).Decode(&body); err != nil || len(body) != 0 {
			f.t.Errorf("fork body = %v, %v", body, err)
		}
		if f.BeforeFork != nil {
			f.BeforeFork()
		}
		if f.PostStatus == 0 {
			return nil, errors.New("lost response with private content")
		}
		w.WriteHeader(f.PostStatus)
		fmt.Fprint(w, `{"message":"private content"}`)
		return w.Result(), nil
	}
	body, ok := f.routes[key]
	if !ok || (req.Method != "GET" && !(key == "graphql" && req.Method == "POST")) {
		f.t.Errorf("unexpected gateway call %s %s", req.Method, key)
		return nil, errors.New("unexpected gateway call")
	}
	switch body {
	case "missing":
		w.WriteHeader(404)
	case "unavailable":
		w.WriteHeader(503)
	case "denied":
		w.WriteHeader(403)
	case "redirect":
		w.Header().Set("Location", "https://api.github.com/user")
		w.WriteHeader(302)
	default:
		fmt.Fprint(w, body)
	}
	return w.Result(), nil
}
