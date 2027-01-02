package sprites

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
)

type fakeSpriteRecord struct {
	Name         string   `json:"name"`
	Organization string   `json:"organization"`
	Backend      string   `json:"backend"`
	Labels       []string `json:"labels"`
	Status       string   `json:"status"`
}

type fakeControlPlane struct {
	t *testing.T

	mu            sync.Mutex
	sprites       map[string]fakeSpriteRecord
	expectedToken string
	forkCount     int
	dropForkResp  bool
	onFork        func(template, checkpointID, newName string)
	calls         []string
}

func newFakeControlPlane(t *testing.T) *fakeControlPlane {
	t.Helper()
	return &fakeControlPlane{
		t:             t,
		expectedToken: "scoped-sprites-token",
		sprites: map[string]fakeSpriteRecord{
			"orchestrator": {
				Name: "orchestrator", Organization: "my-org", Backend: "sprites_2",
				Labels: []string{"role=orchestrator"}, Status: "running",
			},
			"worker-template": {
				Name: "worker-template", Organization: "my-org", Backend: "sprites_2",
				Labels: []string{"role=worker"}, Status: "cold",
			},
		},
	}
}

func (f *fakeControlPlane) RoundTrip(req *http.Request) (*http.Response, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if req.URL.Scheme != "https" || req.URL.Host != "api.sprites.dev" || !strings.HasPrefix(req.URL.Path, "/v1/") {
		f.t.Errorf("request outside api.sprites.dev/v1: %s", req.URL)
	}
	if got := req.Header.Get("Sprites-Api-Version"); got != "2026-12-01" {
		f.t.Errorf("Sprites-Api-Version = %q, want 2026-12-01", got)
	}
	path := strings.TrimPrefix(req.URL.Path, "/v1/sprites/")
	wantToken := f.expectedToken
	if req.Method == http.MethodGet && strings.HasPrefix(path, "wk-") {
		wantToken = "worker-read-token"
	}
	if req.Header.Get("Authorization") != "Bearer "+wantToken {
		return jsonResp(http.StatusForbidden, `{"error":"wrong token for Sprite operation"}`), nil
	}
	f.calls = append(f.calls, req.Method+" "+req.URL.Path)
	if req.Method == http.MethodGet && !strings.Contains(path, "/") {
		rec, ok := f.sprites[path]
		if !ok {
			return jsonResp(http.StatusNotFound, `{"error":"not found"}`), nil
		}
		b, _ := json.Marshal(rec)
		return jsonResp(http.StatusOK, string(b)), nil
	}

	if req.Method == http.MethodPost && strings.HasSuffix(path, "/fork") {
		tmpl := strings.TrimSuffix(path, "/fork")
		var params struct {
			ID            string `json:"id"`
			NewSpriteName string `json:"new_sprite_name"`
		}
		if err := json.NewDecoder(req.Body).Decode(&params); err != nil {
			return jsonResp(http.StatusBadRequest, `{"error":"bad json"}`), nil
		}
		f.forkCount++
		if f.onFork != nil {
			f.onFork(tmpl, params.ID, params.NewSpriteName)
		}
		created := fakeSpriteRecord{
			Name:         params.NewSpriteName,
			Organization: "my-org",
			Backend:      "sprites_2",
			Labels:       []string{"role=worker"},
			Status:       "cold",
		}
		f.sprites[params.NewSpriteName] = created
		if f.dropForkResp {
			return nil, errors.New("connection reset after server created fork")
		}
		ev := `{"type":"fork","sprite_name":"` + params.NewSpriteName + `"}` + "\n"
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {"application/x-ndjson"}},
			Body:       io.NopCloser(strings.NewReader(ev)),
		}, nil
	}

	return jsonResp(http.StatusNotFound, `{"error":"unknown route"}`), nil
}

func jsonResp(status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": {"application/json"}},
		Body:       io.NopCloser(bytes.NewBufferString(body)),
	}
}
