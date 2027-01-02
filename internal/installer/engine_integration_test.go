//go:build integration

package installer

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestSSEStreamAndReconnectSnapshotReplay(t *testing.T) {
	srv, err := NewServer(Options{
		Port:             0,
		CSRFToken:        "csrf-sse",
		GitHubAPIBaseURL: readyGitHub(t).URL,
		CredentialDetector: CredentialDetector{
			LookupEnv: func(k string) (string, bool) {
				if k == "FLY_API_TOKEN" {
					return "fm2_sse_token", true
				}
				return "", false
			},
		},
		StepSpecs: func(ValidatedConfig) []StepSpec {
			return []StepSpec{
				{
					ID:    "only-step",
					Title: "Only Step",
					Run: func(_ context.Context, rs *RunState) error {
						rs.Logf("hello sse")
						return nil
					},
				},
			}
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

	body, _ := json.Marshal(sampleValidInstallConfig())
	req, _ := http.NewRequest(http.MethodPost, baseURL+"/api/runs", strings.NewReader(string(body)))
	req.Header.Set("Origin", baseURL)
	req.Header.Set(csrfHeaderName, "csrf-sse")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /api/runs: %v", err)
	}
	var started RunSnapshot
	_ = json.NewDecoder(resp.Body).Decode(&started)
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST /api/runs status = %d, want 202", resp.StatusCode)
	}

	// Wait for completion, then reconnect to SSE and verify snapshot replay includes logs.
	waitForRunDone(t, srv.engine, started.ID)

	sseResp, err := http.Get(baseURL + "/api/runs/" + started.ID + "/events")
	if err != nil {
		t.Fatalf("GET SSE: %v", err)
	}
	defer sseResp.Body.Close()
	if ct := sseResp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("SSE Content-Type = %q, want text/event-stream", ct)
	}

	scanner := bufio.NewScanner(sseResp.Body)
	var sawSnapshot bool
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "data: ") {
			var ev ProgressEvent
			if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ev); err != nil {
				t.Fatalf("unmarshal SSE data: %v", err)
			}
			if ev.Type == "snapshot" && ev.Snapshot != nil && ev.Snapshot.Status == RunSucceeded {
				if len(ev.Snapshot.Steps) == 1 && len(ev.Snapshot.Steps[0].Logs) == 1 && ev.Snapshot.Steps[0].Logs[0].Message == "hello sse" {
					sawSnapshot = true
				}
			}
		}
	}
	if !sawSnapshot {
		t.Fatalf("did not receive replayed snapshot with logs over SSE")
	}
}
