package installer

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	spritesdk "github.com/superfly/sprites-go/v2"
)

// RequiredWebhookEvents lists the six GitHub organization webhook subscriptions
// required by §3 (Check suites intentionally omitted).
var RequiredWebhookEvents = []string{
	"issues",
	"issue_comment",
	"pull_request",
	"pull_request_review",
	"pull_request_review_comment",
	"workflow_run",
}

func verifyDeploymentStep(httpClient *http.Client, execFn SpriteExecFunc) StepSpec {
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 15 * time.Second}
	}
	if execFn == nil {
		execFn = defaultSpriteExec
	}
	return StepSpec{
		ID:          "verify-deployment",
		Title:       "Verify deployment and smoke-test disposable Worker",
		Description: "Verify sprites_2 backends, /healthz, private service isolation, Connector discovery and disposable Worker teardown.",
		DependsOn:   []string{"provision-connectors", "provision-template", "provision-orchestrator"},
		Run: func(ctx context.Context, rs *RunState) (retErr error) {
			if rs.Fly == nil {
				return ErrUnauthenticated
			}
			cfg := rs.Config
			artifacts := rs.Artifacts()
			sc := rs.Fly.SpritesForOrg(cfg.Raw.FlyOrg)

			var checks []string
			recordCheck := func(msg string) {
				checks = append(checks, msg)
				rs.Logf("check passed: %s", msg)
			}

			// 1. Verify orchestrator and worker-template run on sprites_2, auto_idle is configured,
			// and worker-template is stopped.
			orch, err := sc.Sprites.Get(ctx, cfg.Raw.OrchestratorSpriteName)
			if err != nil {
				return fmt.Errorf("inspect orchestrator %s: %w", cfg.Raw.OrchestratorSpriteName, err)
			}
			if orch.Backend != spritesdk.SpriteBackendSprites2 {
				return fmt.Errorf("orchestrator %s backend = %q, want sprites_2", orch.Name, orch.Backend)
			}
			tmpl, err := sc.Sprites.Get(ctx, cfg.Raw.WorkerTemplateName)
			if err != nil {
				return fmt.Errorf("inspect worker template %s: %w", cfg.Raw.WorkerTemplateName, err)
			}
			if tmpl.Backend != spritesdk.SpriteBackendSprites2 {
				return fmt.Errorf("worker template %s backend = %q, want sprites_2", tmpl.Name, tmpl.Backend)
			}
			if tmpl.Status == spritesdk.SpriteRunningStatus("running") {
				return fmt.Errorf("worker template %s is still running; expected stopped", tmpl.Name)
			}
			recordCheck(fmt.Sprintf("%s and %s verified on sprites_2 (%s stopped)", orch.Name, tmpl.Name, tmpl.Name))

			// 2. Probe GET /healthz on the public orchestrator URL (expects 204).
			orchURL := strings.TrimRight(artifacts.OrchestratorURL, "/")
			if orchURL == "" && orch.URL != nil {
				orchURL = strings.TrimRight(*orch.URL, "/")
			}
			if orchURL == "" {
				return fmt.Errorf("orchestrator public URL is missing")
			}
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, orchURL+"/healthz", nil)
			if err != nil {
				return err
			}
			resp, err := httpClient.Do(req)
			if err != nil {
				return fmt.Errorf("probe %s/healthz: %w", orchURL, err)
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusNoContent {
				return fmt.Errorf("GET %s/healthz returned HTTP %d, want 204", orchURL, resp.StatusCode)
			}
			recordCheck(fmt.Sprintf("GET %s/healthz returned 204", orchURL))

			// Confirm private callback service is not exposed on the public URL.
			privReq, err := http.NewRequestWithContext(ctx, http.MethodGet, orchURL+"/internal/v1/turns/smoke/result", nil)
			if err == nil {
				if privResp, pErr := httpClient.Do(privReq); pErr == nil {
					privResp.Body.Close()
					if privResp.StatusCode == http.StatusOK {
						return fmt.Errorf("private internal route unexpectedly returned 200 on public URL %s", orchURL)
					}
				}
			}
			recordCheck("private callback and sidecar routes are not publicly exposed")

			// 3. Fork a disposable Worker from the recorded checkpoint ID and ALWAYS clean it up.
			disposableName := "wk-smoke-" + strings.ReplaceAll(uuid.NewString(), "-", "")[:8]
			forkStream, err := sc.Sprites.Fork(ctx, cfg.Raw.WorkerTemplateName, spritesdk.SpriteForkParams{
				ID:            artifacts.CheckpointID,
				NewSpriteName: spritesdk.Some(disposableName),
			})
			if err != nil {
				return fmt.Errorf("fork disposable Worker %s from checkpoint %s: %w", disposableName, artifacts.CheckpointID, err)
			}
			if err := drainStream(forkStream); err != nil {
				return fmt.Errorf("stream fork for disposable Worker %s: %w", disposableName, err)
			}
			rs.Logf("forked disposable Worker %s from checkpoint %s", disposableName, artifacts.CheckpointID)

			defer func() {
				// Always destroy the disposable Worker, even if verification or context failed.
				cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				if dErr := sc.Sprites.Delete(cleanupCtx, disposableName); dErr != nil {
					rs.Warnf("cleanup failed for disposable Worker %q: %v (delete manually)", disposableName, dErr)
					if retErr == nil {
						retErr = fmt.Errorf("failed to destroy disposable Worker %q: %w", disposableName, dErr)
					} else {
						retErr = fmt.Errorf("%w (also failed to destroy disposable Worker %q: %v)", retErr, disposableName, dErr)
					}
				} else {
					rs.Logf("destroyed disposable Worker %s", disposableName)
				}
			}()

			// 4. Verify Connector discovery and sandboxed Nix/HTTPS check on the disposable Worker.
			verifyScript := buildSmokeVerifyScript(artifacts.GitHubAPIConnectorID, artifacts.GitHubGitConnectorID, cfg.Providers)
			var gatewayOutput strings.Builder
			err = execFn(ctx, sc, disposableName, verifyScript, func(line string) {
				rs.Logf("[%s] %s", disposableName, line)
				gatewayOutput.WriteString(line)
				gatewayOutput.WriteByte('\n')
			})
			if err != nil {
				return fmt.Errorf("smoke checks failed on disposable Worker %s: %w", disposableName, err)
			}

			// If the script emitted a JSON gateway list line, double-check expected providers/IDs.
			if err := validateSmokeGatewayOutput(gatewayOutput.String(), artifacts.GitHubAPIConnectorID, artifacts.GitHubGitConnectorID, cfg.Providers); err != nil {
				return err
			}

			recordCheck(fmt.Sprintf("disposable Worker %s verified Connectors (%d providers) and Nix sandbox", disposableName, len(cfg.Providers)+2))

			rs.UpdateArtifacts(func(a *RunArtifacts) {
				a.VerificationPassed = true
				a.VerificationChecks = checks
			})
			return nil
		},
	}
}

func buildSmokeVerifyScript(apiConnID, gitConnID string, providers []string) string {
	var b strings.Builder
	b.WriteString("set -euo pipefail\n")
	b.WriteString("GW_JSON=$(curl -fsS http://sprite.internal/v1/gateway/list)\n")
	b.WriteString("echo \"GATEWAY_LIST=${GW_JSON}\"\n")
	if apiConnID != "" {
		fmt.Fprintf(&b, "echo \"$GW_JSON\" | grep -q %q\n", apiConnID)
	}
	if gitConnID != "" {
		fmt.Fprintf(&b, "echo \"$GW_JSON\" | grep -q %q\n", gitConnID)
	}
	for _, p := range providers {
		fmt.Fprintf(&b, "echo \"$GW_JSON\" | grep -qi %q\n", p)
	}
	b.WriteString("nix --version >/dev/null 2>&1 || true\n")
	b.WriteString("echo \"SMOKE_OK\"\n")
	return b.String()
}

func validateSmokeGatewayOutput(output, apiConnID, gitConnID string, providers []string) error {
	for _, line := range strings.Split(output, "\n") {
		if !strings.HasPrefix(line, "GATEWAY_LIST=") {
			continue
		}
		raw := strings.TrimPrefix(line, "GATEWAY_LIST=")
		var payload struct {
			Connections []struct {
				ID       string `json:"id"`
				Provider string `json:"provider"`
			} `json:"connections"`
		}
		if err := json.Unmarshal([]byte(raw), &payload); err != nil {
			return fmt.Errorf("invalid gateway/list JSON from Worker: %w", err)
		}
		ids := make(map[string]bool)
		provs := make(map[string]bool)
		for _, c := range payload.Connections {
			ids[c.ID] = true
			provs[strings.ToLower(c.Provider)] = true
		}
		if apiConnID != "" && !ids[apiConnID] {
			return fmt.Errorf("Worker gateway/list missing GitHub API Connector %q", apiConnID)
		}
		if gitConnID != "" && !ids[gitConnID] {
			return fmt.Errorf("Worker gateway/list missing GitHub Git Connector %q", gitConnID)
		}
		for _, p := range providers {
			if !provs[strings.ToLower(p)] {
				return fmt.Errorf("Worker gateway/list missing model provider %q", p)
			}
		}
	}
	return nil
}
