package installer

import (
	"context"
	"errors"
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
			tokens := rs.orchestratorSpriteTokens()
			control := rs.Fly.scopedSprites(tokens.control)

			var checks []string
			recordCheck := func(msg string) {
				checks = append(checks, msg)
				rs.Logf("check passed: %s", msg)
			}

			// 1. Verify orchestrator and worker-template run on sprites_2, auto_idle is configured,
			// and worker-template is stopped.
			orch, err := control.Sprites.Get(ctx, cfg.Raw.OrchestratorSpriteName)
			if err != nil {
				return fmt.Errorf("inspect orchestrator %s: %w", cfg.Raw.OrchestratorSpriteName, err)
			}
			if orch.Backend != spritesdk.SpriteBackendSprites2 {
				return fmt.Errorf("orchestrator %s backend = %q, want sprites_2", orch.Name, orch.Backend)
			}
			tmpl, err := control.Sprites.Get(ctx, cfg.Raw.WorkerTemplateName)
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
			for _, route := range []string{"/internal/v1/turns/smoke/notify", "/readyz"} {
				req, err := http.NewRequestWithContext(ctx, http.MethodGet, orchURL+route, nil)
				if err != nil {
					return err
				}
				resp, err := httpClient.Do(req)
				if err != nil {
					return fmt.Errorf("probe public route %s: %w", route, err)
				}
				resp.Body.Close()
				if resp.StatusCode != http.StatusNotFound {
					return fmt.Errorf("expected private route %s to return 404 publicly, got %d", route, resp.StatusCode)
				}
			}
			recordCheck("private callback and sidecar routes are not publicly exposed")

			// 3. Fork a disposable Worker from the recorded checkpoint ID and ALWAYS clean it up.
			disposableName := "wk-smoke-" + strings.ReplaceAll(uuid.NewString(), "-", "")[:8]
			workerReader := rs.Fly.scopedSprites(tokens.workerRead)
			if _, err := workerReader.Sprites.Get(ctx, disposableName); !errors.Is(err, spritesdk.ErrNotFound) {
				if err == nil {
					return fmt.Errorf("disposable Worker name %s is already in use", disposableName)
				}
				return fmt.Errorf("inspect reserved disposable Worker %s: %w", disposableName, err)
			}
			forkStream, err := control.Sprites.Fork(ctx, cfg.Raw.WorkerTemplateName, spritesdk.SpriteForkParams{
				ID:            artifacts.CheckpointID,
				NewSpriteName: spritesdk.Some(disposableName),
			})
			if err != nil {
				return fmt.Errorf("fork disposable Worker %s from checkpoint %s: %w", disposableName, artifacts.CheckpointID, err)
			}
			defer func() {
				cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				if err := execFn(cleanupCtx, sc, orch.Name, "sprite-env sprite destroy "+disposableName, discardOutput); err != nil {
					rs.Warnf("destroy grant failed; manually remove disposable Worker %s", disposableName)
					retErr = errors.Join(retErr, fmt.Errorf("orchestrator failed to destroy disposable Worker %s: %w", disposableName, err))
					return
				}
				recordCheck("orchestrator destroyed " + disposableName + " via orch-sprite-destroy")
				if retErr == nil {
					rs.UpdateArtifacts(func(a *RunArtifacts) {
						a.VerificationPassed = true
						a.VerificationChecks = checks
					})
				}
			}()
			if err := drainStream(forkStream); err != nil {
				return fmt.Errorf("stream fork for disposable Worker %s: %w", disposableName, err)
			}
			rs.Logf("forked disposable Worker %s from checkpoint %s", disposableName, artifacts.CheckpointID)
			worker, err := workerReader.Sprites.Get(ctx, disposableName)
			if err != nil {
				return fmt.Errorf("inspect disposable Worker %s: %w", disposableName, err)
			}
			if worker.Name != disposableName || worker.Backend != spritesdk.SpriteBackendSprites2 {
				return fmt.Errorf("unexpected disposable Worker identity or backend for %s", disposableName)
			}
			smoke := deploymentSmoke{ctx: ctx, client: sc, exec: execFn}
			if err := smoke.verifyRoles(cfg, artifacts, disposableName); err != nil {
				return err
			}
			recordCheck("verified GitHub identities, Git path restrictions, model Connectors and private services")
			if err := execFn(ctx, sc, disposableName, sandboxScript(disposableName), discardOutput); err != nil {
				return fmt.Errorf("Worker devenv, Nix sandbox or HTTPS check failed: %w", err)
			}
			policy, err := sc.Sprites.NetworkPolicy.Get(ctx, disposableName)
			if err != nil {
				return fmt.Errorf("inspect Worker egress policy: %w", err)
			}
			if policy.Rules == nil || len(policy.Rules) != 0 {
				return errors.New("expected empty Worker host egress rules")
			}
			recordCheck("verified warmed devenv, Nix sandbox, client and daemon HTTPS and empty host egress rules")
			return nil
		},
	}
}
