package installer

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"

	spritesdk "github.com/superfly/sprites-go/v2"
)

const (
	orchestratorStateDir     = "/var/lib/orchestrator"
	orchestratorStateDBPath  = "/var/lib/orchestrator/state.db"
	sweeperAutomationName    = "daily-sweeper"
	sweeperCronExpression    = "0 3 * * *"
	scopedSpritesTokenTTLSec = int64(30 * 24 * 3600) // 30 days
)

type desiredGrant struct {
	ID          string
	ServiceName string
	SourceLabel string
	TargetLabel string
	Description string
}

func requiredGrants() []desiredGrant {
	return []desiredGrant{
		{
			ID:          "orch-to-worker-sidecar",
			ServiceName: "sidecar",
			SourceLabel: "role=orchestrator",
			TargetLabel: "role=worker",
			Description: "Allow orchestrator to call private Worker sidecar (:8001)",
		},
		{
			ID:          "worker-to-orch-callback",
			ServiceName: "callback",
			SourceLabel: "role=worker",
			TargetLabel: "role=orchestrator",
			Description: "Allow Workers to notify private orchestrator callback (:8081)",
		},
		{
			ID:          "orch-sprite-fork",
			ServiceName: "sprite.fork",
			SourceLabel: "role=orchestrator",
			TargetLabel: "role=worker",
			Description: "Allow orchestrator to fork Worker Sprites from template checkpoint",
		},
		{
			ID:          "orch-sprite-destroy",
			ServiceName: "sprite.destroy",
			SourceLabel: "role=orchestrator",
			TargetLabel: "role=worker",
			Description: "Allow orchestrator to destroy dormant or closed Worker Sprites",
		},
	}
}

// OrchestratorEnv returns the runtime environment variables for glue-router on
// the orchestrator Sprite. It excludes GitHub PATs, Git Connector IDs, model
// provider keys and organization-admin Fly credentials.
func OrchestratorEnv(cfg ValidatedConfig, apiConnID, checkpointID, scopedSpritesToken string) map[string]string {
	r := cfg.Router
	return map[string]string{
		"GITHUB_ORG_ID":                 strconv.FormatInt(r.GitHubOrgID, 10),
		"GITHUB_BOT_LOGIN":              r.GitHubBotLogin,
		"GITHUB_API_CONNECTOR_ID":       apiConnID,
		"GITHUB_WEBHOOK_SECRET":         r.GitHubWebhookSecret,
		"FLY_ORG":                       cfg.Raw.FlyOrg,
		"ORCHESTRATOR_SPRITE_NAME":      cfg.Raw.OrchestratorSpriteName,
		"WORKER_TEMPLATE_NAME":          cfg.Raw.WorkerTemplateName,
		"WORKER_TEMPLATE_CHECKPOINT_ID": checkpointID,
		"SPRITES_API_TOKEN":             scopedSpritesToken,
		"DEFAULT_MODEL":                 cfg.Catalog.Default,
		"STATE_DB_PATH":                 orchestratorStateDBPath,
		"IDLE_TIMEOUT_MS":               strconv.FormatInt(r.IdleTimeoutMS, 10),
		"LEASE_TTL":                     r.LeaseTTL.String(),
		"LEASE_RENEW_EVERY":             r.LeaseRenewEvery.String(),
		"MAX_CONCURRENT_WORKERS":        strconv.FormatInt(r.MaxConcurrentWorkers, 10),
		"FLY_MONTHLY_BUDGET_CENTS":      strconv.FormatInt(r.FlyMonthlyBudgetCents, 10),
		"TURN_TIMEOUT":                  r.TurnTimeout.String(),
		"REVIEW_COALESCE_WINDOW":        r.ReviewCoalesceWindow.String(),
		"MAX_CI_FIX_ATTEMPTS":           strconv.FormatInt(r.MaxCIFixAttempts, 10),
		"INACTIVE_WORKER_TTL":           r.InactiveWorkerTTL.String(),
	}
}

func provisionOrchestratorStep(execFn SpriteExecFunc) StepSpec {
	if execFn == nil {
		execFn = defaultSpriteExec
	}
	return StepSpec{
		ID:          "provision-orchestrator",
		Title:       "Provision orchestrator Sprite, grants and daily sweeper",
		Description: "Configure orchestrator on sprites_2, mint scoped token, set up webhook/callback services, grants and cron sweeper.",
		DependsOn:   []string{"provision-connectors", "provision-template"},
		Run: func(ctx context.Context, rs *RunState) error {
			if rs.Fly == nil {
				return ErrUnauthenticated
			}
			cfg := rs.Config
			orchName := cfg.Raw.OrchestratorSpriteName
			tmplName := cfg.Raw.WorkerTemplateName
			sc := rs.Fly.SpritesForOrg(cfg.Raw.FlyOrg)
			artifacts := rs.Artifacts()

			if artifacts.CheckpointID == "" {
				return errors.New("worker template checkpoint ID is missing from run state")
			}

			autoIdleWarm := spritesdk.AutoIdleModeWarm
			autoIdle := spritesdk.AutoIdle{AutoIdleMode: &autoIdleWarm}

			// 1. Create or update orchestrator Sprite on sprites_2 without wiping state.
			var orchResp *spritesdk.SpriteResponse
			existing, err := sc.Sprites.Get(ctx, orchName)
			if err != nil {
				if !errors.Is(err, spritesdk.ErrNotFound) {
					return fmt.Errorf("inspect orchestrator %s: %w", orchName, err)
				}
				rs.Logf("creating orchestrator Sprite %q (role=orchestrator, auto_idle=%dms)", orchName, cfg.Router.IdleTimeoutMS)
				created, cErr := sc.Sprites.Create(ctx, spritesdk.SpriteCreateParams{
					Name:   orchName,
					Labels: spritesdk.Some([]string{"role=orchestrator"}),
					Start:  spritesdk.Some(true),
					URLSettings: spritesdk.URLSettingsRequest{
						Auth: spritesdk.URLAuth("public"),
					},
					Config: spritesdk.SpriteConfigParams{
						AutoIdle:      autoIdle,
						IdleTimeoutMs: spritesdk.Some(cfg.Router.IdleTimeoutMS),
					},
				})
				if cErr != nil {
					return fmt.Errorf("create orchestrator %s: %w", orchName, cErr)
				}
				orchResp = created
			} else {
				if existing.Backend != "" && existing.Backend != spritesdk.SpriteBackendSprites2 {
					return fmt.Errorf("orchestrator %q runs on %q; sprites_2 is required", orchName, existing.Backend)
				}
				rs.Logf("updating existing sprites_2 orchestrator %q (preserving %s)", orchName, orchestratorStateDBPath)
				updated, uErr := sc.Sprites.Update(ctx, orchName, spritesdk.SpriteUpdateParams{
					Labels: spritesdk.Some([]string{"role=orchestrator"}),
					Config: spritesdk.SpriteConfigParams{
						AutoIdle:      autoIdle,
						IdleTimeoutMs: spritesdk.Some(cfg.Router.IdleTimeoutMS),
					},
				})
				if uErr != nil {
					return fmt.Errorf("update orchestrator %s: %w", orchName, uErr)
				}
				orchResp = updated
			}

			// Ensure persistent storage directory exists without modifying existing state.db.
			logLine := func(line string) { rs.Logf("%s", line) }
			if err := execFn(ctx, sc, orchName, "mkdir -p "+orchestratorStateDir, logLine); err != nil {
				return fmt.Errorf("prepare persistent storage on %s: %w", orchName, err)
			}

			// Upload optional glue-router binary.
			if binPath := strings.TrimSpace(cfg.Raw.GlueRouterBinaryPath); binPath != "" {
				f, oErr := os.Open(binPath)
				if oErr != nil {
					return fmt.Errorf("open glue-router binary %s: %w", binPath, oErr)
				}
				_, wErr := sc.Sprites.Files.Write(ctx, orchName, spritesdk.FileWriteParams{
					Path:         "/usr/local/bin/glue-router",
					Mode:         spritesdk.Some("0755"),
					MkdirParents: spritesdk.Some(true),
				}, f)
				_ = f.Close()
				if wErr != nil {
					return fmt.Errorf("upload glue-router binary: %w", wErr)
				}
				rs.Logf("uploaded /usr/local/bin/glue-router")
			}

			// 2. Mint short-lived scoped SPRITES_API_TOKEN (read, fork, create in template/Worker namespace).
			scopedToken := rs.ScopedSpritesToken()
			if scopedToken == "" {
				tokResp, tErr := sc.Tokens.Create(ctx, spritesdk.TokenCreateParams{
					Description: spritesdk.Some("mylca orchestrator scoped fork/read/create token"),
					TTL:         spritesdk.Some(scopedSpritesTokenTTLSec),
					Sprites: spritesdk.Some(spritesdk.TokenSprites{
						tmplName: {spritesdk.TokenActionRead, spritesdk.TokenAction("fork")},
						"wk-*":   {spritesdk.TokenActionRead, spritesdk.TokenAction("create")},
					}),
				})
				if tErr != nil {
					return fmt.Errorf("mint scoped SPRITES_API_TOKEN: %w", tErr)
				}
				scopedToken = tokResp.Token
				rs.SetScopedSpritesToken(scopedToken)
				rs.Logf("minted short-lived scoped SPRITES_API_TOKEN (id=%s, ttl=30d, actions=read/fork/create)", tokResp.ID)
			}

			// 3. Configure public webhook (:8080) and private callback (:8081) services.
			orchEnv := OrchestratorEnv(cfg, artifacts.GitHubAPIConnectorID, artifacts.CheckpointID, scopedToken)

			webhookStream, err := sc.Sprites.Services.Set(ctx, orchName, "webhook", spritesdk.ServiceDefinitionParams{
				Description:  spritesdk.Some("Public GitHub webhook receiver for glue-router (:8080)"),
				DesiredState: spritesdk.ServiceDesiredStateRunning,
				Restart:      spritesdk.ServiceRestartAlways,
				Endpoint: spritesdk.Some(spritesdk.ServiceEndpointParams{
					Port:     spritesdk.Some[int64](8080),
					Protocol: spritesdk.ServiceProtocolHTTP,
				}),
				Process: spritesdk.Some(spritesdk.ServiceProcessParams{
					Argv: spritesdk.Some([]string{"/usr/local/bin/glue-router"}),
					Cwd:  spritesdk.Some(orchestratorStateDir),
					Env:  spritesdk.Some(orchEnv),
				}),
			})
			if err != nil {
				return fmt.Errorf("configure orchestrator webhook service: %w", err)
			}
			if err := drainStream(webhookStream); err != nil {
				return fmt.Errorf("stream orchestrator webhook service: %w", err)
			}

			callbackStream, err := sc.Sprites.Services.Set(ctx, orchName, "callback", spritesdk.ServiceDefinitionParams{
				Description:  spritesdk.Some("Private Worker turn notification callback (:8081)"),
				DesiredState: spritesdk.ServiceDesiredStateRunning,
				Endpoint: spritesdk.Some(spritesdk.ServiceEndpointParams{
					Port:     spritesdk.Some[int64](8081),
					Protocol: spritesdk.ServiceProtocolHTTP,
				}),
			})
			if err != nil {
				return fmt.Errorf("configure orchestrator callback service: %w", err)
			}
			if err := drainStream(callbackStream); err != nil {
				return fmt.Errorf("stream orchestrator callback service: %w", err)
			}
			rs.Logf("configured public 'webhook' (:8080) and private 'callback' (:8081) services")

			// 4. Reconcile the exact four directional Sprites 2 grants without duplicates.
			existingGrants := make(map[string]bool)
			grantPage, err := sc.ServiceGrants.List(ctx, spritesdk.ServiceGrantListParams{})
			if err != nil {
				return fmt.Errorf("list existing service grants: %w", err)
			}
			for _, g := range grantPage.Data {
				if g.ID != nil && *g.ID != "" {
					existingGrants[*g.ID] = true
				}
			}

			var appliedGrants []string
			for _, dg := range requiredGrants() {
				params := spritesdk.ServiceGrantParams{
					ID:          spritesdk.Some(dg.ID),
					ServiceName: spritesdk.Some(dg.ServiceName),
					Description: spritesdk.Some(dg.Description),
					Source: spritesdk.LabelSelectorParams{
						LabelsAll: spritesdk.Some([]string{dg.SourceLabel}),
					},
					Target: spritesdk.LabelSelectorParams{
						LabelsAll: spritesdk.Some([]string{dg.TargetLabel}),
					},
				}
				var gStream *spritesdk.Stream[spritesdk.ServiceGrantStreamEvent]
				if existingGrants[dg.ID] {
					gStream, err = sc.ServiceGrants.Replace(ctx, dg.ServiceName, dg.ID, params)
				} else {
					gStream, err = sc.ServiceGrants.Create(ctx, params)
				}
				if err != nil {
					return fmt.Errorf("reconcile grant %s: %w", dg.ID, err)
				}
				if err := drainStream(gStream); err != nil {
					return fmt.Errorf("stream grant %s: %w", dg.ID, err)
				}
				appliedGrants = append(appliedGrants, dg.ID)
				rs.Logf("reconciled grant %s (%s -> %s for %s)", dg.ID, dg.SourceLabel, dg.TargetLabel, dg.ServiceName)
			}

			// 5. Register daily cron Automation for /usr/local/bin/glue-router --sweep-once.
			if _, err := sc.Sprites.Automations.Set(ctx, orchName, sweeperAutomationName, spritesdk.AutomationParams{
				Enabled: spritesdk.Some(true),
				When: spritesdk.AutomationTriggerParams{
					Type:       spritesdk.AutomationTriggerTypeCron,
					Expression: spritesdk.Some(sweeperCronExpression),
					Timezone:   spritesdk.Some("UTC"),
				},
				Action: spritesdk.AutomationActionParams{
					Type:  spritesdk.AutomationActionType("exec"),
					Argv:  spritesdk.Some([]string{"/usr/local/bin/glue-router", "--sweep-once"}),
					After: spritesdk.AutomationActionAfter("sleep_if_woken"),
				},
			}); err != nil {
				return fmt.Errorf("register daily sweeper automation: %w", err)
			}
			rs.Logf("registered daily cron automation %q (%s UTC): /usr/local/bin/glue-router --sweep-once", sweeperAutomationName, sweeperCronExpression)

			orchURL := fmt.Sprintf("https://%s.sprites.app", orchName)
			if orchResp != nil && orchResp.URL != nil && strings.TrimSpace(*orchResp.URL) != "" {
				orchURL = strings.TrimRight(strings.TrimSpace(*orchResp.URL), "/")
			}
			rs.UpdateArtifacts(func(a *RunArtifacts) {
				a.OrchestratorURL = orchURL
				a.WebhookURL = orchURL + "/webhooks/github"
				a.Grants = appliedGrants
				a.SweeperAutomation = sweeperAutomationName
			})
			return nil
		},
	}
}
