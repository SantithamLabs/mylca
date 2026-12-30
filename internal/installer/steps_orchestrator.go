package installer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"strings"

	"github.com/dkh/mylca/internal/billing"
	"github.com/dkh/mylca/internal/config"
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

type orchestratorSpriteTokens struct {
	control    string
	workerRead string
}

// orchestratorEnv excludes GitHub PATs, Git Connector IDs, model provider keys
// and organization-admin Fly credentials.
func orchestratorEnv(cfg ValidatedConfig, apiConnID, checkpointID string, tokens orchestratorSpriteTokens) map[string]string {
	r := cfg.Router
	return map[string]string{
		"GITHUB_ORG_ID":                 strconv.FormatInt(r.GitHubOrgID, 10),
		"GITHUB_BOT_LOGIN":              r.GitHubBotLogin,
		"GITHUB_API_CONNECTOR_ID":       apiConnID,
		"GITHUB_WEBHOOK_SECRET":         r.GitHubWebhookSecret,
		"FLY_ORG":                       cfg.Raw.FlyOrg,
		"FLY_BILLING_URL":               r.FlyBillingURL,
		"FLY_BILLING_TOKEN":             r.FlyBillingToken,
		"ORCHESTRATOR_SPRITE_NAME":      cfg.Raw.OrchestratorSpriteName,
		"WORKER_TEMPLATE_NAME":          cfg.Raw.WorkerTemplateName,
		"WORKER_TEMPLATE_CHECKPOINT_ID": checkpointID,
		"SPRITES_API_TOKEN":             tokens.control,
		"SPRITES_WORKER_READ_TOKEN":     tokens.workerRead,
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

func mintOrchestratorSpriteToken(ctx context.Context, rs *RunState, sc *spritesdk.Client, envKey string, params spritesdk.TokenCreateParams) (string, error) {
	params.TTL = spritesdk.Some(scopedSpritesTokenTTLSec)
	token, err := sc.Tokens.Create(ctx, params)
	if err != nil {
		return "", fmt.Errorf("mint scoped %s: %w", envKey, err)
	}
	if token.Token == "" {
		return "", fmt.Errorf("mint scoped %s: Sprites returned an empty token", envKey)
	}
	if rs.Redactor != nil {
		rs.Redactor.Add(token.Token)
	}
	rs.Logf("minted scoped %s (id=%s, expires_at=%v)", envKey, token.ID, token.ExpiresAt)
	return token.Token, nil
}

func probeBilling(ctx context.Context, rs *RunState) error {
	cfg := rs.Config.Router
	if cfg.FlyBillingURL == "" {
		rs.Warnf("FLY_BILLING_URL is unset; budget admission will block new turns")
		return nil
	}
	source, err := billing.NewHTTPSource(cfg.FlyBillingURL, cfg.FlyBillingToken, nil)
	if err != nil {
		return err
	}
	decision := billing.New(billing.Options{
		Organization: cfg.FlyOrg, ThresholdCents: cfg.FlyMonthlyBudgetCents, Source: source,
	}).Check(ctx)
	switch decision.Reason {
	case billing.ReasonOK:
		rs.Logf("verified current Fly organization gross usage")
	case billing.ReasonBudgetReached:
		rs.Warnf("Fly organization gross usage has reached the budget; new turns will wait")
	default:
		return fmt.Errorf("verify Fly billing access for %s: %s (expected current period.usage_cents before credits)", cfg.FlyOrg, decision.Reason)
	}
	return nil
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

			if err := probeBilling(ctx, rs); err != nil {
				return err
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

			// /var/lib requires root to create the directory, but the router and
			// sweeper need to write as the Sprite user. Leave its contents alone.
			logLine := func(line string) { rs.Logf("%s", line) }
			prepareStateDir := `sudo -n install -d -m 0700 -o "$(id -u)" -g "$(id -g)" -- ` + orchestratorStateDir
			if err := execFn(ctx, sc, orchName, prepareStateDir, logLine); err != nil {
				return fmt.Errorf("prepare persistent storage on %s: %w", orchName, err)
			}

			if err := uploadBinary(ctx, sc, orchName, "glue-router", cfg.Raw.GlueRouterBinaryPath, execFn, buildLinux); err != nil {
				return err
			}
			if err := execFn(ctx, sc, orchName, "test -x /usr/local/bin/glue-router", logLine); err != nil {
				return fmt.Errorf("verify glue-router: %w", err)
			}

			// 2. Forking requires create on "*" and fork on the existing source.
			// Keep dynamic Worker reads on a separate prefix-restricted token so
			// the control token doesn't also gain read access across the org.
			tokens := rs.orchestratorSpriteTokens()
			if tokens.control == "" {
				tokens.control, err = mintOrchestratorSpriteToken(ctx, rs, sc, "SPRITES_API_TOKEN", spritesdk.TokenCreateParams{
					Description: spritesdk.Some("mylca orchestrator template fork token"),
					Sprites: spritesdk.Some(spritesdk.TokenSprites{
						orchName: {spritesdk.TokenActionRead},
						tmplName: {spritesdk.TokenActionRead, spritesdk.TokenActionFork},
						"*":      {spritesdk.TokenActionCreate},
					}),
				})
				if err != nil {
					return err
				}
				rs.setOrchestratorSpriteTokens(tokens)
			}
			if tokens.workerRead == "" {
				tokens.workerRead, err = mintOrchestratorSpriteToken(ctx, rs, sc, "SPRITES_WORKER_READ_TOKEN", spritesdk.TokenCreateParams{
					Description: spritesdk.Some("mylca orchestrator Worker inspection token"),
					NamePrefix:  spritesdk.Some("wk-"),
					Sprites:     spritesdk.Some(spritesdk.TokenSprites{"*": {spritesdk.TokenActionRead}}),
				})
				if err != nil {
					return err
				}
				rs.setOrchestratorSpriteTokens(tokens)
			}

			// 3. Configure public webhook (:8080) and private callback (:8081) services.
			orchEnv := orchestratorEnv(cfg, artifacts.GitHubAPIConnectorID, artifacts.CheckpointID, tokens)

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

			// Cron exec doesn't inherit the webhook service environment.
			sweepEnv := maps.Clone(orchEnv)
			delete(sweepEnv, "GITHUB_WEBHOOK_SECRET")
			data, err := json.Marshal(sweepEnv)
			if err != nil {
				return err
			}
			sweepPath := config.DefaultSweepConfigPath
			stagedSweepPath := sweepPath + ".new"
			if _, err := sc.Sprites.Files.Write(ctx, orchName, spritesdk.FileWriteParams{
				Path: stagedSweepPath, Mode: spritesdk.Some("0600"),
			}, bytes.NewReader(data)); err != nil {
				return errors.New("upload private sweeper configuration")
			}
			// The Files API writes as root, but cron exec runs as the Sprite user.
			installSweep := `sudo -n chown "$(id -u):$(id -g)" -- ` + stagedSweepPath +
				" && mv -f -- " + stagedSweepPath + " " + sweepPath
			if err := execFn(ctx, sc, orchName, installSweep, logLine); err != nil {
				return fmt.Errorf("install private sweeper configuration: %w", err)
			}

			// Upsert one named daily Automation, including on reprovisioning.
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
