// Package config loads settings for the router and Worker.
package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	DefaultReviewCoalesceWindow = 5 * time.Second
	DefaultInactiveWorkerTTL    = 30 * 24 * time.Hour
	DefaultLeaseTTL             = 10 * time.Minute
	DefaultLeaseRenewEvery      = 3 * time.Minute
	DefaultWorkspaceDir         = "/workspace"
	DefaultCallbackURL          = "http://callback--orchestrator.sprite.internal"
	DefaultStateDBPath          = "/var/lib/orchestrator/state.db"
	DefaultSweepConfigPath      = "/var/lib/orchestrator/sweep.json"
)

// PromptFilenames lists the deployment-owned templates required by each Worker.
func PromptFilenames() [5]string {
	return [5]string{"code.md", "output.md", "reply.md", "review.md", "shared.md"}
}

type Config struct {
	GitHubWebhookSecret  string
	GitHubOrgID          int64
	GitHubBotLogin       string
	GitHubAPIConnectorID string
	DefaultModel         string
	StateDBPath          string

	FlyOrg          string
	FlyBillingURL   string
	FlyBillingToken string

	SpritesAPIToken            string
	SpritesWorkerReadToken     string
	OrchestratorSpriteName     string
	WorkerTemplateName         string
	WorkerTemplateCheckpointID string

	IdleTimeoutMS         int64
	LeaseTTL              time.Duration
	LeaseRenewEvery       time.Duration
	MaxConcurrentWorkers  int64
	FlyMonthlyBudgetCents int64
	TurnTimeout           time.Duration
	ReviewCoalesceWindow  time.Duration
	MaxCIFixAttempts      int64
	InactiveWorkerTTL     time.Duration
}

var botLoginPattern = regexp.MustCompile(`^[a-zA-Z0-9]+(-[a-zA-Z0-9]+)*$`)

// Worker contains only non-secret deployment settings. Connector IDs are
// checked when needed so a missing grant cannot disable local operations.
type Worker struct {
	GitHubBotLogin       string
	GitHubOrgID          int64
	GitHubAPIConnectorID string
	GitHubGitConnectorID string
	WorkspaceDir         string
	CallbackURL          string
	LeaseTTL             time.Duration
	LeaseRenewEvery      time.Duration
}

func LoadWorker() (Worker, error) {
	return loadWorker(os.LookupEnv)
}

func loadWorker(lookupEnv func(string) (string, bool)) (Worker, error) {
	rawLogin, _ := lookupEnv("GITHUB_BOT_LOGIN")
	login, err := botLogin(rawLogin)
	if err != nil {
		return Worker{}, err
	}
	apiID, _ := lookupEnv("GITHUB_API_CONNECTOR_ID")
	gitID, _ := lookupEnv("GITHUB_GIT_CONNECTOR_ID")
	cfg := Worker{
		GitHubBotLogin:       login,
		GitHubAPIConnectorID: strings.TrimSpace(apiID),
		GitHubGitConnectorID: strings.TrimSpace(gitID),
		WorkspaceDir:         DefaultWorkspaceDir,
		CallbackURL:          DefaultCallbackURL,
		LeaseTTL:             DefaultLeaseTTL,
		LeaseRenewEvery:      DefaultLeaseRenewEvery,
	}
	if path, ok := lookupEnv("WORKSPACE_DIR"); ok {
		if strings.TrimSpace(path) == "" {
			return Worker{}, errors.New("WORKSPACE_DIR must be a directory path")
		}
		cfg.WorkspaceDir = path
	}
	if rawCallback, ok := lookupEnv("CALLBACK_URL"); ok {
		u, err := url.Parse(strings.TrimSpace(rawCallback))
		if err != nil || u.Scheme != "http" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return Worker{}, errors.New("CALLBACK_URL must be an http URL without credentials or query")
		}
		cfg.CallbackURL = strings.TrimRight(strings.TrimSpace(rawCallback), "/")
	}
	// Discovery only requires the bot login. VerifyUpstream fails closed
	// without the organization ID.
	if raw, _ := lookupEnv("GITHUB_ORG_ID"); raw != "" {
		cfg.GitHubOrgID, err = positiveInteger("GITHUB_ORG_ID", raw)
		if err != nil {
			return Worker{}, err
		}
	}
	for _, setting := range []struct {
		name string
		dest *time.Duration
	}{
		{"LEASE_TTL", &cfg.LeaseTTL},
		{"LEASE_RENEW_EVERY", &cfg.LeaseRenewEvery},
	} {
		if raw, ok := lookupEnv(setting.name); ok {
			value, err := time.ParseDuration(raw)
			if err != nil || value <= 0 {
				return Worker{}, fmt.Errorf("%s must be a positive Go duration", setting.name)
			}
			*setting.dest = value
		}
	}
	if cfg.LeaseRenewEvery >= cfg.LeaseTTL {
		return Worker{}, errors.New("LEASE_RENEW_EVERY must be shorter than LEASE_TTL")
	}
	return cfg, nil
}

func botLogin(value string) (string, error) {
	if strings.TrimSpace(value) == "" {
		return "", errors.New("GITHUB_BOT_LOGIN is required")
	}
	if len(value) > 39 || !botLoginPattern.MatchString(value) {
		return "", errors.New("GITHUB_BOT_LOGIN must be a GitHub username without @")
	}
	return value, nil
}

// Load reads the environment and validates all settings before startup.
func Load() (Config, error) {
	return load(os.LookupEnv)
}

// LoadFromMap validates a configuration supplied as an environment map.
func LoadFromMap(env map[string]string) (Config, error) {
	return load(func(key string) (string, bool) {
		v, ok := env[key]
		return v, ok
	})
}

// LoadSweep reads the installed configuration for a standalone cron process.
func LoadSweep(path string) (Config, error) {
	var values map[string]string
	raw, err := os.ReadFile(path)
	if err == nil {
		if json.Unmarshal(raw, &values) != nil || values == nil {
			return Config{}, errors.New("invalid sweep configuration")
		}
	} else if errors.Is(err, os.ErrNotExist) {
		return loadRouter(os.LookupEnv, false)
	} else {
		return Config{}, err
	}
	return loadRouter(func(key string) (string, bool) {
		value, ok := values[key]
		return value, ok
	}, false)
}

func load(lookupEnv func(string) (string, bool)) (Config, error) {
	return loadRouter(lookupEnv, true)
}

func loadRouter(lookupEnv func(string) (string, bool), requireWebhookSecret bool) (Config, error) {
	secret, _ := lookupEnv("GITHUB_WEBHOOK_SECRET")
	if requireWebhookSecret && strings.TrimSpace(secret) == "" {
		return Config{}, errors.New("GITHUB_WEBHOOK_SECRET is required")
	}

	orgIDValue, _ := lookupEnv("GITHUB_ORG_ID")
	if orgIDValue == "" {
		return Config{}, errors.New("GITHUB_ORG_ID is required")
	}
	orgID, err := positiveInteger("GITHUB_ORG_ID", orgIDValue)
	if err != nil {
		return Config{}, err
	}

	rawLogin, _ := lookupEnv("GITHUB_BOT_LOGIN")
	login, err := botLogin(rawLogin)
	if err != nil {
		return Config{}, err
	}

	cfg := Config{
		GitHubWebhookSecret:   secret,
		GitHubOrgID:           orgID,
		GitHubBotLogin:        login,
		DefaultModel:          "gemini-flash-lite",
		StateDBPath:           DefaultStateDBPath,
		IdleTimeoutMS:         30_000,
		LeaseTTL:              DefaultLeaseTTL,
		LeaseRenewEvery:       DefaultLeaseRenewEvery,
		MaxConcurrentWorkers:  2,
		FlyMonthlyBudgetCents: 1_800,
		TurnTimeout:           20 * time.Minute,
		ReviewCoalesceWindow:  DefaultReviewCoalesceWindow,
		MaxCIFixAttempts:      3,
		InactiveWorkerTTL:     DefaultInactiveWorkerTTL,
	}
	// Discovery and billing failures must not prevent webhook intake or cleanup.
	connectorID, _ := lookupEnv("GITHUB_API_CONNECTOR_ID")
	cfg.GitHubAPIConnectorID = strings.TrimSpace(connectorID)
	flyOrg, _ := lookupEnv("FLY_ORG")
	cfg.FlyOrg = strings.TrimSpace(flyOrg)
	if rawBillingURL, ok := lookupEnv("FLY_BILLING_URL"); ok && strings.TrimSpace(rawBillingURL) != "" {
		u, err := url.Parse(strings.TrimSpace(rawBillingURL))
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
			return Config{}, errors.New("FLY_BILLING_URL must be an http or https URL without credentials")
		}
		cfg.FlyBillingURL = strings.TrimSpace(rawBillingURL)
	}
	billingToken, _ := lookupEnv("FLY_BILLING_TOKEN")
	cfg.FlyBillingToken = strings.TrimSpace(billingToken)
	if strings.ContainsAny(cfg.FlyBillingToken, "\r\n") {
		return Config{}, errors.New("FLY_BILLING_TOKEN must be a single line")
	}
	spritesToken, _ := lookupEnv("SPRITES_API_TOKEN")
	cfg.SpritesAPIToken = strings.TrimSpace(spritesToken)
	workerReadToken, _ := lookupEnv("SPRITES_WORKER_READ_TOKEN")
	cfg.SpritesWorkerReadToken = strings.TrimSpace(workerReadToken)
	orchSprite, _ := lookupEnv("ORCHESTRATOR_SPRITE_NAME")
	cfg.OrchestratorSpriteName = strings.TrimSpace(orchSprite)
	tmplSprite, _ := lookupEnv("WORKER_TEMPLATE_NAME")
	cfg.WorkerTemplateName = strings.TrimSpace(tmplSprite)
	tmplCkpt, _ := lookupEnv("WORKER_TEMPLATE_CHECKPOINT_ID")
	cfg.WorkerTemplateCheckpointID = strings.TrimSpace(tmplCkpt)
	if model, ok := lookupEnv("DEFAULT_MODEL"); ok {
		if strings.TrimSpace(model) == "" {
			return Config{}, errors.New("DEFAULT_MODEL must be a model alias")
		}
		cfg.DefaultModel = strings.TrimSpace(model)
	}
	if path, ok := lookupEnv("STATE_DB_PATH"); ok {
		if strings.TrimSpace(path) == "" {
			return Config{}, errors.New("STATE_DB_PATH must be a file path")
		}
		cfg.StateDBPath = path
	}

	for _, setting := range []struct {
		name string
		dest *int64
	}{
		{"IDLE_TIMEOUT_MS", &cfg.IdleTimeoutMS},
		{"MAX_CONCURRENT_WORKERS", &cfg.MaxConcurrentWorkers},
		{"FLY_MONTHLY_BUDGET_CENTS", &cfg.FlyMonthlyBudgetCents},
		{"MAX_CI_FIX_ATTEMPTS", &cfg.MaxCIFixAttempts},
	} {
		if raw, ok := lookupEnv(setting.name); ok {
			value, err := positiveInteger(setting.name, raw)
			if err != nil {
				return Config{}, err
			}
			*setting.dest = value
		}
	}

	for _, setting := range []struct {
		name string
		dest *time.Duration
	}{
		{"LEASE_TTL", &cfg.LeaseTTL},
		{"LEASE_RENEW_EVERY", &cfg.LeaseRenewEvery},
		{"TURN_TIMEOUT", &cfg.TurnTimeout},
		{"REVIEW_COALESCE_WINDOW", &cfg.ReviewCoalesceWindow},
		{"INACTIVE_WORKER_TTL", &cfg.InactiveWorkerTTL},
	} {
		if raw, ok := lookupEnv(setting.name); ok {
			value, err := time.ParseDuration(raw)
			if err != nil || value <= 0 {
				return Config{}, fmt.Errorf("%s must be a positive Go duration", setting.name)
			}
			*setting.dest = value
		}
	}

	if cfg.LeaseRenewEvery >= cfg.LeaseTTL {
		return Config{}, errors.New("LEASE_RENEW_EVERY must be shorter than LEASE_TTL")
	}
	return cfg, nil
}

func positiveInteger(name, raw string) (int64, error) {
	value, err := strconv.ParseUint(raw, 10, 63)
	if err != nil || value == 0 {
		return 0, fmt.Errorf("%s must be a positive decimal integer", name)
	}
	return int64(value), nil
}
