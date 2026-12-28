// Package config loads the shared settings for webhook intake and scheduling.
package config

import (
	"errors"
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const DefaultReviewCoalesceWindow = 5 * time.Second

type Config struct {
	GitHubWebhookSecret  string
	GitHubOrgID          int64
	GitHubBotLogin       string
	GitHubAPIConnectorID string
	DefaultModel         string
	StateDBPath          string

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

// Load reads the environment and validates all settings before startup.
func Load() (Config, error) {
	return load(os.LookupEnv)
}

func load(lookupEnv func(string) (string, bool)) (Config, error) {
	secret, _ := lookupEnv("GITHUB_WEBHOOK_SECRET")
	if strings.TrimSpace(secret) == "" {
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

	botLogin, _ := lookupEnv("GITHUB_BOT_LOGIN")
	if strings.TrimSpace(botLogin) == "" {
		return Config{}, errors.New("GITHUB_BOT_LOGIN is required")
	}
	if len(botLogin) > 39 || !botLoginPattern.MatchString(botLogin) {
		return Config{}, errors.New("GITHUB_BOT_LOGIN must be a GitHub username without @")
	}

	cfg := Config{
		GitHubWebhookSecret:   secret,
		GitHubOrgID:           orgID,
		GitHubBotLogin:        botLogin,
		DefaultModel:          "gemini-flash-lite",
		StateDBPath:           "/var/lib/orchestrator/state.db",
		IdleTimeoutMS:         30_000,
		LeaseTTL:              10 * time.Minute,
		LeaseRenewEvery:       3 * time.Minute,
		MaxConcurrentWorkers:  2,
		FlyMonthlyBudgetCents: 1_800,
		TurnTimeout:           20 * time.Minute,
		ReviewCoalesceWindow:  DefaultReviewCoalesceWindow,
		MaxCIFixAttempts:      3,
		InactiveWorkerTTL:     30 * 24 * time.Hour,
	}
	// Discovery failures must not prevent webhook intake or cleanup.
	connectorID, _ := lookupEnv("GITHUB_API_CONNECTOR_ID")
	cfg.GitHubAPIConnectorID = strings.TrimSpace(connectorID)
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
