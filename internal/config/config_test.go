package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

const testSecret = " local-test-secret "

func TestLoadSweepWithoutWebhookEnvironment(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sweep.json")
	if err := os.WriteFile(path, []byte(`{"GITHUB_ORG_ID":"42","GITHUB_BOT_LOGIN":"helper","STATE_DB_PATH":"/var/lib/orchestrator/sweep-test.db","INACTIVE_WORKER_TTL":"100h"}`), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadSweep(path)
	if err != nil || cfg.GitHubOrgID != 42 || cfg.GitHubBotLogin != "helper" || cfg.StateDBPath != "/var/lib/orchestrator/sweep-test.db" || cfg.InactiveWorkerTTL != 100*time.Hour {
		t.Fatalf("unexpected sweep settings: %v", err)
	}
}

func TestLoadDefaults(t *testing.T) {
	checkConfig(t, map[string]string{
		"GITHUB_WEBHOOK_SECRET": testSecret,
		"GITHUB_ORG_ID":         "12345678901",
		"GITHUB_BOT_LOGIN":      "Team-Agent7",
	}, Config{
		GitHubWebhookSecret:   testSecret,
		GitHubOrgID:           12_345_678_901,
		GitHubBotLogin:        "Team-Agent7",
		DefaultModel:          "gemini-flash-lite",
		StateDBPath:           "/var/lib/orchestrator/state.db",
		IdleTimeoutMS:         30_000,
		LeaseTTL:              10 * time.Minute,
		LeaseRenewEvery:       3 * time.Minute,
		MaxConcurrentWorkers:  2,
		FlyMonthlyBudgetCents: 1_800,
		TurnTimeout:           20 * time.Minute,
		ReviewCoalesceWindow:  5 * time.Second,
		MaxCIFixAttempts:      3,
		InactiveWorkerTTL:     30 * 24 * time.Hour,
	})
}

func TestLoadOverrides(t *testing.T) {
	checkConfig(t, map[string]string{
		"GITHUB_WEBHOOK_SECRET":     testSecret,
		"GITHUB_ORG_ID":             "42",
		"GITHUB_BOT_LOGIN":          "codehelper",
		"GITHUB_API_CONNECTOR_ID":   "github-bot",
		"FLY_ORG":                   "my-fly-org",
		"FLY_BILLING_URL":           "https://billing.example.test/usage",
		"FLY_BILLING_TOKEN":         "billing-token",
		"SPRITES_API_TOKEN":         "control-token",
		"SPRITES_WORKER_READ_TOKEN": " worker-reader ",
		"DEFAULT_MODEL":             "custom",
		"STATE_DB_PATH":             "tmp/local router/state.db",
		"IDLE_TIMEOUT_MS":           "45000",
		"LEASE_TTL":                 "2m",
		"LEASE_RENEW_EVERY":         "30s",
		"MAX_CONCURRENT_WORKERS":    "4",
		"FLY_MONTHLY_BUDGET_CENTS":  "2500",
		"TURN_TIMEOUT":              "12m30s",
		"REVIEW_COALESCE_WINDOW":    "500ms",
		"MAX_CI_FIX_ATTEMPTS":       "1",
		"INACTIVE_WORKER_TTL":       "48h",
	}, Config{
		GitHubWebhookSecret:    testSecret,
		GitHubOrgID:            42,
		GitHubBotLogin:         "codehelper",
		GitHubAPIConnectorID:   "github-bot",
		FlyOrg:                 "my-fly-org",
		FlyBillingURL:          "https://billing.example.test/usage",
		FlyBillingToken:        "billing-token",
		SpritesAPIToken:        "control-token",
		SpritesWorkerReadToken: "worker-reader",
		DefaultModel:           "custom",
		StateDBPath:            "tmp/local router/state.db",
		IdleTimeoutMS:          45_000,
		LeaseTTL:               2 * time.Minute,
		LeaseRenewEvery:        30 * time.Second,
		MaxConcurrentWorkers:   4,
		FlyMonthlyBudgetCents:  2_500,
		TurnTimeout:            12*time.Minute + 30*time.Second,
		ReviewCoalesceWindow:   500 * time.Millisecond,
		MaxCIFixAttempts:       1,
		InactiveWorkerTTL:      48 * time.Hour,
	})
}

func TestLoadInvalid(t *testing.T) {
	for _, test := range []struct {
		name  string
		key   string
		value string
		unset bool
		want  string
	}{
		{name: "missing secret", key: "GITHUB_WEBHOOK_SECRET", unset: true, want: "GITHUB_WEBHOOK_SECRET is required"},
		{name: "blank secret", key: "GITHUB_WEBHOOK_SECRET", value: " \t", want: "GITHUB_WEBHOOK_SECRET is required"},
		{name: "missing org ID", key: "GITHUB_ORG_ID", unset: true, want: "GITHUB_ORG_ID is required"},
		{name: "empty org ID", key: "GITHUB_ORG_ID", want: "GITHUB_ORG_ID is required"},
		{name: "malformed org ID", key: "GITHUB_ORG_ID", value: testSecret, want: "GITHUB_ORG_ID must be a positive decimal integer"},
		{name: "zero org ID", key: "GITHUB_ORG_ID", value: "0", want: "GITHUB_ORG_ID must be a positive decimal integer"},
		{name: "negative org ID", key: "GITHUB_ORG_ID", value: "-7", want: "GITHUB_ORG_ID must be a positive decimal integer"},
		{name: "overflowing org ID", key: "GITHUB_ORG_ID", value: "9223372036854775808", want: "GITHUB_ORG_ID must be a positive decimal integer"},
		{name: "missing bot login", key: "GITHUB_BOT_LOGIN", unset: true, want: "GITHUB_BOT_LOGIN is required"},
		{name: "blank bot login", key: "GITHUB_BOT_LOGIN", value: "  ", want: "GITHUB_BOT_LOGIN is required"},
		{name: "bot mention", key: "GITHUB_BOT_LOGIN", value: "@codehelper", want: "GITHUB_BOT_LOGIN must be a GitHub username without @"},
		{name: "repository path", key: "GITHUB_BOT_LOGIN", value: "org/repo", want: "GITHUB_BOT_LOGIN must be a GitHub username without @"},
		{name: "blank database path", key: "STATE_DB_PATH", value: " ", want: "STATE_DB_PATH must be a file path"},
		{name: "blank model", key: "DEFAULT_MODEL", value: " ", want: "DEFAULT_MODEL must be a model alias"},
		{name: "idle time with units", key: "IDLE_TIMEOUT_MS", value: "30s", want: "IDLE_TIMEOUT_MS must be a positive decimal integer"},
		{name: "zero worker slots", key: "MAX_CONCURRENT_WORKERS", value: "0", want: "MAX_CONCURRENT_WORKERS must be a positive decimal integer"},
		{name: "negative budget", key: "FLY_MONTHLY_BUDGET_CENTS", value: "-1", want: "FLY_MONTHLY_BUDGET_CENTS must be a positive decimal integer"},
		{name: "empty override", key: "MAX_CI_FIX_ATTEMPTS", want: "MAX_CI_FIX_ATTEMPTS must be a positive decimal integer"},
		{name: "negative lease TTL", key: "LEASE_TTL", value: "-5s", want: "LEASE_TTL must be a positive Go duration"},
		{name: "zero renewal interval", key: "LEASE_RENEW_EVERY", value: "0s", want: "LEASE_RENEW_EVERY must be a positive Go duration"},
		{name: "renewal at expiry", key: "LEASE_RENEW_EVERY", value: "10m", want: "LEASE_RENEW_EVERY must be shorter than LEASE_TTL"},
		{name: "renewal after expiry", key: "LEASE_TTL", value: "2m", want: "LEASE_RENEW_EVERY must be shorter than LEASE_TTL"},
		{name: "malformed turn deadline", key: "TURN_TIMEOUT", value: testSecret, want: "TURN_TIMEOUT must be a positive Go duration"},
		{name: "zero coalesce window", key: "REVIEW_COALESCE_WINDOW", value: "0s", want: "REVIEW_COALESCE_WINDOW must be a positive Go duration"},
		{name: "overflowing inactivity threshold", key: "INACTIVE_WORKER_TTL", value: "9000000h", want: "INACTIVE_WORKER_TTL must be a positive Go duration"},
	} {
		t.Run(test.name, func(t *testing.T) {
			env := map[string]string{
				"GITHUB_WEBHOOK_SECRET": testSecret,
				"GITHUB_ORG_ID":         "42",
				"GITHUB_BOT_LOGIN":      "codehelper",
			}
			if test.unset {
				delete(env, test.key)
			} else {
				env[test.key] = test.value
			}

			cfg, err := load(func(key string) (string, bool) {
				value, ok := env[key]
				return value, ok
			})
			if err == nil || err.Error() != test.want {
				t.Errorf("load error = %v, want %q", err, test.want)
			}
			if cfg != (Config{}) {
				t.Error("load returned a partial configuration")
			}
		})
	}
}

func checkConfig(t *testing.T, env map[string]string, want Config) {
	t.Helper()
	got, err := load(func(key string) (string, bool) {
		value, ok := env[key]
		return value, ok
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.GitHubWebhookSecret != want.GitHubWebhookSecret {
		t.Error("the webhook secret was not preserved")
	}
	got.GitHubWebhookSecret, want.GitHubWebhookSecret = "", ""
	if got != want {
		t.Errorf("load = %+v, want %+v", got, want)
	}
}

func TestLoadWorker(t *testing.T) {
	lookup := func(env map[string]string) func(string) (string, bool) {
		return func(key string) (string, bool) {
			value, ok := env[key]
			return value, ok
		}
	}

	got, err := loadWorker(lookup(map[string]string{
		"GITHUB_BOT_LOGIN":      "Team-Agent7",
		"GITHUB_WEBHOOK_SECRET": testSecret,
		"GITHUB_TOKEN":          "ghp_secret",
		"SPRITES_API_TOKEN":     "sprites_secret",
		"FLY_API_TOKEN":         "fly_secret",
		"OPENAI_API_KEY":        "sk-secret",
		"GEMINI_API_KEY":        "gemini-secret",
	}))
	if err != nil {
		t.Fatal(err)
	}
	wantMinimal := Worker{
		GitHubBotLogin:  "Team-Agent7",
		WorkspaceDir:    DefaultWorkspaceDir,
		CallbackURL:     DefaultCallbackURL,
		LeaseTTL:        DefaultLeaseTTL,
		LeaseRenewEvery: DefaultLeaseRenewEvery,
	}
	if got != wantMinimal {
		t.Errorf("minimal loadWorker = %+v, want %+v", got, wantMinimal)
	}

	got, err = loadWorker(lookup(map[string]string{
		"GITHUB_BOT_LOGIN":        "codehelper",
		"GITHUB_ORG_ID":           "42",
		"GITHUB_API_CONNECTOR_ID": " oauth-bot ",
		"GITHUB_GIT_CONNECTOR_ID": "\tgit-bot\n",
		"WORKSPACE_DIR":           "/tmp/worker-workspace",
		"CALLBACK_URL":            "http://127.0.0.1:8081/",
		"LEASE_TTL":               "5m",
		"LEASE_RENEW_EVERY":       "1m",
	}))
	if err != nil {
		t.Fatal(err)
	}
	wantFull := Worker{
		GitHubBotLogin:       "codehelper",
		GitHubOrgID:          42,
		GitHubAPIConnectorID: "oauth-bot",
		GitHubGitConnectorID: "git-bot",
		WorkspaceDir:         "/tmp/worker-workspace",
		CallbackURL:          "http://127.0.0.1:8081",
		LeaseTTL:             5 * time.Minute,
		LeaseRenewEvery:      1 * time.Minute,
	}
	if got != wantFull {
		t.Errorf("full loadWorker = %+v, want %+v", got, wantFull)
	}

	for _, test := range []struct {
		name string
		env  map[string]string
		want string
	}{
		{name: "missing bot login", env: map[string]string{}, want: "GITHUB_BOT_LOGIN is required"},
		{name: "blank bot login", env: map[string]string{"GITHUB_BOT_LOGIN": "  "}, want: "GITHUB_BOT_LOGIN is required"},
		{name: "bot mention", env: map[string]string{"GITHUB_BOT_LOGIN": "@codehelper"}, want: "GITHUB_BOT_LOGIN must be a GitHub username without @"},
		{name: "zero org ID", env: map[string]string{"GITHUB_BOT_LOGIN": "codehelper", "GITHUB_ORG_ID": "0"}, want: "GITHUB_ORG_ID must be a positive decimal integer"},
		{name: "malformed org ID", env: map[string]string{"GITHUB_BOT_LOGIN": "codehelper", "GITHUB_ORG_ID": "org"}, want: "GITHUB_ORG_ID must be a positive decimal integer"},
		{name: "blank workspace dir", env: map[string]string{"GITHUB_BOT_LOGIN": "codehelper", "WORKSPACE_DIR": " "}, want: "WORKSPACE_DIR must be a directory path"},
		{name: "invalid callback URL", env: map[string]string{"GITHUB_BOT_LOGIN": "codehelper", "CALLBACK_URL": "https://user:pass@example.com:8081"}, want: "CALLBACK_URL must be an http URL without credentials or query"},
		{name: "negative lease TTL", env: map[string]string{"GITHUB_BOT_LOGIN": "codehelper", "LEASE_TTL": "-1m"}, want: "LEASE_TTL must be a positive Go duration"},
		{name: "zero renew interval", env: map[string]string{"GITHUB_BOT_LOGIN": "codehelper", "LEASE_RENEW_EVERY": "0s"}, want: "LEASE_RENEW_EVERY must be a positive Go duration"},
		{name: "renew at expiry", env: map[string]string{"GITHUB_BOT_LOGIN": "codehelper", "LEASE_RENEW_EVERY": "10m"}, want: "LEASE_RENEW_EVERY must be shorter than LEASE_TTL"},
		{name: "renew after expiry", env: map[string]string{"GITHUB_BOT_LOGIN": "codehelper", "LEASE_TTL": "2m"}, want: "LEASE_RENEW_EVERY must be shorter than LEASE_TTL"},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg, err := loadWorker(lookup(test.env))
			if err == nil || err.Error() != test.want {
				t.Errorf("loadWorker error = %v, want %q", err, test.want)
			}
			if cfg != (Worker{}) {
				t.Error("loadWorker returned a partial configuration")
			}
		})
	}
}
