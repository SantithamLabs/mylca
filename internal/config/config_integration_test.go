//go:build integration

package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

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
