package installer

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestWorkerTemplateEnvContainsNoSecrets(t *testing.T) {
	cfg, errs := ValidateInstallConfig(sampleValidInstallConfig())
	if len(errs) != 0 {
		t.Fatalf("ValidateInstallConfig: %v", errs)
	}
	cfg.Raw.OrchestratorSpriteName = "my-router"
	env := WorkerTemplateEnv(cfg, "conn_api", "conn_git")
	if env["CALLBACK_URL"] != "http://callback--my-router.sprite.internal" {
		t.Fatalf("incorrect private callback address: %s", env["CALLBACK_URL"])
	}
	if env["GITHUB_API_CONNECTOR_ID"] != "conn_api" || env["GITHUB_GIT_CONNECTOR_ID"] != "conn_git" {
		t.Fatalf("missing connector IDs in worker env: %+v", env)
	}
	raw, _ := json.Marshal(env)
	for _, secret := range cfg.Secrets() {
		if strings.Contains(string(raw), secret) {
			t.Fatalf("WorkerTemplateEnv leaked secret %q", secret)
		}
	}
}
