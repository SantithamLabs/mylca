package installer

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestOrchestratorEnvExcludesGitAndAdminSecrets(t *testing.T) {
	cfg, errs := ValidateInstallConfig(sampleValidInstallConfig())
	if len(errs) != 0 {
		t.Fatalf("ValidateInstallConfig: %v", errs)
	}
	env := orchestratorEnv(cfg, "conn_api", "v1-ckpt", orchestratorSpriteTokens{control: "fork_token", workerRead: "worker_read_token"})
	if env["GITHUB_API_CONNECTOR_ID"] != "conn_api" || env["WORKER_TEMPLATE_CHECKPOINT_ID"] != "v1-ckpt" || env["SPRITES_API_TOKEN"] != "fork_token" || env["SPRITES_WORKER_READ_TOKEN"] != "worker_read_token" {
		t.Fatalf("missing expected orchestrator env keys: %+v", env)
	}
	if _, hasGit := env["GITHUB_GIT_CONNECTOR_ID"]; hasGit {
		t.Fatalf("orchestrator env must not contain GITHUB_GIT_CONNECTOR_ID")
	}
	raw, _ := json.Marshal(env)
	for _, forbidden := range []string{
		cfg.Raw.GitHubPAT,
		"AIza-secret-gemini-key",
		"sk-secret-openai-key",
	} {
		if strings.Contains(string(raw), forbidden) {
			t.Fatalf("orchestrator env leaked forbidden secret %q", forbidden)
		}
	}
}
