package installer

import (
	"strings"
	"testing"
)

func sampleValidInstallConfig() InstallConfig {
	cfg := DefaultInstallConfig()
	cfg.FlyOrg = "acme-dev"
	cfg.GitHubOrgID = "12345678"
	cfg.GitHubOrgLogin = "acme"
	cfg.GitHubBotLogin = "mylca-bot"
	cfg.GitHubWebhookSecret = "whsec-super-secret-value"
	cfg.GitHubPAT = "ghp_super_secret_pat_123"
	cfg.ProviderAPIKeys = map[string]string{
		"gemini": "AIza-secret-gemini-key",
		"openai": "sk-secret-openai-key",
	}
	return cfg
}

func TestValidateInstallConfigDefaultsAndErrors(t *testing.T) {
	t.Run("accepts valid config with §2 defaults", func(t *testing.T) {
		in := sampleValidInstallConfig()
		validated, errs := ValidateInstallConfig(in)
		if len(errs) != 0 {
			t.Fatalf("unexpected validation errors: %v", errs)
		}
		if validated.Router.IdleTimeoutMS != 30000 || validated.Router.MaxConcurrentWorkers != 2 || validated.Router.FlyMonthlyBudgetCents != 1800 {
			t.Fatalf("unexpected router defaults: %+v", validated.Router)
		}
		if validated.Catalog.Default != "gemini-flash-lite" || len(validated.Providers) != 2 {
			t.Fatalf("unexpected catalog: %+v providers=%v", validated.Catalog, validated.Providers)
		}
	})

	t.Run("preserves per-model reasoning effort in the Worker catalog", func(t *testing.T) {
		in := sampleValidInstallConfig()
		in.Models[1].ReasoningEffort = "high"
		validated, errs := ValidateInstallConfig(in)
		if len(errs) != 0 {
			t.Fatal(errs)
		}
		models := validated.Catalog.Models
		if models[in.Models[0].Alias].ReasoningEffort != "medium" || models[in.Models[1].Alias].ReasoningEffort != "high" {
			t.Fatal(models)
		}

		in.Models[1].ReasoningEffort = "turbo"
		if _, errs := ValidateInstallConfig(in); !strings.Contains(errs["models"], "reasoning_effort") {
			t.Fatal(errs)
		}
	})

	t.Run("reports field-level errors via internal/config rules", func(t *testing.T) {
		in := sampleValidInstallConfig()
		in.GitHubOrgID = "not-a-number"
		in.GitHubBotLogin = "@bad-login"
		in.LeaseTTL = "3m"
		in.LeaseRenewEvery = "5m"
		in.DefaultModel = "missing-alias"
		in.ProviderAPIKeys = map[string]string{"gemini": "key-only-for-gemini"}

		_, errs := ValidateInstallConfig(in)
		for _, field := range []string{
			"github_org_id",
			"github_bot_login",
			"lease_renew_every",
			"default_model",
			"provider_api_keys.openai",
		} {
			if errs[field] == "" {
				t.Errorf("expected error for field %q, got errors=%v", field, errs)
			}
		}
	})

	t.Run("orchestrator must fit the callback service DNS label", func(t *testing.T) {
		in := sampleValidInstallConfig()
		for name, valid := range map[string]bool{strings.Repeat("a", 53): true, strings.Repeat("a", 54): false, "router--other": false} {
			in.OrchestratorSpriteName = name
			_, errs := ValidateInstallConfig(in)
			if (errs["orchestrator_sprite_name"] == "") != valid {
				t.Errorf("orchestrator %q: %v", name, errs)
			}
		}
	})

	t.Run("rejects identical orchestrator and template names", func(t *testing.T) {
		in := sampleValidInstallConfig()
		in.OrchestratorSpriteName = "same-name"
		in.WorkerTemplateName = "same-name"
		_, errs := ValidateInstallConfig(in)
		if errs["worker_template_name"] == "" {
			t.Fatalf("expected worker_template_name collision error, got %v", errs)
		}
	})
}
