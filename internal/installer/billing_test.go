package installer

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestBillingConfiguration(t *testing.T) {
	in := sampleValidInstallConfig()
	in.FlyBillingToken = "read-only-usage-secret"
	for _, endpoint := range []string{"", "ftp://example.org", "https://user:pass@example.org", "http://:123"} {
		in.FlyBillingURL = endpoint
		if _, errs := ValidateInstallConfig(in); errs["fly_billing_url"] == "" {
			t.Errorf("accepted %q", endpoint)
		}
	}
	in.FlyBillingURL = "https://example.org/usage"
	cfg, errs := ValidateInstallConfig(in)
	if len(errs) != 0 {
		t.Fatal(errs)
	}
	env := orchestratorEnv(cfg, "api", "v1", orchestratorSpriteTokens{})
	if env["FLY_BILLING_URL"] != in.FlyBillingURL || env["FLY_BILLING_TOKEN"] != in.FlyBillingToken {
		t.Fatal("missing orchestrator billing credentials")
	}
	public, _ := json.Marshal([]any{cfg.Summary(), WorkerTemplateEnv(cfg, "api", "git"), NewRedactor(cfg.Secrets()...).Scrub("token=" + in.FlyBillingToken)})
	if strings.Contains(string(public), in.FlyBillingToken) {
		t.Fatal("exposed billing token")
	}
}
