package installer

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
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

func TestProbeBilling(t *testing.T) {
	in := sampleValidInstallConfig()
	in.FlyBillingToken = "usage-read-token"
	now := time.Now().UTC()
	for _, tc := range []struct {
		org, amount string
		end         time.Time
		level       string
	}{
		{in.FlyOrg, "0", now.Add(time.Hour), "info"},
		{in.FlyOrg, "999999", now.Add(time.Hour), "warn"},
		{in.FlyOrg, "null", now.Add(time.Hour), ""},
		{in.FlyOrg, "3", now.Add(-time.Minute), ""},
		{"wrong-org", "3", now.Add(time.Hour), ""},
	} {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer "+in.FlyBillingToken {
				t.Error("missing read token")
			}
			fmt.Fprintf(w, `{"organization":%q,"period":{"start":%q,"end":%q,"usage_cents":%s,"post_credit_usage_cents":0}}`, tc.org, now.Add(-time.Hour).Format(time.RFC3339), tc.end.Format(time.RFC3339), tc.amount)
		}))
		in.FlyBillingURL = s.URL
		cfg, errs := ValidateInstallConfig(in)
		if len(errs) > 0 {
			t.Fatal(errs)
		}
		var level string
		err := probeBilling(t.Context(), &RunState{Config: cfg, emitLog: func(_, l, _ string) { level = l }})
		s.Close()
		if (err != nil) != (tc.level == "") || level != tc.level {
			t.Errorf("%+v: level=%s err=%v", tc, level, err)
		}
	}
}
