//go:build integration

package installer

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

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
