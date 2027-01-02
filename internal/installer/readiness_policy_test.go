package installer

import (
	"testing"
)

func TestPoliciesWithoutOperator(t *testing.T) {
	a := &githubAudit{org: "acme"}
	a.policies("https://example.org/webhooks/github")
	if len(a.checks) != 5 {
		t.Fatalf("missing privileged checks: %v", a.checks)
	}
	for _, c := range a.checks {
		if c.Status != unverifiable {
			t.Errorf("unexpected result without operator access: %v", c)
		}
	}
}
