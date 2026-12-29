package installer

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func repositoryAuditFixture(t *testing.T, operator bool, responses map[string]string) *githubAudit {
	t.Helper()
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("unexpected %s request", r.Method)
		}
		key := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ") + " " + r.URL.EscapedPath()
		if r.URL.Path == "/user/repos" && r.URL.Query().Get("affiliation") != "collaborator,organization_member" {
			t.Error("discovery must exclude owner-only repositories")
		}
		if page := r.URL.Query().Get("page"); page != "" && page != "1" {
			key += " " + page
		}
		if _, ok := responses[key+" 2"]; ok {
			w.Header().Set("Link", `</ignored?page=2>; rel="next"`)
		}
		body, ok := responses[key]
		if !ok {
			http.Error(w, "sensitive response", http.StatusForbidden)
			return
		}
		fmt.Fprint(w, body)
	}))
	t.Cleanup(s.Close)
	client := func(token string) *auditClient {
		return &auditClient{ctx: t.Context(), base: s.URL, token: token, http: s.Client()}
	}
	a := &githubAudit{ctx: t.Context(), bot: client("bot"), org: "acme", login: "bot", orgID: 42}
	if operator {
		a.operator = client("operator")
	}
	a.repositories()
	return a
}

func expectRepoChecks(t *testing.T, a *githubAudit, want map[string]string) {
	t.Helper()
	for _, check := range a.checks {
		if strings.Contains(check.Guidance, "sensitive response") || strings.Contains(check.Name, "other/") {
			t.Errorf("unexpected check: %+v", check)
		}
		if status, ok := want[check.Name]; ok {
			if check.Status != status {
				t.Errorf("%s: got %s, want %s", check.Name, check.Status, status)
			}
			delete(want, check.Name)
		}
	}
	if len(want) != 0 {
		t.Errorf("missing checks: %v", want)
	}
}

const repoGrant = `[{"id":7,"name":"lib","owner":{"login":"ACME","id":42},"visibility":"private","default_branch":"release/v1","permissions":{"pull":true,"push":false,"admin":false}}]`

func TestReadinessRepositoryGrantsAndRules(t *testing.T) {
	a := repositoryAuditFixture(t, true, map[string]string{
		"bot /user/repos":                                   `[{"owner":{"login":"other","id":1},"id":8,"name":"ignore"}]`,
		"bot /user/repos 2":                                 repoGrant,
		"operator /repos/acme/lib":                          `{"id":7,"allow_forking":true,"permissions":{"admin":true}}`,
		"bot /repos/acme/lib/rules/branches/release%2Fv1":   `[{"type":"pull_request"}]`,
		"bot /repos/acme/lib/rules/branches/release%2Fv1 2": `[{"type":"required_status_checks","parameters":{"required_status_checks":[{"context":"build"}]}}]`,
		"bot /repos/bot/lib":                                `{"id":9,"name":"lib","owner":{"login":"Bot"},"parent":{"id":7},"visibility":"private","permissions":{"push":true}}`,
		"bot /repos/bot/lib/actions/permissions":            `{"enabled":false}`,
	})
	expectRepoChecks(t, a, map[string]string{
		"Bot repository discovery":                passed,
		"acme/lib bot access":                     passed,
		"acme/lib visibility":                     passed,
		"acme/lib private forking":                passed,
		"acme/lib default branch required checks": passed,
		"bot/lib fork":                            passed,
		"bot/lib fork Actions":                    passed,
	})
}

func TestReadinessRepositoryUnsafe(t *testing.T) {
	a := repositoryAuditFixture(t, false, map[string]string{
		"bot /user/repos":                         `[{"id":7,"name":"lib","owner":{"login":"acme","id":42},"visibility":"private","allow_forking":false,"default_branch":"main","permissions":{"pull":true,"push":false,"maintain":true}}]`,
		"bot /repos/acme/lib/rules/branches/main": `[]`,
		"bot /repos/acme/lib/branches/main":       `{"protected":false}`,
		"bot /repos/bot/lib":                      `{"parent":{"id":8}}`,
		"bot /repos/bot/lib/actions/permissions":  `{"enabled":true}`,
	})
	expectRepoChecks(t, a, map[string]string{
		"acme/lib bot access":                     failed,
		"acme/lib private forking":                failed,
		"acme/lib default branch required checks": failed,
		"bot/lib fork":                            failed,
		"bot/lib fork Actions":                    failed,
	})
}

func TestReadinessRepositoryIncomplete(t *testing.T) {
	a := repositoryAuditFixture(t, false, map[string]string{
		"bot /user/repos":                         `[{"id":7,"name":"lib","owner":{"login":"acme","id":42},"default_branch":"main","permissions":{"pull":true}},{"owner":{"login":"acme","id":43}}]`,
		"bot /repos/acme/lib/rules/branches/main": `[{"type":"required_status_checks"}]`,
		"bot /repos/acme/lib/branches/main":       `{"protected":false}`,
		"bot /repos/bot/lib":                      `{"id":9,"owner":{"login":"bot"}}`,
	})
	expectRepoChecks(t, a, map[string]string{
		"Bot repository discovery":                unverifiable,
		"acme/lib bot access":                     unverifiable,
		"acme/lib visibility":                     unverifiable,
		"acme/lib default branch required checks": unverifiable,
		"bot/lib fork":                            unverifiable,
		"bot/lib fork Actions":                    unverifiable,
	})
}

func TestReadinessOperatorProtectionIsNotBotVisibility(t *testing.T) {
	a := repositoryAuditFixture(t, true, map[string]string{
		"bot /user/repos": repoGrant,
		"bot /repos/acme/lib/rules/branches/release%2Fv1":           `[]`,
		"operator /repos/acme/lib/branches/release%2Fv1/protection": `{"required_status_checks":{"checks":[{"context":"build"}]}}`,
	})
	expectRepoChecks(t, a, map[string]string{
		"acme/lib default branch required checks": passed,
		"acme/lib bot check visibility":           unverifiable,
		"acme/lib private forking":                unverifiable,
		"bot/lib fork":                            unverifiable,
	})
}
