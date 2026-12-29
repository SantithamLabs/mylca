package installer

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func policyAudit(t *testing.T, serve http.HandlerFunc) *githubAudit {
	t.Helper()
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.Header.Get("Authorization") != "Bearer operator" {
			t.Error("expected read-only operator access")
			w.WriteHeader(http.StatusForbidden)
			return
		}
		serve(w, r)
	}))
	t.Cleanup(s.Close)
	return &githubAudit{
		ctx: t.Context(), org: "acme", orgID: 42, login: "bot",
		bot:      &auditClient{ctx: t.Context(), base: s.URL, token: "bot", http: s.Client()},
		operator: &auditClient{ctx: t.Context(), base: s.URL, token: "operator", http: s.Client()},
	}
}

const safePrivatePolicy = `{
	"run_workflows_from_fork_pull_requests":true,
	"require_approval_for_fork_pr_workflows":true,
	"send_write_tokens_to_workflows":false,
	"send_secrets_and_variables":false
}`

func TestOrganizationPolicies(t *testing.T) {
	for _, tc := range []struct {
		name, org, base, fork string
	}{
		{"safe", `{"default_repository_permission":"none","members_can_fork_private_repositories":true}`, passed, passed},
		{"unsafe", `{"default_repository_permission":"read","members_can_fork_private_repositories":false}`, failed, failed},
		{"partial", `{"default_repository_permission":"none","members_can_fork_private_repositories":null}`, passed, unverifiable},
		{"redacted", `{}`, unverifiable, unverifiable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := policyAudit(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/orgs/acme":
					io.WriteString(w, tc.org)
				case "/orgs/acme/actions/permissions/fork-pr-contributor-approval":
					io.WriteString(w, `{"approval_policy":"all_external_contributors"}`)
				case "/orgs/acme/actions/permissions/fork-pr-workflows-private-repos":
					io.WriteString(w, safePrivatePolicy)
				default:
					t.Errorf("unexpected request to %s", r.URL.Path)
				}
			})
			a.policies("")
			want := map[string]string{
				"Organization base permissions":          tc.base,
				"Organization private forking":           tc.fork,
				"Organization public fork PR approval":   passed,
				"Organization private fork PR workflows": passed,
				"Organization webhook":                   notApplicable,
			}
			for _, c := range a.checks {
				if c.Status != want[c.Name] {
					t.Errorf("%s: got %s, want %s", c.Name, c.Status, want[c.Name])
				}
				delete(want, c.Name)
			}
			if len(want) != 0 {
				t.Errorf("missing checks: %v", want)
			}
		})
	}
}

func TestPoliciesWithoutOperator(t *testing.T) {
	a := policyAudit(t, func(http.ResponseWriter, *http.Request) { t.Error("unexpected request") })
	a.operator = nil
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

func TestRepositoryWorkflowPolicy(t *testing.T) {
	for _, tc := range []struct {
		name, visibility, response, want string
	}{
		{"first timers", "public", `{"approval_policy":"first_time_contributors"}`, failed},
		{"unknown policy", "public", `{"approval_policy":"unknown"}`, unverifiable},
		{"forbidden", "public", "", unverifiable},
		{"disabled", "private", `{"run_workflows_from_fork_pull_requests":false}`, failed},
		{"no approval", "private", `{"require_approval_for_fork_pr_workflows":false}`, failed},
		{"write tokens", "private", `{"send_write_tokens_to_workflows":true}`, failed},
		{"secrets", "private", `{"send_secrets_and_variables":true}`, failed},
		{"partial", "private", strings.Replace(safePrivatePolicy, "false", "null", 1), unverifiable},
		{"safe", "private", safePrivatePolicy, passed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := policyAudit(t, func(w http.ResponseWriter, r *http.Request) {
				if !strings.HasPrefix(r.URL.Path, "/repos/acme/app/actions/permissions/") {
					t.Errorf("wrong scope: %s", r.URL.Path)
				}
				if tc.response == "" {
					w.WriteHeader(http.StatusForbidden)
				}
				io.WriteString(w, tc.response)
			})
			a.workflowPolicy("/repos/acme/app", tc.visibility, "acme/app")
			if len(a.checks) != 1 || a.checks[0].Status != tc.want {
				t.Errorf("got %v, want %s", a.checks, tc.want)
			}
		})
	}
}

func TestOrganizationWebhookPolicy(t *testing.T) {
	const target = "https://example.org/webhooks/github"
	const hook = `{"active":true,"config":{"url":"` + target + `","content_type":"json"},"events":["workflow_run","issues","issue_comment","pull_request","pull_request_review","pull_request_review_comment"]}`
	const unrelated = `{"config":{"url":"https://elsewhere.example/"}}`
	for _, tc := range []struct {
		name, first, second, want string
	}{
		{"paginated", unrelated, hook, passed},
		{"duplicate", hook, hook, failed},
		{"incomplete", hook, "denied", unverifiable},
		{"unknown destination", hook + `,{}`, "", unverifiable},
		{"wrong url", unrelated, "", failed},
		{"inactive", strings.Replace(hook, "true", "false", 1), "", failed},
		{"missing activation", strings.Replace(hook, "true", "null", 1), "", unverifiable},
		{"form", strings.Replace(hook, "json", "form", 1), "", failed},
		{"missing events", strings.Replace(hook, "events", "other", 1), "", unverifiable},
		{"duplicate event", strings.Replace(hook, "workflow_run", "issues", 1), "", failed},
		{"extra event", strings.Replace(hook, `"issues"`, `"issues","check_suite"`, 1), "", failed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := policyAudit(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/orgs/acme/hooks" {
					t.Errorf("wrong endpoint: %s", r.URL.Path)
				}
				page := tc.first
				if r.URL.Query().Get("page") == "2" {
					if tc.second == "denied" {
						w.WriteHeader(http.StatusForbidden)
						return
					}
					page = tc.second
				} else if tc.second != "" {
					w.Header().Set("Link", `</orgs/acme/hooks?page=2>; rel="next"`)
				}
				io.WriteString(w, "["+page+"]")
			})
			if got := a.webhookPolicy("/orgs/acme", target); got != tc.want {
				t.Errorf("got %s, want %s", got, tc.want)
			}
		})
	}
}
