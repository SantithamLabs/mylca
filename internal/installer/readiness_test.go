package installer

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

const auditOperator = "github-operator-read-only-fixture"

func readyGitHub(t *testing.T) *httptest.Server {
	t.Helper()
	gh := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("unexpected GitHub mutation: %s", r.Method)
		}
		switch r.Header.Get("Authorization") {
		case "Bearer " + sampleValidInstallConfig().GitHubPAT:
			switch r.URL.Path {
			case "/user":
				w.Header().Set("X-OAuth-Scopes", "repo, workflow")
				io.WriteString(w, `{"login":"mylca-bot"}`)
			case "/orgs/acme":
				io.WriteString(w, `{"login":"acme","id":12345678}`)
			case "/user/repos":
				io.WriteString(w, `[]`)
			default:
				t.Errorf("bot used for privileged endpoint: %s", r.URL.Path)
			}
		case "Bearer " + auditOperator:
			switch r.URL.Path {
			case "/orgs/acme":
				io.WriteString(w, `{"default_repository_permission":"none","members_can_fork_private_repositories":true}`)
			case "/orgs/acme/actions/permissions/fork-pr-workflows-private-repos":
				io.WriteString(w, safePrivatePolicy)
			case "/orgs/acme/actions/permissions/fork-pr-contributor-approval":
				io.WriteString(w, `{"approval_policy":"all_external_contributors"}`)
			case "/orgs/acme/hooks":
				io.WriteString(w, `[]`)
			default:
				t.Errorf("unexpected operator request: %s", r.URL.Path)
			}
		default:
			t.Error("wrong GitHub credential")
			w.WriteHeader(http.StatusUnauthorized)
		}
	}))
	t.Cleanup(gh.Close)
	return gh
}

func TestGitHubReadinessBlocksUnsafeStarts(t *testing.T) {
	for _, tc := range []struct{ name, want string }{
		{"wrong id", failed}, {"wrong case", failed}, {"extra scope", failed}, {"wrong owner", failed},
		{"rate limit", unverifiable}, {"base read", failed}, {"reuse", failed}, {"redirect", unverifiable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gh := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/user":
					scopes := "repo, workflow"
					if tc.name == "extra scope" {
						scopes += ", admin:org"
					}
					w.Header().Set("X-OAuth-Scopes", scopes)
					if tc.name == "wrong owner" {
						io.WriteString(w, `{"login":"wrong-account"}`)
					} else {
						io.WriteString(w, `{"login":"mylca-bot"}`)
					}
				case "/orgs/acme":
					switch tc.name {
					case "wrong id":
						io.WriteString(w, `{"login":"acme","id":42}`)
					case "wrong case":
						io.WriteString(w, `{"login":"Acme","id":12345678}`)
					case "rate limit":
						http.Error(w, auditOperator, http.StatusTooManyRequests)
					case "redirect":
						http.Redirect(w, r, "/unexpected", http.StatusFound)
					default:
						io.WriteString(w, `{"login":"acme","id":12345678,"default_repository_permission":"read"}`)
					}
				case "/unexpected":
					t.Error("followed GitHub redirect with credentials")
				default:
					http.Error(w, auditOperator, http.StatusForbidden)
				}
			}))
			defer gh.Close()
			s, err := NewServer(Options{GitHubAPIBaseURL: gh.URL, Port: 8090,
				CredentialDetector: CredentialDetector{LookupEnv: func(string) (string, bool) { return "fly-local", true }},
				StepSpecs:          func(ValidatedConfig) []StepSpec { t.Fatal("started provisioning"); return nil },
			})
			if err != nil {
				t.Fatal(err)
			}
			in := auditRequest{InstallConfig: sampleValidInstallConfig(), OperatorToken: auditOperator}
			if tc.name == "reuse" {
				in.OperatorToken = in.GitHubPAT
			}
			data, _ := json.Marshal(in)
			req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8090/api/runs", strings.NewReader(string(data)))
			req.Header.Set("Origin", "http://127.0.0.1:8090")
			req.Header.Set(csrfHeaderName, s.CSRFToken())
			resp := httptest.NewRecorder()
			s.Handler().ServeHTTP(resp, req)
			body := resp.Body.String()
			if resp.Code != http.StatusUnprocessableEntity || !strings.Contains(body, `"status":"`+tc.want+`"`) || strings.Contains(body, auditOperator) || strings.Contains(body, in.GitHubPAT) {
				t.Errorf("unexpected readiness result: %d %s", resp.Code, body)
			}
		})
	}
}

func TestReadinessRejectsPartialSSOResults(t *testing.T) {
	gh := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-GitHub-SSO", "partial-results; organizations=42")
		io.WriteString(w, `[]`)
	}))
	defer gh.Close()
	client := newAuditClient(t.Context(), gh.Client(), gh.URL, "bot")
	if _, complete := auditPages[auditRepository](client, "/user/repos"); complete {
		t.Error("partial SSO response was accepted as a complete list")
	}
}
