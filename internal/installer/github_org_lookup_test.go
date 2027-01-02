//go:build integration

package installer

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestLookupGitHubOrganization(t *testing.T) {
	for _, tc := range []struct {
		name, login, pat string
		githubStatus     int
		githubBody       string
		wantStatus       int
	}{
		{"public", " acme ", "", 200, `{"login":"Acme","id":9007199254740993}`, 200},
		{"authenticated", "acme", " bot-token ", 200, `{"login":"Acme","id":9007199254740993}`, 200},
		{"invalid login", "acme/../user", "", 0, "", 400},
		{"not found", "acme", "bot-token", 404, "private error body", 404},
		{"rate limited", "acme", "", 429, "private error body", 502},
		{"missing ID", "acme", "", 200, `{"login":"Acme"}`, 502},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gh := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.githubStatus == 0 {
					t.Error("invalid login reached GitHub")
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				wantAuth := ""
				if tc.pat != "" {
					wantAuth = "Bearer bot-token"
				}
				if r.Method != http.MethodGet || r.URL.RequestURI() != "/orgs/acme" || r.Header.Get("Authorization") != wantAuth {
					t.Error("incorrect GitHub lookup request")
				}
				w.WriteHeader(tc.githubStatus)
				fmt.Fprint(w, tc.githubBody)
			}))
			defer gh.Close()

			srv, err := NewServer(Options{Port: 8090, CSRFToken: "csrf-test", GitHubAPIBaseURL: gh.URL})
			if err != nil {
				t.Fatal(err)
			}
			body := fmt.Sprintf(`{"github_org_login":%q,"github_pat":%q}`, tc.login, tc.pat)
			req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8090/api/config/github-org", strings.NewReader(body))
			req.Header.Set("Origin", "http://127.0.0.1:8090")
			req.Header.Set(csrfHeaderName, "csrf-test")
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d", rec.Code, tc.wantStatus)
			}
			if strings.Contains(rec.Body.String(), "bot-token") || strings.Contains(rec.Body.String(), "private error body") {
				t.Fatal("lookup exposed credentials or raw GitHub errors")
			}
			if rec.Code == http.StatusOK {
				var org map[string]string
				if err := json.Unmarshal(rec.Body.Bytes(), &org); err != nil {
					t.Fatal(err)
				}
				if org["github_org_login"] != "Acme" || org["github_org_id"] != "9007199254740993" {
					t.Errorf("organization identity = %v", org)
				}
			}
		})
	}
}
