//go:build integration

package scheduler

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/connectors"
	"github.com/dkh/mylca/internal/github"
)

const gatewayPrefix = "/v1/gateway/oauth-bot/"
const discovery = `{"connections":[{"id":"oauth-bot","provider":"github","connection_type":"oauth","gateway_base_url":"http://sprite.internal/v1/gateway/oauth-bot"}]}`
const upstream = `{"id":12,"name":"current","owner":{"type":"Organization","id":42,"login":"org"},
	"visibility":"private","default_branch":"trunk","permissions":{"pull":true,"push":false}}`
const fork = `{"id":44,"name":"current","owner":{"login":"HELPER","id":99},"parent":{"id":12},
	"visibility":"private","permissions":{"push":true},"default_branch":"trunk"}`

// Exercise the real SDK and discovery paths without a network or credentials.
type fixture struct {
	t          *testing.T
	db         *sql.DB
	cfg        config.Config
	routes     map[string]string
	calls      []string
	postStatus int
}

func newFixture(t *testing.T, path string) (*Scheduler, *fixture) {
	t.Helper()
	s, db := openScheduler(t, path)
	f := &fixture{t: t, db: db, postStatus: 202, cfg: config.Config{
		GitHubBotLogin: "helper", GitHubOrgID: 42, GitHubAPIConnectorID: "oauth-bot", DefaultModel: "configured",
	}, routes: map[string]string{
		"list": discovery, "user": `{"login":"Helper","id":99}`,
		"repositories/12": upstream, "repos/helper/current": fork, "repositories/44": fork,
		"repos/org/current/issues/1":               `{"number":1,"assignees":[{"login":"other"},{"login":"HELPER"}]}`,
		"repos/org/current/issues/2":               `{"number":2,"assignees":[{"login":"helper"}]}`,
		"repos/HELPER/current/git/ref/heads/trunk": `{"ref":"refs/heads/trunk","object":{"sha":"abc"}}`,
		"repos/HELPER/current/git/commits/abc":     `{"sha":"abc"}`,
	}}
	s.prepare = (&router{state: s.state, cfg: f.cfg, gateway: connectors.Gateway{Transport: f}}).prepare
	return s, f
}

func (f *fixture) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Scheme != "http" || req.URL.Host != "sprite.internal" || req.Header.Get("Authorization") != "" {
		f.t.Fatalf("request outside the credential-free gateway: %s", req.URL)
	}
	key := strings.TrimPrefix(req.URL.Path, gatewayPrefix)
	if req.URL.Path == "/v1/gateway/list" {
		key = "list"
	} else if key == req.URL.Path {
		f.t.Fatalf("missing gateway prefix: %s", req.URL)
	}
	w := httptest.NewRecorder()
	w.Header().Set("Content-Type", "application/json")
	if key == "user/repos" {
		q := req.URL.Query()
		if q.Get("visibility") != "public" || q.Get("affiliation") != "collaborator,organization_member" {
			f.t.Fatalf("wrong grants query: %s", req.URL)
		}
		key += "/" + q.Get("page")
		if key == "user/repos/1" && f.routes["user/repos/2"] != "" {
			w.Header().Set("Link", `<https://api.github.com/user/repos?page=2>; rel="next"`)
		}
	}
	f.calls = append(f.calls, key)
	if key == "repos/org/current/forks" && req.Method == "POST" {
		var body map[string]any
		if err := json.NewDecoder(req.Body).Decode(&body); err != nil || len(body) != 0 {
			f.t.Fatalf("fork body = %v, %v", body, err)
		}
		count(f.t, f.db, 1, `SELECT count(*) FROM inbox WHERE processed_at IS NULL AND retry_after IS NOT NULL
			AND json_extract(routing_json,'$.destination') = 'helper/current'
			AND json_extract(routing_json,'$.phase') = 'requesting'`)
		if f.postStatus == 0 {
			return nil, errors.New("lost response with private content")
		}
		w.WriteHeader(f.postStatus)
		fmt.Fprint(w, `{"message":"private content"}`)
		return w.Result(), nil
	}
	body, ok := f.routes[key]
	if !ok || req.Method != "GET" {
		f.t.Fatalf("unexpected gateway call %s %s", req.Method, key)
	}
	switch body {
	case "missing":
		w.WriteHeader(404)
	case "unavailable":
		w.WriteHeader(503)
	case "denied":
		w.WriteHeader(403)
	case "redirect":
		w.Header().Set("Location", "https://api.github.com/user")
		w.WriteHeader(302)
	default:
		fmt.Fprint(w, body)
	}
	return w.Result(), nil
}

func review(id string) github.Event {
	return github.Event{DeliveryID: id, RepoID: 12, RepoFullName: "org/old", PRNumber: 7, BaseRef: "release",
		EventType: "pull_request", Action: "review_requested", Sender: &github.User{Login: "maintainer"},
		PRAuthor: &github.User{Login: "human"}, RequestedReviewer: &github.User{Login: "HELPER", ID: 99}}
}

func drain(t *testing.T, s *Scheduler) {
	t.Helper()
	if err := s.Drain(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestRouteAssignmentAndReview(t *testing.T) {
	s, f := newFixture(t, t.TempDir()+"/state.db")
	event := assignment("first", 1)
	event.Sender = &github.User{Login: "someone"}
	record(t, s, event)
	drain(t, s)
	count(t, f.db, 1, `SELECT count(*) FROM tasks WHERE repo_id=12 AND repo_full_name='org/current'
		AND fork_repo_id=44 AND issue_number=1 AND branch_name='mylca/issue-1' AND pr_base_ref='trunk'
		AND model_alias='configured' AND state='PROVISIONING' AND generation=0 AND sprite_name IS NULL`)
	count(t, f.db, 1, `SELECT count(*) FROM turns WHERE mode='CODE' AND dedup_key='first' AND status='QUEUED'
		AND queued_at=ready_after AND json_extract(payload_json,'$.fork_repo_id')=44
		AND json_extract(payload_json,'$.assignee.login')='helper'`)
	if inserted, err := s.state.RecordDelivery(t.Context(), event, time.Now()); inserted || err != nil {
		t.Fatalf("duplicate = %v, %v", inserted, err)
	}
	execute(t, f.db, "UPDATE tasks SET state='DORMANT', model_alias='chosen', pr_number=11")
	f.calls = nil
	record(t, s, assignment("fresh", 1))
	drain(t, s)
	if !slices.Contains(f.calls, "repositories/44") || slices.Contains(f.calls, "repos/helper/current") {
		t.Fatalf("stored fork lookup = %v", f.calls)
	}
	count(t, f.db, 1, "SELECT count(*) FROM tasks WHERE state='DORMANT' AND pr_number=11 AND model_alias='chosen'")
	count(t, f.db, 2, "SELECT count(*) FROM turns WHERE mode='CODE'")

	f.calls = nil
	record(t, s, review("review"))
	drain(t, s)
	execute(t, f.db, "UPDATE tasks SET state='DORMANT', model_alias='chosen' WHERE pr_number=7")
	record(t, s, review("again"))
	drain(t, s)
	if !slices.Equal(f.calls, []string{"list", "user", "repositories/12", "list", "user", "repositories/12"}) {
		t.Fatalf("review requests made unexpected calls: %v", f.calls)
	}
	count(t, f.db, 1, "SELECT count(*) FROM tasks WHERE pr_number=7 AND pr_base_ref='release' AND fork_repo_id IS NULL AND model_alias='chosen'")
	count(t, f.db, 2, `SELECT count(*) FROM turns WHERE mode='REVIEW' AND ready_after=queued_at
		AND json_extract(payload_json,'$.requested_reviewer.id')=99 AND json_extract(payload_json,'$.pr_number')=7`)
}

func TestIgnoreOtherTargets(t *testing.T) {
	s, f := newFixture(t, t.TempDir()+"/state.db")
	other := assignment("other", 1)
	other.Assignee.Login = "human"
	team := review("team")
	team.RequestedReviewer = nil
	team.RequestedTeam = "helpers"
	unrelated := review("unrelated")
	unrelated.RequestedReviewer.Login = "someone"
	bot := review("bot")
	bot.PRAuthor.Login = "Helper"
	for _, event := range []github.Event{other, team, unrelated, bot} {
		record(t, s, event)
	}
	drain(t, s)
	if len(f.calls) != 0 {
		t.Fatalf("ignored events contacted gateway: %v", f.calls)
	}
	count(t, f.db, 4, "SELECT count(*) FROM inbox WHERE processed_at IS NOT NULL")
	count(t, f.db, 0, "SELECT count(*) FROM tasks")
	count(t, f.db, 0, "SELECT count(*) FROM turns")
}

func TestExplicitPublicGrant(t *testing.T) {
	for _, test := range []struct {
		name, page2     string
		queued, pending int
	}{
		{"later page", `[{"id":12}]`, 1, 0},
		{"readable only", `[]`, 0, 0},
		{"incomplete", "unavailable", 0, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			s, f := newFixture(t, t.TempDir()+"/state.db")
			f.routes["repositories/12"] = strings.Replace(upstream, "private", "public", 1)
			f.routes["repos/helper/current"] = strings.Replace(fork, "private", "public", 1)
			f.routes["user/repos/1"] = `[{"id":55,"name":"current"}]`
			f.routes["user/repos/2"] = test.page2
			record(t, s, assignment("public", 1))
			drain(t, s)
			count(t, f.db, test.queued, "SELECT count(*) FROM tasks")
			count(t, f.db, test.queued, "SELECT count(*) FROM turns")
			count(t, f.db, test.pending, "SELECT count(*) FROM inbox WHERE processed_at IS NULL")
			if !slices.Contains(f.calls, "user/repos/2") || (test.queued == 0 && slices.Contains(f.calls, "repos/helper/current")) {
				t.Fatalf("public grant calls: %v", f.calls)
			}
		})
	}
}

func TestForkCreationAndReadiness(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		path := t.TempDir() + "/state.db"
		s, f := newFixture(t, path)
		f.routes["repos/helper/current"] = "missing"
		record(t, s, assignment("a", 1))
		record(t, s, assignment("b", 2))
		record(t, s, review("unrelated"))
		drain(t, s)
		count(t, f.db, 2, `SELECT count(*) FROM inbox WHERE processed_at IS NULL AND retry_after IS NOT NULL
			AND json_extract(routing_json,'$.phase')='accepted'`)
		count(t, f.db, 1, "SELECT count(*) FROM tasks WHERE pr_number=7")
		count(t, f.db, 0, "SELECT count(*) FROM turns WHERE mode='CODE'")
		if !slices.Contains(f.calls, "repos/org/current/forks") {
			t.Fatal("fork not requested")
		}
		if err := s.state.Close(); err != nil {
			t.Fatal(err)
		}
		s, f = newFixture(t, path)
		f.routes["repos/helper/current"] = "missing"
		drain(t, s)
		if len(f.calls) != 0 {
			t.Fatalf("early retry: %v", f.calls)
		}
		time.Sleep(time.Second)
		drain(t, s)
		f.routes["repos/helper/current"] = fork
		f.routes["repos/HELPER/current/git/ref/heads/trunk"] = "missing"
		time.Sleep(time.Second)
		drain(t, s)
		f.routes["repos/HELPER/current/git/ref/heads/trunk"] = `{"ref":"refs/heads/trunk","object":{"sha":"abc"}}`
		f.routes["repos/HELPER/current/git/commits/abc"] = "missing"
		time.Sleep(time.Second)
		drain(t, s)
		count(t, f.db, 0, "SELECT count(*) FROM tasks WHERE issue_number IS NOT NULL")
		f.routes["repos/HELPER/current/git/commits/abc"] = `{"sha":"abc"}`
		f.routes["repos/org/current/issues/2"] = `{"number":2,"assignees":[]}`
		time.Sleep(time.Second)
		drain(t, s)
		if slices.Contains(f.calls, "repos/org/current/forks") {
			t.Fatal("repeated creation after 202")
		}
		count(t, f.db, 1, "SELECT count(*) FROM tasks WHERE issue_number=1 AND fork_repo_id=44")
		count(t, f.db, 1, "SELECT count(*) FROM turns WHERE mode='CODE'")
		count(t, f.db, 1, "SELECT count(*) FROM inbox WHERE delivery_id='b' AND processed_at IS NOT NULL AND routing_json LIKE '%assigned%'")
	})
}

func TestConnectorFailsClosed(t *testing.T) {
	for _, test := range []struct {
		name, key, response string
	}{
		{"missing", "list", `{"connections":[]}`},
		{"restricted", "list", `{"restricted":[{"id":"oauth-bot","provider":"github"}]}`},
		{"discovery denied", "list", "denied"},
		{"provider", "list", strings.Replace(discovery, "github", "custom_api", 1)},
		{"ambiguous", "list", strings.Replace(discovery, "]", `,{"id":"oauth-bot","provider":"github"}]`, 1)},
		{"external URL", "list", strings.Replace(discovery, "http://sprite.internal", "https://api.github.com", 1)},
		{"wrong account", "user", `{"login":"someone-else"}`},
		{"denied account", "user", "denied"},
		{"redirect", "user", "redirect"},
	} {
		t.Run(test.name, func(t *testing.T) {
			s, f := newFixture(t, t.TempDir()+"/state.db")
			f.routes[test.key] = test.response
			record(t, s, review("request"))
			drain(t, s)
			want := []string{"list"}
			if test.key == "user" {
				want = append(want, "user")
			}
			if !slices.Equal(f.calls, want) {
				t.Fatalf("gateway calls: %v", f.calls)
			}
			count(t, f.db, 1, "SELECT count(*) FROM inbox WHERE processed_at IS NULL AND routing_json LIKE '%connector%'")
			count(t, f.db, 0, "SELECT count(*) FROM tasks")
			count(t, f.db, 0, "SELECT count(*) FROM turns")
		})
	}
}

func TestRejectIneligibleRepositories(t *testing.T) {
	for _, test := range []struct{ name, key, response string }{
		{"wrong organization", "repositories/12", strings.Replace(upstream, "42", "43", 1)},
		{"not organization", "repositories/12", strings.Replace(upstream, "Organization", "User", 1)},
		{"internal", "repositories/12", strings.Replace(upstream, "private", "internal", 1)},
		{"not found", "repositories/12", "missing"},
		{"no read", "repositories/12", strings.Replace(upstream, "true", "false", 1)},
		{"write", "repositories/12", strings.Replace(upstream, "false", "true", 1)},
		{"wrong parent", "repos/helper/current", strings.Replace(fork, `"id":12`, `"id":13`, 1)},
		{"wrong owner", "repos/helper/current", strings.Replace(fork, "HELPER", "other", 1)},
		{"wrong visibility", "repos/helper/current", strings.Replace(fork, "private", "public", 1)},
		{"no fork write", "repos/helper/current", strings.Replace(fork, "true", "false", 1)},
	} {
		t.Run(test.name, func(t *testing.T) {
			s, f := newFixture(t, t.TempDir()+"/state.db")
			f.routes[test.key] = test.response
			record(t, s, assignment("no", 1))
			drain(t, s)
			count(t, f.db, 1, `SELECT count(*) FROM inbox WHERE processed_at IS NOT NULL
				AND json_extract(routing_json,'$.phase')='blocked' AND json_extract(routing_json,'$.reason') != ''`)
			count(t, f.db, 0, "SELECT count(*) FROM tasks")
			count(t, f.db, 0, "SELECT count(*) FROM turns")
			if slices.Contains(f.calls, "repos/org/current/forks") {
				t.Fatal("tried to create a fork for a rejected assignment")
			}
		})
	}
}

func TestForkRequestRecovery(t *testing.T) {
	for _, test := range []struct {
		name   string
		status int
		phase  string
	}{
		{"lost response", 0, "ambiguous"},
		{"conflict", 422, "conflict"},
		{"denied", 403, "blocked"},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, f := newFixture(t, t.TempDir()+"/state.db")
				f.routes["repos/helper/current"] = "missing"
				f.postStatus = test.status
				record(t, s, assignment("request", 1))
				drain(t, s)
				count(t, f.db, 0, "SELECT count(*) FROM tasks")
				count(t, f.db, 0, "SELECT count(*) FROM turns")
				count(t, f.db, 1, `SELECT count(*) FROM inbox WHERE routing_json NOT LIKE '%private content%'
					AND json_extract(routing_json,'$.phase')='`+test.phase+`'`)
				f.calls = nil
				time.Sleep(time.Minute)
				if test.status == 403 {
					drain(t, s)
					if len(f.calls) != 0 {
						t.Fatal("retried a policy denial")
					}
					record(t, s, assignment("fresh", 1))
				}
				f.routes["repos/helper/current"] = fork
				drain(t, s)
				if !slices.Contains(f.calls, "repos/helper/current") || slices.Contains(f.calls, "repos/org/current/forks") {
					t.Fatalf("did not reconcile recorded destination: %v", f.calls)
				}
				count(t, f.db, 1, "SELECT count(*) FROM turns WHERE mode='CODE'")
			})
		})
	}
}

func TestSharedForkWithOneUnavailableIssue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, f := newFixture(t, t.TempDir()+"/state.db")
		f.routes["repos/helper/current"] = "missing"
		record(t, s, assignment("a", 1))
		record(t, s, assignment("b", 2))
		drain(t, s)
		f.routes["repos/org/current/issues/1"] = "unavailable"
		f.routes["repos/helper/current"] = fork
		time.Sleep(time.Second)
		drain(t, s)
		count(t, f.db, 1, "SELECT count(*) FROM inbox WHERE delivery_id='a' AND processed_at IS NULL")
		count(t, f.db, 1, "SELECT count(*) FROM turns WHERE dedup_key='b'")
	})
}

func TestStoredForkCannotBeReplaced(t *testing.T) {
	s, f := newFixture(t, t.TempDir()+"/state.db")
	record(t, s, assignment("a", 1))
	drain(t, s)
	f.calls = nil
	f.routes["repositories/44"] = "missing"
	f.routes["repos/helper/current"] = strings.Replace(fork, "44", "45", 1)
	record(t, s, assignment("b", 1))
	drain(t, s)
	count(t, f.db, 1, "SELECT count(*) FROM tasks WHERE fork_repo_id=44")
	count(t, f.db, 1, "SELECT count(*) FROM turns")
	if slices.Contains(f.calls, "repos/helper/current") || slices.Contains(f.calls, "repos/org/current/forks") {
		t.Fatalf("attempted to replace stored fork: %v", f.calls)
	}
}
