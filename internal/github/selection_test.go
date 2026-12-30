package github

import (
	"fmt"
	"testing"

	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/connectors"
)

func TestSelectModel(t *testing.T) {
	g := newFakeWorkerGateway(t)
	a, err := ConnectWorker(t.Context(), connectors.Gateway{Transport: g}, workerCfg(), true)
	if err != nil {
		t.Fatal(err)
	}
	e := Event{RepoID: 1, PRNumber: 7, EventType: "issue_comment", Action: "created", Comment: &Comment{ID: 3, Author: &User{ID: 10, Login: "alice"}, RequestedModel: "new", MentionsBot: true}}
	c := config.Catalog{Models: map[string]config.Model{"new": {}}}
	target := TurnContext{Upstream: Repository{ID: 1, Owner: "org", Name: "repo"}, Conversation: []Feedback{{ID: 3, AuthorID: 10, Author: "alice", Body: "@helper-bot /model new"}}}
	check := func(permission, want string) {
		t.Helper()
		g.userRoutes["/v1/gateway/oauth-v1/repos/org/repo/collaborators/alice/permission"] = fakeResponse{status: 200, body: `{"permission":"` + permission + `","user":{"id":10,"login":"alice"}}`}
		if got := a.API.SelectModel(t.Context(), c, "old", target, e); got != want {
			t.Fatal(got)
		}
	}
	check("read", "old")
	check("write", "new")
	e.Comment.Author.ID = 11
	check("admin", "old")
	e.Comment.Author.ID = 10
	e.Comment.RequestedModel = "unknown"
	check("admin", "old")
}

func TestSelectModelFromAssignedIssue(t *testing.T) {
	g := newFakeWorkerGateway(t)
	set := func(path, body string) {
		g.userRoutes["/v1/gateway/oauth-v1"+path] = fakeResponse{status: 200, body: body}
	}
	set("/repositories/1", `{"id":1,"name":"repo","owner":{"id":42,"type":"Organization","login":"org"},"visibility":"private","permissions":{"pull":true,"push":false}}`)
	set("/repositories/2", `{"id":2,"name":"fork","owner":{"id":99,"login":"helper-bot"},"fork":true,"parent":{"id":1},"visibility":"private","permissions":{"push":true}}`)
	a, err := ConnectWorker(t.Context(), connectors.Gateway{Transport: g}, workerCfg(), true)
	if err != nil {
		t.Fatal(err)
	}
	c := config.Catalog{Default: "default", Models: map[string]config.Model{"chosen": {}}}
	for _, tc := range []struct {
		name, event, body, permission string
		permissionUserID              int
		want                          string
	}{
		{"description", "issues", " \r\n/model chosen\r\nImplement the task.", "write", 10, "chosen"},
		{"reader", "issues", "/model chosen", "read", 10, "default"},
		{"wrong permission identity", "issues", "/model chosen", "admin", 11, "default"},
		{"unknown alias", "issues", "/model other", "admin", 10, "default"},
		{"command in example", "issues", "Example:\n/model chosen", "admin", 10, "default"},
		{"indented command", "issues", "    /model chosen", "admin", 10, "default"},
		{"comment", "issue_comment", "/model chosen", "admin", 10, "default"},
		{"command only in comment", "issues", "Implement the task.", "admin", 10, "default"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			set("/repos/org/repo/issues/3", fmt.Sprintf(`{"number":3,"state":"open","body":%q,"user":{"id":10,"login":"alice"},"assignees":[{"id":99,"login":"helper-bot"}]}`, tc.body))
			set("/repos/org/repo/collaborators/alice/permission", fmt.Sprintf(`{"permission":%q,"user":{"id":%d,"login":"alice"}}`, tc.permission, tc.permissionUserID))
			e := Event{RepoID: 1, ForkRepoID: 2, BaseRef: "main", IssueNumber: 3, EventType: tc.event, Action: "assigned", Sender: &User{ID: 12, Login: "bob"}}
			if tc.event == "issue_comment" {
				e.Action = "created"
			}
			if tc.event == "issue_comment" || tc.name == "command only in comment" {
				e.Comment = &Comment{ID: 1, Author: &User{ID: 10, Login: "alice"}, MentionsBot: true, RequestedModel: "chosen"}
			}
			target, err := a.API.LoadTurn(t.Context(), "CODE", e)
			if err != nil {
				t.Fatal(err)
			}
			if got := a.API.SelectModel(t.Context(), c, "", target, e); got != tc.want {
				t.Fatalf("selected %q, want %q", got, tc.want)
			}
		})
	}

	set("/repos/org/repo/issues/3", `{"number":3,"state":"open","body":"/model chosen","user":{"id":10,"login":"alice"},"assignees":[{"id":99,"login":"helper-bot"}]}`)
	g.userRoutes["/v1/gateway/oauth-v1/repos/org/repo/collaborators/alice/permission"] = fakeResponse{status: 403, body: `{"message":"Must have push access"}`}
	e := Event{RepoID: 1, ForkRepoID: 2, BaseRef: "main", IssueNumber: 3, EventType: "issues", Action: "assigned"}
	target, err := a.API.LoadTurn(t.Context(), "CODE", e)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, state, role string
		orgID, userID     int
		want              string
	}{
		{"active owner", "active", "admin", 42, 10, "chosen"},
		{"regular member", "active", "member", 42, 10, "default"},
		{"pending owner", "pending", "admin", 42, 10, "default"},
		{"different organization", "active", "admin", 43, 10, "default"},
		{"different user", "active", "admin", 42, 11, "default"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			set("/orgs/org/memberships/alice", fmt.Sprintf(`{"state":%q,"role":%q,"organization":{"id":%d},"user":{"id":%d,"login":"alice"}}`, tc.state, tc.role, tc.orgID, tc.userID))
			if got := a.API.SelectModel(t.Context(), c, "", target, e); got != tc.want {
				t.Fatalf("selected %q, want %q", got, tc.want)
			}
		})
	}
}
