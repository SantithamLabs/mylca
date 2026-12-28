package github

import (
	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/connectors"
	"testing"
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
