package github

import (
	"github.com/dkh/mylca/internal/connectors"
	"net/http"
	"strings"
	"testing"
)

func TestCurrentTurn(t *testing.T) {
	g := newFakeWorkerGateway(t)
	const prefix = "/v1/gateway/oauth-v1"
	set := func(path, body string) { g.userRoutes[prefix+path] = fakeResponse{status: 200, body: body} }
	a, err := ConnectWorker(t.Context(), connectors.Gateway{Transport: g}, workerCfg(), true)
	if err != nil {
		t.Fatal(err)
	}
	set("/repositories/1", `{"id":1,"name":"renamed","owner":{"id":42,"type":"Organization","login":"org"},"visibility":"private","permissions":{"pull":true,"push":false}}`)
	fork := `{"id":2,"name":"fork","owner":{"id":99,"login":"helper-bot"},"fork":true,"parent":{"id":1},"visibility":"private","permissions":{"push":true}}`
	set("/repositories/2", fork)
	const repo = "/repos/org/renamed"
	e := Event{RepoID: 1, ForkRepoID: 2, BaseRef: "main", IssueNumber: 3}
	check := func(mode string, ok bool) {
		t.Helper()
		_, err := a.API.LoadTurn(t.Context(), mode, e)
		if (err == nil) != ok {
			t.Fatalf("%s want eligible %t, got %v", mode, ok, err)
		}
	}
	set(repo+"/issues/3", `{"number":3,"state":"open","assignees":[]}`)
	check("CODE", false)
	set(repo+"/issues/3", `{"number":3,"state":"open","assignees":[{"id":99,"login":"helper-bot"}]}`)
	check("CODE", true)
	set("/repositories/2", strings.Replace(fork, "99", "98", 1))
	check("CODE", false)
	e = Event{RepoID: 1, PRNumber: 4, EventType: "pull_request", Action: "review_requested", RequestedReviewer: &User{Login: "helper-bot"}}
	pr := `{"number":4,"state":"open","user":{"login":"person"},"base":{"ref":"main","repo":{"id":1}},"head":{"sha":"abc"},"requested_reviewers":[{"id":99,"login":"helper-bot"}]}`
	set(repo+"/pulls/4", pr)
	check("REVIEW", true)
	set(repo+"/pulls/4", strings.Replace(pr, "open", "closed", 1))
	check("REVIEW", false)
	set(repo+"/pulls/4", strings.Replace(pr, "helper-bot", "other", 1))
	check("REVIEW", false)
	e.Comment = &Comment{ID: 6, ThreadRootID: 5, MentionsBot: true}
	e.EventType = "pull_request_review_comment"
	path := repo + "/pulls/4/comments"
	set(path, `[{"id":6,"in_reply_to_id":5}]`)
	check("REPLY", false)
	set(path, `[{"id":5},{"id":6,"in_reply_to_id":5}]`)
	check("REPLY", true)
	g.userRoutes[prefix+path] = fakeResponse{status: 200, body: "[]", header: http.Header{"Link": {`<https://outside.invalid/path?page=2>; rel="next"`}}}
	check("REPLY", false)
	calls := g.snapshotCalls()
	for _, call := range calls[len(calls)-2:] {
		if call != "GET "+prefix+path {
			t.Fatal(call)
		}
	}
}
