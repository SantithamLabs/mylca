package github

import (
	"github.com/dkh/mylca/internal/connectors"
	"strings"
	"testing"
)

func TestCodePublication(t *testing.T) {
	g := newFakeWorkerGateway(t)
	a, err := ConnectWorker(t.Context(), connectors.Gateway{Transport: g}, workerCfg(), true)
	if err != nil {
		t.Fatal(err)
	}
	target := TurnContext{Upstream: Repository{ID: 1, Owner: "org", Name: "repo"}, Fork: Repository{ID: 2, Owner: "helper-bot"}, Base: "main", Branch: "mylca/issue-1", Title: "Title"}
	p := Publication{TurnID: "turn-1", Outcome: "PUSHED", Summary: "summary", Commit: "abc"}
	e := Event{IssueNumber: 1}
	write := func(route, response string, want int64) {
		t.Helper()
		const path = "/v1/gateway/oauth-v1/repos/org/repo/"
		method, sub, _ := strings.Cut(route, " ")
		g.userRoutes[path+sub] = fakeResponse{status: 200, body: response}
		id, err := a.API.Write(t.Context(), target, e, p)
		calls := g.snapshotCalls()
		if err != nil || id != want || calls[len(calls)-1] != method+" "+path+sub {
			t.Fatalf("%v %d %v", err, id, calls)
		}
	}
	pr := `{"number":3,"user":{"login":"helper-bot","id":99},"base":{"ref":"main","repo":{"id":1}},"head":{"ref":"mylca/issue-1","repo":{"id":2},"sha":"abc"},"body":"<!-- mylca-turn:turn-1 -->"}`
	write("POST pulls", pr, 3)
	e.PRNumber = 3
	write("PATCH pulls/3", pr, 3)
	p.Outcome = "NO_CHANGES"
	c := `{"id":4,"user":{"login":"helper-bot","id":99},"body":"<!-- mylca-turn:turn-1 -->"}`
	write("POST issues/3/comments", c, 4)
	e.PRNumber = 0
	p.Outcome = "BLOCKED"
	write("POST issues/1/comments", c, 4)
}
