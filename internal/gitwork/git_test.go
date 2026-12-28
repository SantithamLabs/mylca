package gitwork

import (
	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/testgit"
	"testing"
)

func targets() (github.TurnContext, github.Event) {
	return github.TurnContext{Upstream: github.Repository{ID: 1, Owner: "org", Name: "renamed", Visibility: "private"}, Fork: github.Repository{ID: 2, Owner: "bot", Name: "fork", Visibility: "private"}, Branch: "mylca/issue-7", Base: "main"}, github.Event{RepoID: 1, ForkRepoID: 2, IssueNumber: 7, RepoFullName: "org/old"}
}
func session(t *testing.T, dir, url string) *Session {
	t.Helper()
	s, err := New(t.Context(), dir, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}
func TestFetch(t *testing.T) {
	server := testgit.New(t, nil)
	dir := t.TempDir()
	if _, err := New(t.Context(), dir, ""); err == nil {
		t.Fatal("missing connector")
	}
	target, e := targets()
	check := func(want string) {
		t.Helper()
		p, err := session(t, dir, server.URL).Fetch(t.Context(), target, e, false)
		if (err != nil) != (want == "") || p.InputHeadSHA != want {
			t.Fatalf("want %q got %+v %v", want, p, err)
		}
	}
	check(server.Main)
	target.Base = "missing"
	check("")
	target.Base = "main"
	target.Upstream.Owner = "other"
	check("")
	target.Upstream.Owner = "org"
	e.PRNumber = 9
	target.HeadSHA = server.Branch
	check(server.Branch)
	e.ForkRepoID = 3
	check("")
	e.PRNumber = 8
	e.ForkRepoID = 0
	target.HeadSHA = server.Human
	check(server.Human)
	target.HeadSHA = server.Main
	check("")
}
