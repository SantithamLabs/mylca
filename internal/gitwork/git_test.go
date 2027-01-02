//go:build integration

package gitwork

import (
	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/testgit"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func targets() (github.TurnContext, github.Event) {
	return github.TurnContext{Upstream: github.Repository{ID: 1, Owner: "org", Name: "renamed", Visibility: "private"}, Fork: github.Repository{ID: 2, Owner: "bot", Name: "fork", Visibility: "private"}, Branch: "mylca/issue-7", Base: "main"}, github.Event{RepoID: 1, ForkRepoID: 2, IssueNumber: 7, RepoFullName: "org/old"}
}
func session(t *testing.T, dir, url string) *Session {
	t.Helper()
	s, err := New(dir, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}
func TestFetch(t *testing.T) {
	server := testgit.New(t, "sha1", nil)
	dir := t.TempDir()
	if _, err := New(dir, ""); err == nil {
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

func TestInstall(t *testing.T) {
	server := testgit.New(t, "sha1", nil)
	root := t.TempDir()
	project := filepath.Join(root, "project")
	ctx := t.Context()
	target, e := targets()
	for _, file := range []string{"project/common", "project/ignored", "project/.gitignore", "project/untracked", ".context/history", "cache/data", "diagnostics/log"} {
		path := filepath.Join(root, file)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("ignored"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	e.ForkRepoID = 0
	e.PRNumber = 8
	target.HeadSHA = server.Human
	s := session(t, root, server.URL)
	pin, err := s.Fetch(ctx, target, e, true)
	if err != nil {
		t.Fatal(err)
	}
	diff, err := s.Install(ctx, pin, "bot", "99+bot@users.noreply.github.com")
	if err != nil || !strings.Contains(diff, "+human") || strings.Contains(diff, "upstream") {
		t.Fatalf("diff %q %v", diff, err)
	}
	if testgit.Git(t, project, "rev-parse", "HEAD") != server.Human || testgit.Git(t, project, "branch", "--show-current") != "" {
		t.Fatal("wrong checkout")
	}
	for _, file := range []string{"ignored", "untracked", ".gitignore"} {
		if _, err := os.Stat(filepath.Join(project, file)); !os.IsNotExist(err) {
			t.Fatal(file)
		}
	}
	for _, file := range []string{".context/history", "cache/data", "diagnostics/log", "project/common"} {
		if _, err := os.Stat(filepath.Join(root, file)); err != nil {
			t.Fatal(err)
		}
	}
}
