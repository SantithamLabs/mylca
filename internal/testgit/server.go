// Package testgit supplies real divergent repositories behind a local Smart HTTP gateway.
package testgit

import (
	"net/http"
	"net/http/cgi"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

type Server struct {
	URL, Up, Fork, Main, Branch, Human, Common string
}

func Git(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + dir, "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1", "GIT_AUTHOR_NAME=test", "GIT_AUTHOR_EMAIL=test@example.org", "GIT_COMMITTER_NAME=test", "GIT_COMMITTER_EMAIL=test@example.org"}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v %s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

func New(t *testing.T, format string, wrap func(http.Handler) http.Handler) *Server {
	t.Helper()
	dir := t.TempDir()
	s := &Server{Up: filepath.Join(dir, "org/renamed.git"), Fork: filepath.Join(dir, "bot/fork.git")}
	for _, repo := range []string{s.Up, s.Fork} {
		Git(t, dir, "init", "--bare", "--object-format="+format, "--template=", repo)
		Git(t, repo, "config", "http.receivepack", "true")
	}
	Git(t, dir, "init", "--object-format="+format, "--template=", "-b", "main")
	commit := func(file string) string {
		if err := os.WriteFile(filepath.Join(dir, file), []byte(file), 0600); err != nil {
			t.Fatal(err)
		}
		Git(t, dir, "add", file)
		Git(t, dir, "commit", "-m", file)
		return Git(t, dir, "rev-parse", "HEAD")
	}
	s.Common = commit("common")
	s.Main = commit("upstream")
	Git(t, dir, "push", s.Up, "HEAD:refs/heads/main")
	s.Branch = commit("fork")
	Git(t, dir, "push", s.Fork, "HEAD:refs/heads/mylca/issue-7")
	Git(t, dir, "checkout", "--detach", s.Common)
	s.Human = commit("human")
	Git(t, dir, "push", s.Up, "HEAD:refs/pull/8/head")
	const prefix = "/gateway/git"
	var h http.Handler = &cgi.Handler{Path: filepath.Join(Git(t, dir, "--exec-path"), "git-http-backend"), Root: prefix, Env: []string{"GIT_PROJECT_ROOT=" + dir, "GIT_HTTP_EXPORT_ALL=1", "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1"}}
	if wrap != nil {
		h = wrap(h)
	}
	server := httptest.NewServer(h)
	t.Cleanup(server.Close)
	s.URL = server.URL + prefix + "/"
	return s
}
