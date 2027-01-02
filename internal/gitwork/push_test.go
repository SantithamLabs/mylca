//go:build integration

package gitwork

import (
	"errors"
	"github.com/dkh/mylca/internal/testgit"
	"net/http"
	"path/filepath"
	"sync/atomic"
	"testing"
)

func TestGuardedPush(t *testing.T) {
	var reject atomic.Bool
	var posts atomic.Int32
	server := testgit.New(t, "sha1", func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == "POST" && filepath.Base(r.URL.Path) == "git-receive-pack" {
				posts.Add(1)
				if reject.Load() {
					w.WriteHeader(413)
					return
				}
			}
			h.ServeHTTP(w, r)
		})
	})
	ctx := t.Context()
	target, e := targets()
	e.PRNumber = 9
	target.HeadSHA = server.Branch
	root := t.TempDir()
	checkout := session(t, root, server.URL)
	p, err := checkout.Fetch(ctx, target, e, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = checkout.Install(ctx, p, "bot", "99+bot@users.noreply.github.com"); err != nil {
		t.Fatal(err)
	}
	project := filepath.Join(root, "project")
	git := func(args ...string) string { return testgit.Git(t, project, args...) }
	git("commit", "--allow-empty", "-m", "update")
	want := git("rev-parse", "HEAD")
	git("config", "url.https://outside.invalid/.insteadOf", server.URL)
	git("remote", "add", "origin", server.Up)
	s := session(t, root, server.URL)
	reject.Store(true)
	if err := s.Push(ctx, target, e, p, want); !errors.Is(err, ErrOversized) {
		t.Fatalf("oversized: %v", err)
	}
	if id, err := s.ForkHead(ctx, target, e); err != nil || id != p.InputHeadSHA || posts.Load() != 1 {
		t.Fatalf("%s %v %d", id, err, posts.Load())
	}
	reject.Store(false)
	if err := s.Push(ctx, target, e, p, want); err != nil {
		t.Fatal(err)
	}
	if err := s.Push(ctx, target, e, p, want); !errors.Is(err, ErrStale) {
		t.Fatal("moved fork", err)
	}
	git("checkout", "--detach", server.Common)
	git("commit", "--allow-empty", "-m", "unrelated")
	if _, err := s.Candidate(ctx, p.InputHeadSHA); !errors.Is(err, ErrStale) {
		t.Fatal("non-fast-forward", err)
	}
	e.PRNumber = 0
	if err := s.Check(ctx, target, e, p); !errors.Is(err, ErrStale) {
		t.Fatal("changed base", err)
	}
	if posts.Load() != 2 {
		t.Fatal(posts.Load())
	}
}
