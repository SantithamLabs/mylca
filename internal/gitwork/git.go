// Package gitwork handles Worker checkouts and Git Connector traffic.
package gitwork

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"strings"

	"github.com/dkh/mylca/internal/github"
)

var (
	sha          = regexp.MustCompile("^[0-9a-f]{40}$")
	name         = regexp.MustCompile("^[a-zA-Z0-9._-]+$")
	ErrStale     = errors.New("Git target changed")
	ErrOversized = errors.New("Git Connector rejected the push (HTTP 413)")
)

// Session is created afresh for every fetch or publication. No operation
// runs Git in a checkout after it has been handed to the agent.
type Session struct {
	dir, gateway string
	objects      string
}

func New(ctx context.Context, workspace, gateway string) (*Session, error) {
	u, err := url.Parse(gateway)
	if err != nil || u.Scheme != "http" || (u.Host != "sprite.internal" && u.Hostname() != "127.0.0.1") ||
		u.User != nil || u.RawQuery != "" || u.Fragment != "" || len(u.Path) < 2 || !strings.HasSuffix(u.Path, "/") {
		return nil, errors.New("invalid Git Connector")
	}
	dir, err := os.MkdirTemp(workspace, ".checkout-")
	if err != nil {
		return nil, err
	}
	s := &Session{dir: dir, gateway: gateway}
	if _, err = s.git(ctx, "init", "--quiet", "--template=", "--object-format=sha1"); err != nil {
		s.Close()
		return nil, err
	}
	return s, nil
}

func (s *Session) Close() {
	if s.dir != "" {
		os.RemoveAll(s.dir)
	}
}

func (s *Session) git(ctx context.Context, args ...string) (string, error) {
	if s.dir == "" {
		return "", errors.New("closed Git session")
	}
	flags := []string{"-c", "credential.helper=", "-c", "http.followRedirects=false", "-c", "core.hooksPath=/dev/null", "-c", "fetch.recurseSubmodules=false", "-c", "protocol.version=2"}
	cmd := exec.CommandContext(ctx, "git", append(flags, args...)...)
	cmd.Dir = s.dir
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + s.dir, "XDG_CONFIG_HOME=" + s.dir, "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=/dev/null", "GIT_TERMINAL_PROMPT=0", "GIT_ALLOW_PROTOCOL=http", "LC_ALL=C"}
	if s.objects != "" {
		cmd.Env = append(cmd.Env, "GIT_ALTERNATE_OBJECT_DIRECTORIES="+s.objects)
	}
	var diagnostic bytes.Buffer
	cmd.Stderr = &diagnostic
	out, err := cmd.Output()
	if err != nil {
		if bytes.Contains(diagnostic.Bytes(), []byte("HTTP 413")) || bytes.Contains(diagnostic.Bytes(), []byte("error: 413")) {
			return "", ErrOversized
		}
		return "", fmt.Errorf("git %s failed", args[0])
	}
	return string(out), nil
}

func (s *Session) remote(repo github.Repository) (string, error) {
	if repo.ID <= 0 {
		return "", ErrStale
	}
	for _, v := range []string{repo.Owner, repo.Name} {
		if v == "." || v == ".." || !name.MatchString(v) {
			return "", ErrStale
		}
	}
	return s.gateway + repo.FullName() + ".git", nil
}

func source(t github.TurnContext, e github.Event) (github.Repository, string, error) {
	if t.Upstream.ID != e.RepoID {
		return github.Repository{}, "", ErrStale
	}
	if e.ForkRepoID > 0 {
		if e.IssueNumber <= 0 || t.Fork.ID != e.ForkRepoID || t.Fork.ID == t.Upstream.ID || t.Fork.Visibility != t.Upstream.Visibility || strings.EqualFold(t.Upstream.Owner, t.Fork.Owner) || t.Branch != fmt.Sprintf("mylca/issue-%d", e.IssueNumber) {
			return github.Repository{}, "", ErrStale
		}
		if e.PRNumber == 0 {
			return t.Upstream, "refs/heads/" + t.Base, nil
		}
		return t.Fork, "refs/heads/" + t.Branch, nil
	}
	if e.PRNumber <= 0 {
		return github.Repository{}, "", ErrStale
	}
	return t.Upstream, fmt.Sprintf("refs/pull/%d/head", e.PRNumber), nil
}

func (s *Session) fetch(ctx context.Context, repo github.Repository, ref string) (string, error) {
	url, err := s.remote(repo)
	if err != nil {
		return "", err
	}
	if _, err = s.git(ctx, "check-ref-format", ref); err != nil {
		return "", err
	}
	if _, err = s.git(ctx, "fetch", "--no-tags", "--no-recurse-submodules", url, ref); err != nil {
		return "", err
	}
	out, err := s.git(ctx, "rev-parse", "--verify", "FETCH_HEAD^{commit}")
	id := strings.TrimSpace(out)
	if err != nil || !sha.MatchString(id) {
		return "", errors.New("invalid fetched commit")
	}
	return id, nil
}

type Pin struct {
	InputHeadSHA string `json:"input_head_sha"`
	BaseSHA      string `json:"base_sha,omitempty"`
}

func (s *Session) Fetch(ctx context.Context, t github.TurnContext, e github.Event, review bool) (Pin, error) {
	repo, ref, err := source(t, e)
	if err != nil {
		return Pin{}, err
	}
	id, err := s.fetch(ctx, repo, ref)
	if err != nil {
		return Pin{}, err
	}
	if e.PRNumber != 0 && id != t.HeadSHA {
		return Pin{}, ErrStale
	}
	p := Pin{InputHeadSHA: id}
	if review {
		p.BaseSHA, err = s.fetch(ctx, t.Upstream, "refs/heads/"+t.Base)
	}
	return p, err
}
