package gitwork

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"

	"github.com/dkh/mylca/internal/github"
)

// Read only the detached HEAD. Never let project/.git/config, hooks,
// remotes, refs or URL rewrites control a publication command.
func (s *Session) Candidate(ctx context.Context, input string) (string, error) {
	dir := filepath.Join(filepath.Dir(s.dir), "project", ".git")
	head, err := os.ReadFile(filepath.Join(dir, "HEAD"))
	id := strings.TrimSpace(string(head))
	if err != nil || len(id) != len(input) || !ValidObjectID(id) || id == input {
		return "", ErrStale
	}
	if err = s.initFor(ctx, input); err != nil {
		return "", err
	}
	s.objects = filepath.Join(dir, "objects")
	if _, err = s.git(ctx, "merge-base", "--is-ancestor", input, id); err != nil {
		return "", ErrStale
	}
	return id, nil
}

func (s *Session) readRef(ctx context.Context, repo github.Repository, ref string) (string, error) {
	remote, err := s.remote(repo)
	if err != nil {
		return "", err
	}
	if _, err = s.git(ctx, "check-ref-format", ref); err != nil {
		return "", err
	}
	return s.lsRemote(ctx, remote, ref)
}

func (s *Session) lsRemote(ctx context.Context, remote, ref string) (string, error) {
	out, err := s.git(ctx, "ls-remote", "--refs", remote, ref)
	if err != nil || out == "" {
		return "", err
	}
	fields := strings.Fields(out)
	if len(fields) != 2 || fields[1] != ref || !ValidObjectID(fields[0]) {
		return "", errors.New("unexpected Git ref")
	}
	return fields[0], nil
}

func (s *Session) Check(ctx context.Context, t github.TurnContext, e github.Event, p Pin) error {
	repo, ref, err := source(t, e)
	if err != nil {
		return err
	}
	id, err := s.readRef(ctx, repo, ref)
	if err != nil {
		return err
	}
	if id == "" || id != p.InputHeadSHA || (e.PRNumber > 0 && t.HeadSHA != id) {
		return ErrStale
	}
	if p.BaseSHA != "" {
		base, err := s.readRef(ctx, t.Upstream, "refs/heads/"+t.Base)
		if err != nil {
			return err
		}
		if base != p.BaseSHA {
			return ErrStale
		}
	}
	return nil
}

func (s *Session) ForkHead(ctx context.Context, t github.TurnContext, e github.Event) (string, error) {
	if _, _, err := source(t, e); err != nil || e.ForkRepoID <= 0 {
		return "", ErrStale
	}
	return s.readRef(ctx, t.Fork, "refs/heads/"+t.Branch)
}

// Push uses a normal non-forced refspec. A trusted pre-push hook also checks
// the server advertisement, including races where a branch was deleted or
// rewound. receive-pack itself compares that advertised old ID on update.
func (s *Session) Push(ctx context.Context, t github.TurnContext, e github.Event, p Pin, want string) error {
	id, err := s.Candidate(ctx, p.InputHeadSHA)
	if err != nil || id != want {
		return ErrStale
	}
	old, err := s.ForkHead(ctx, t, e)
	if err != nil {
		return err
	}
	if e.PRNumber > 0 && old != p.InputHeadSHA || e.PRNumber == 0 && old != "" {
		return ErrStale
	}
	if err = s.Check(ctx, t, e, p); err != nil {
		return err
	}
	remote, err := s.remote(t.Fork)
	if err != nil {
		return err
	}
	ref := "refs/heads/" + t.Branch
	if old == "" {
		old = strings.Repeat("0", len(id))
	}
	hook := "#!/bin/sh\nread -r src new dst old || exit 1\n[ \"$new $dst $old\" = '" + id + " " + ref + " " + old + "' ] || exit 1\n! read -r extra\n"
	if err = os.WriteFile(filepath.Join(s.dir, "pre-push"), []byte(hook), 0700); err != nil {
		return err
	}
	_, err = s.git(ctx, "-c", "core.hooksPath="+s.dir, "push", "--no-follow-tags", "--recurse-submodules=no", remote, id+":"+ref)
	if err != nil {
		return err
	}
	actual, err := s.ForkHead(ctx, t, e)
	if err != nil {
		return err
	}
	if actual != want {
		return ErrStale
	}
	return nil
}
