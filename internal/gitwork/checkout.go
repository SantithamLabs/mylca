package gitwork

import (
	"context"
	"os"
	"path/filepath"
	"strings"
)

// Install replaces only project. The caller owns the workspace lock and
// must confirm durable prior output and tool exit before installation.
func (s *Session) Install(ctx context.Context, p Pin, authorName, authorEmail string) (string, error) {
	if !sha.MatchString(p.InputHeadSHA) {
		return "", ErrStale
	}
	var diff string
	if p.BaseSHA != "" {
		if !sha.MatchString(p.BaseSHA) {
			return "", ErrStale
		}
		base, err := s.git(ctx, "merge-base", p.BaseSHA, p.InputHeadSHA)
		if err != nil {
			return "", err
		}
		diff, err = s.git(ctx, "diff", "--no-ext-diff", "--no-textconv", strings.TrimSpace(base), p.InputHeadSHA, "--")
		if err != nil {
			return "", err
		}
	}
	if _, err := s.git(ctx, "checkout", "--quiet", "--detach", p.InputHeadSHA); err != nil {
		return "", err
	}
	if _, err := s.git(ctx, "config", "--local", "user.name", authorName); err != nil {
		return "", err
	}
	if _, err := s.git(ctx, "config", "--local", "user.email", authorEmail); err != nil {
		return "", err
	}
	project := filepath.Join(filepath.Dir(s.dir), "project")
	if err := os.RemoveAll(project); err != nil {
		return "", err
	}
	if err := os.Rename(s.dir, project); err != nil {
		return "", err
	}
	s.dir = ""
	return diff, nil
}
