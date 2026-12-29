package installer

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Credentials are bound to one API origin. Never follow redirects or pagination
// URLs supplied in responses, and never relay GitHub error bodies to the UI.
type auditClient struct {
	ctx     context.Context
	base    string
	token   string
	http    *http.Client
	limited bool
}

func newAuditClient(ctx context.Context, client *http.Client, base, token string) *auditClient {
	base = strings.TrimRight(strings.TrimSpace(base), "/")
	if base == "" {
		base = DefaultGitHubAPIBaseURL
	}
	h := &http.Client{
		Timeout:       15 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	if client != nil {
		h.Transport = client.Transport
	}
	return &auditClient{ctx: ctx, base: base, token: token, http: h}
}

func (c *auditClient) read(path string, out any) (int, http.Header) {
	if c.limited || c.ctx.Err() != nil {
		return 0, nil
	}
	req, err := http.NewRequestWithContext(c.ctx, http.MethodGet, c.base+path, nil)
	if err != nil {
		return 0, nil
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, nil
	}
	defer resp.Body.Close()
	c.limited = resp.StatusCode == http.StatusTooManyRequests || resp.Header.Get("X-RateLimit-Remaining") == "0" || resp.Header.Get("Retry-After") != ""
	if resp.StatusCode != http.StatusOK {
		return resp.StatusCode, nil
	}
	if resp.Header.Get("X-GitHub-SSO") != "" {
		// A successful partial-results response can silently omit private grants.
		return 0, nil
	}
	const limit = 4 << 20
	data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil || len(data) > limit || json.Unmarshal(data, out) != nil {
		return 0, nil
	}
	return http.StatusOK, resp.Header
}

func (c *auditClient) get(path string, out any) (int, bool) {
	status, headers := c.read(path, out)
	link := strings.Join(headers.Values("Link"), ",")
	return status, strings.Contains(link, `rel="next"`)
}

type githubOrganization struct {
	ID    int64
	Login string
}

func (c *auditClient) organization(login string) (githubOrganization, int) {
	var org githubOrganization
	status, _ := c.get("/orgs/"+login, &org)
	if status == http.StatusOK && (org.ID <= 0 || !validGitHubOrgLogin(org.Login)) {
		status = 0
	}
	return org, status
}

func auditPages[T any](client *auditClient, path string) ([]T, bool) {
	sep := "?"
	if strings.Contains(path, "?") {
		sep = "&"
	}
	var all []T
	for page := 1; page <= 100; page++ {
		var rows []T
		status, more := client.get(path+sep+"per_page=100&page="+strconv.Itoa(page), &rows)
		if status != http.StatusOK || rows == nil || (more && len(rows) == 0) {
			return all, false
		}
		all = append(all, rows...)
		if !more {
			return all, true
		}
	}
	return all, false
}
