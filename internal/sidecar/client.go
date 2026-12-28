// Package sidecar talks to a Worker Sprite's private sidecar over .sprite.internal.
package sidecar

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"time"
)

const (
	DefaultPort    = 8001
	DefaultTimeout = 15 * time.Second
	turnsPath      = "/internal/v1/turns"
)

var spriteNamePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)

// Client communicates with Worker sidecars over private HTTP without credentials.
type Client struct {
	transport http.RoundTripper
	timeout   time.Duration
}

// NewClient creates a credential-free private sidecar HTTP client.
func NewClient(transport http.RoundTripper, timeout time.Duration) *Client {
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	return &Client{
		transport: transport,
		timeout:   timeout,
	}
}

// ValidSpriteName reports whether name is a safe single DNS label for .sprite.internal.
func ValidSpriteName(name string) bool {
	return spriteNamePattern.MatchString(name)
}

func (c *Client) endpoint(spriteName, path string) (string, error) {
	if !ValidSpriteName(spriteName) {
		return "", errors.New("invalid worker sprite name")
	}
	if !strings.HasPrefix(path, "/") || strings.ContainsAny(path, "?#\\") {
		return "", errors.New("invalid sidecar path")
	}
	return fmt.Sprintf("http://%s.sprite.internal:%d%s", spriteName, DefaultPort, path), nil
}

func (c *Client) httpClient() *http.Client {
	return &http.Client{
		Timeout:   c.timeout,
		Transport: guardedSidecarTransport{base: c.transport},
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return errors.New("unexpected sidecar redirect")
		},
	}
}

type guardedSidecarTransport struct {
	base http.RoundTripper
}

var defaultSidecarTransport = &http.Transport{IdleConnTimeout: 30 * time.Second}

func (g guardedSidecarTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	u := req.URL
	if u == nil || u.Scheme != "http" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, errors.New("invalid sidecar request URL")
	}
	host := u.Host
	suffix := fmt.Sprintf(".sprite.internal:%d", DefaultPort)
	if !strings.HasSuffix(host, suffix) {
		return nil, errors.New("sidecar request outside .sprite.internal")
	}
	label := strings.TrimSuffix(host, suffix)
	if !ValidSpriteName(label) {
		return nil, errors.New("invalid sidecar target sprite")
	}
	if len(req.Header.Values("Authorization")) > 0 ||
		len(req.Header.Values("Proxy-Authorization")) > 0 ||
		len(req.Header.Values("Cookie")) > 0 {
		return nil, errors.New("credentials cannot be sent to worker sidecar")
	}
	base := g.base
	if base == nil {
		base = defaultSidecarTransport
	}
	resp, err := base.RoundTrip(req)
	if err == nil && resp.StatusCode >= 300 && resp.StatusCode < 400 {
		resp.Body.Close()
		return nil, errors.New("unexpected sidecar redirect")
	}
	return resp, err
}

// Ready checks GET /readyz on the verified Worker's private sidecar (port 8001).
func (c *Client) Ready(ctx context.Context, spriteName string) error {
	url, err := c.endpoint(spriteName, "/readyz")
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
	if err != nil {
		return err
	}
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return fmt.Errorf("worker sidecar readiness check failed: %w", err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("worker sidecar readiness returned HTTP %d", resp.StatusCode)
	}
	return nil
}
