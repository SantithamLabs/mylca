// Package connectors discovers the connections granted to the calling Sprite.
package connectors

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"path"
	"strings"
	"time"
)

const listURL = "http://sprite.internal/v1/gateway/list"

// Gateway uses a direct transport to the internal host, independent of proxy
// settings. Tests can substitute a local transport without changing the origin.
type Gateway struct {
	Transport http.RoundTripper
}

var direct = &http.Transport{IdleConnTimeout: 30 * time.Second}

type connection struct {
	ID        string          `json:"id"`
	Provider  string          `json:"provider"`
	Type      string          `json:"connection_type"`
	BaseURL   string          `json:"gateway_base_url"`
	Allowed   *bool           `json:"allowed"`
	Endpoints json.RawMessage `json:"endpoints"`
}

// Connections is one discovery response. Resolve all grants for a turn
// against the same snapshot, then discard it.
type Connections struct {
	Connections []connection `json:"connections"`
	Restricted  []connection `json:"restricted"`
}

func (g Gateway) Resolve(ctx context.Context, id, provider string) (string, error) {
	if strings.TrimSpace(id) == "" || provider == "" {
		return "", errors.New("missing connector ID or provider")
	}
	list, err := g.Discover(ctx)
	if err != nil {
		return "", err
	}
	return list.Resolve(id, provider)
}

func (g Gateway) Discover(ctx context.Context) (*Connections, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, listURL, nil)
	if err != nil {
		return nil, err
	}
	client := http.Client{Timeout: 10 * time.Second, Transport: g}
	resp, err := client.Do(req)
	if err != nil {
		return nil, errors.New("connector discovery unavailable")
	}
	defer resp.Body.Close()
	var list Connections
	const limit = 4 << 20
	body, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if resp.StatusCode != http.StatusOK || err != nil || len(body) > limit || json.Unmarshal(body, &list) != nil {
		return nil, errors.New("connector discovery failed")
	}
	return &list, nil
}

// Resolve selects exactly one allowed connection. The provider alone cannot
// select among multiple accounts. Never include discovery content in errors.
func (list *Connections) Resolve(id, provider string) (string, error) {
	if strings.TrimSpace(id) == "" || provider == "" {
		return "", errors.New("missing connector ID or provider")
	}
	if list == nil {
		return "", errors.New("connector unavailable")
	}
	for _, c := range list.Restricted {
		if c.ID == id {
			return "", errors.New("connector restricted")
		}
	}
	var base string
	for _, c := range list.Connections {
		if c.ID != id {
			continue
		}
		if base != "" {
			return "", errors.New("ambiguous connector ID")
		}
		if c.Provider != provider {
			return "", errors.New("connector provider mismatch")
		}
		if c.Allowed != nil && !*c.Allowed {
			return "", errors.New("connector restricted")
		}
		// Fly also reports header-authenticated Custom API connectors as oauth.
		if (provider == "github" && c.Type != "" && c.Type != "oauth") ||
			(provider == "custom_api" && c.Type != "" && c.Type != "api_key" && c.Type != "oauth") {
			return "", errors.New("connector type mismatch")
		}
		u, err := url.Parse(c.BaseURL)
		if err != nil || !internalURL(u) || u.Path == "" || u.Path == "/" ||
			c.BaseURL != "http://sprite.internal"+u.Path || u.EscapedPath() != u.Path {
			return "", errors.New("invalid connector gateway URL")
		}
		base = strings.TrimSuffix(c.BaseURL, "/") + "/"
	}
	if base == "" {
		return "", errors.New("connector unavailable")
	}
	return base, nil
}

func internalURL(u *url.URL) bool {
	return u != nil && u.Scheme == "http" && u.Host == "sprite.internal" && u.User == nil &&
		path.Clean(u.Path) == strings.TrimSuffix(u.Path, "/") && !strings.Contains(u.Path, `\`)
}

// RoundTrip guards SDK requests as well as discovery. Reject redirects at the
// transport boundary so they cannot change the connection or replay a POST.
func (g Gateway) RoundTrip(req *http.Request) (*http.Response, error) {
	if !internalURL(req.URL) || len(req.Header.Values("Authorization")) > 0 ||
		len(req.Header.Values("Proxy-Authorization")) > 0 {
		return nil, errors.New("invalid gateway request")
	}
	transport := g.Transport
	if transport == nil {
		transport = direct
	}
	resp, err := transport.RoundTrip(req)
	if err == nil && resp.StatusCode >= 300 && resp.StatusCode < 400 {
		resp.Body.Close()
		return nil, errors.New("unexpected gateway redirect")
	}
	return resp, err
}

// ModelGateway retains only routing information from an allowed connection.
type ModelGateway struct {
	BaseURL   string
	Endpoints json.RawMessage
}

func (g Gateway) Model(ctx context.Context, provider string) (ModelGateway, error) {
	list, err := g.Discover(ctx)
	if err != nil {
		return ModelGateway{}, err
	}
	return list.Model(provider)
}

// Model resolves a provider against this snapshot, rejecting ambiguous grants.
func (list *Connections) Model(provider string) (ModelGateway, error) {
	var match *connection
	for i := range list.Connections {
		c := &list.Connections[i]
		if c.Provider != provider || c.Allowed != nil && !*c.Allowed {
			continue
		}
		if match != nil || provider == "" || strings.TrimSpace(c.ID) == "" {
			return ModelGateway{}, errors.New("invalid or ambiguous model connector")
		}
		match = c
	}
	if match == nil {
		return ModelGateway{}, errors.New("model connector unavailable")
	}
	base, err := list.Resolve(match.ID, provider)
	if err != nil {
		return ModelGateway{}, err
	}
	return ModelGateway{BaseURL: base, Endpoints: match.Endpoints}, nil
}
