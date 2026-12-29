package installer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	spritesdk "github.com/superfly/sprites-go/v2"
)

const (
	DefaultFlyGraphQLURL  = "https://api.fly.io/graphql"
	DefaultSpritesBaseURL = "https://api.sprites.dev/v1"
	RequiredSpritesAPIVer = spritesdk.APIVersion // "2026-12-01"
)

var (
	ErrUnauthenticated = errors.New("fly.io authentication required or token expired")
)

// FlyOrganization describes an accessible Fly.io organization.
type FlyOrganization struct {
	Slug string `json:"slug"`
	Name string `json:"name"`
	Type string `json:"type,omitempty"`
}

// FlyIdentity summarizes the authenticated Fly.io user and organizations.
type FlyIdentity struct {
	Email         string            `json:"email"`
	Organizations []FlyOrganization `json:"organizations"`
}

// SpritesAvailability reports whether Sprites 2 is reachable for an organization.
type SpritesAvailability struct {
	Organization string `json:"organization"`
	Available    bool   `json:"available"`
	SpriteCount  int    `json:"sprite_count"`
	Message      string `json:"message,omitempty"`
}

// FlyClientOptions configures a FlyClient wrapping sprites-go/v2 and Fly's API.
type FlyClientOptions struct {
	Token          string
	GraphQLURL     string
	SpritesBaseURL string
	HTTPClient     *http.Client
}

// FlyClient wraps the pinned sprites-go/v2 SDK alongside small typed HTTP
// adapters for Fly organization discovery and control-plane headers.
type FlyClient struct {
	token          string
	graphqlURL     string
	spritesBaseURL string
	httpClient     *http.Client
	sprites        *spritesdk.Client
}

// NewFlyClient constructs a FlyClient using the provided token.
func NewFlyClient(opts FlyClientOptions) (*FlyClient, error) {
	token := strings.TrimSpace(opts.Token)
	if token == "" {
		return nil, ErrUnauthenticated
	}

	graphqlURL := strings.TrimSpace(opts.GraphQLURL)
	if graphqlURL == "" {
		graphqlURL = DefaultFlyGraphQLURL
	}
	if _, err := parseAPIURL(graphqlURL); err != nil {
		return nil, fmt.Errorf("invalid Fly GraphQL URL: %w", err)
	}

	spritesBase := strings.TrimSpace(opts.SpritesBaseURL)
	if spritesBase == "" {
		spritesBase = DefaultSpritesBaseURL
	}
	if _, err := parseAPIURL(spritesBase); err != nil {
		return nil, fmt.Errorf("invalid Sprites base URL: %w", err)
	}
	spritesBase = strings.TrimRight(spritesBase, "/")
	if !strings.HasSuffix(spritesBase, "/v1") {
		spritesBase += "/v1"
	}

	httpClient := opts.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 30 * time.Second}
	}

	versionedTransport := &spritesHeaderTransport{
		base: httpClient.Transport,
	}
	sdkHTTPClient := &http.Client{
		Transport: versionedTransport,
		Timeout:   httpClient.Timeout,
	}

	sdkClient := spritesdk.NewClient(
		spritesdk.WithToken(bareFlyToken(token)),
		spritesdk.WithBaseURL(spritesBase),
		spritesdk.WithHTTPClient(sdkHTTPClient),
		spritesdk.WithHeader("Sprites-Api-Version", RequiredSpritesAPIVer),
	)

	return &FlyClient{
		token:          token,
		graphqlURL:     graphqlURL,
		spritesBaseURL: spritesBase,
		httpClient:     httpClient,
		sprites:        sdkClient,
	}, nil
}

// Sprites returns the underlying sprites-go/v2 SDK client configured with
// Sprites-Api-Version: 2026-12-01.
func (c *FlyClient) Sprites() *spritesdk.Client {
	return c.sprites
}

// SpritesForOrg returns a sprites-go/v2 SDK client scoped to a specific Fly
// organization slug via the Fly-Organization header.
func (c *FlyClient) SpritesForOrg(orgSlug string) *spritesdk.Client {
	orgSlug = strings.TrimSpace(orgSlug)
	if orgSlug == "" {
		return c.sprites
	}
	sdkHTTPClient := &http.Client{
		Transport: &spritesHeaderTransport{
			base: c.httpClient.Transport,
			org:  orgSlug,
		},
		Timeout: c.httpClient.Timeout,
	}
	return spritesdk.NewClient(
		spritesdk.WithToken(bareFlyToken(c.token)),
		spritesdk.WithBaseURL(c.spritesBaseURL),
		spritesdk.WithHTTPClient(sdkHTTPClient),
		spritesdk.WithHeader("Sprites-Api-Version", RequiredSpritesAPIVer),
	)
}

// VerifyIdentity checks the Fly.io API token and returns the authenticated
// user email and accessible organizations.
func (c *FlyClient) VerifyIdentity(ctx context.Context) (FlyIdentity, error) {
	const query = `query { viewer { email organizations { nodes { slug name type } } } }`
	payload, err := json.Marshal(map[string]string{"query": query})
	if err != nil {
		return FlyIdentity{}, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.graphqlURL, bytes.NewReader(payload))
	if err != nil {
		return FlyIdentity{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", flyAuthHeader(c.token))

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return FlyIdentity{}, fmt.Errorf("contact Fly.io API: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return FlyIdentity{}, ErrUnauthenticated
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return FlyIdentity{}, fmt.Errorf("Fly.io API returned HTTP %d", resp.StatusCode)
	}

	var gqlResp struct {
		Data struct {
			Viewer *struct {
				Email         string `json:"email"`
				Organizations struct {
					Nodes []FlyOrganization `json:"nodes"`
				} `json:"organizations"`
			} `json:"viewer"`
		} `json:"data"`
		Errors []struct {
			Message string `json:"message"`
		} `json:"errors"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&gqlResp); err != nil {
		return FlyIdentity{}, fmt.Errorf("decode Fly.io identity response: %w", err)
	}
	if len(gqlResp.Errors) > 0 {
		msg := strings.TrimSpace(gqlResp.Errors[0].Message)
		lower := strings.ToLower(msg)
		if strings.Contains(lower, "unauthorized") || strings.Contains(lower, "not authorized") || strings.Contains(lower, "invalid token") || strings.Contains(lower, "expired") {
			return FlyIdentity{}, ErrUnauthenticated
		}
		return FlyIdentity{}, fmt.Errorf("Fly.io API error: %s", msg)
	}
	if gqlResp.Data.Viewer == nil {
		return FlyIdentity{}, ErrUnauthenticated
	}

	orgs := gqlResp.Data.Viewer.Organizations.Nodes
	if orgs == nil {
		orgs = []FlyOrganization{}
	}
	return FlyIdentity{
		Email:         strings.TrimSpace(gqlResp.Data.Viewer.Email),
		Organizations: orgs,
	}, nil
}

// CheckSpritesAvailability verifies that Sprites 2 is accessible for the given
// Fly organization using the pinned sprites-go/v2 SDK with Sprites-Api-Version: 2026-12-01.
func (c *FlyClient) CheckSpritesAvailability(ctx context.Context, orgSlug string) (SpritesAvailability, error) {
	orgSlug = strings.TrimSpace(orgSlug)
	if orgSlug == "" {
		return SpritesAvailability{}, errors.New("organization slug is required")
	}

	orgClient := c.SpritesForOrg(orgSlug)
	listResp, err := orgClient.Sprites.List(ctx, spritesdk.SpriteListParams{MaxResults: spritesdk.Some[int64](100)})
	if err != nil {
		if errors.Is(err, spritesdk.ErrUnauthorized) || errors.Is(err, spritesdk.ErrForbidden) {
			return SpritesAvailability{
				Organization: orgSlug,
				Available:    false,
				Message:      "token lacks Sprites 2 access for this organization",
			}, ErrUnauthenticated
		}
		return SpritesAvailability{
			Organization: orgSlug,
			Available:    false,
			Message:      err.Error(),
		}, err
	}

	return SpritesAvailability{
		Organization: orgSlug,
		Available:    true,
		SpriteCount:  len(listResp.Sprites),
		Message:      fmt.Sprintf("Sprites 2 reachable (%d existing sprites)", len(listResp.Sprites)),
	}, nil
}

// fly tokens create org includes the scheme; the Sprites SDK supplies its own.
func bareFlyToken(token string) string {
	for _, prefix := range []string{"FlyV1 ", "Bearer "} {
		if raw, ok := strings.CutPrefix(token, prefix); ok {
			return strings.TrimSpace(raw)
		}
	}
	return token
}

func flyAuthHeader(token string) string {
	if strings.HasPrefix(token, "FlyV1 ") || strings.HasPrefix(token, "Bearer ") {
		return token
	}
	if strings.HasPrefix(token, "fm2_") || strings.HasPrefix(token, "fo1_") {
		return "FlyV1 " + token
	}
	return "Bearer " + token
}

func parseAPIURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" || u.User != nil {
		return nil, errors.New("must be an http(s) URL without credentials")
	}
	return u, nil
}

type spritesHeaderTransport struct {
	base http.RoundTripper
	org  string
}

func (t *spritesHeaderTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	clone.Header.Set("Sprites-Api-Version", RequiredSpritesAPIVer)
	if t.org != "" {
		clone.Header.Set("Fly-Organization", t.org)
	}
	base := t.base
	if base == nil {
		base = http.DefaultTransport
	}
	return base.RoundTrip(clone)
}
