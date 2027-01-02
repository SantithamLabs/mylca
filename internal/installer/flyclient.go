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
	"os"
	"os/exec"
	"strings"
	"sync"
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
	Token            string
	GraphQLURL       string
	SpritesBaseURL   string
	HTTPClient       *http.Client
	MintSpritesToken func(ctx context.Context, orgSlug string) (string, error)
	// DisableSpritesTokenMinting uses only Token and never invokes flyctl as a fallback.
	DisableSpritesTokenMinting bool
}

// FlyClient wraps the pinned sprites-go/v2 SDK alongside small typed HTTP
// adapters for Fly organization discovery and control-plane headers.
type FlyClient struct {
	token            string
	graphqlURL       string
	spritesBaseURL   string
	httpClient       *http.Client
	sprites          *spritesdk.Client
	mintSpritesToken func(ctx context.Context, orgSlug string) (string, error)

	orgTokensMu sync.Mutex
	orgTokens   map[string]string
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

	mintFn := opts.MintSpritesToken
	if mintFn == nil && !opts.DisableSpritesTokenMinting && spritesBase == DefaultSpritesBaseURL {
		mintFn = defaultMintSpritesToken(token)
	}

	return &FlyClient{
		token:            token,
		graphqlURL:       graphqlURL,
		spritesBaseURL:   spritesBase,
		httpClient:       httpClient,
		sprites:          sdkClient,
		mintSpritesToken: mintFn,
		orgTokens:        make(map[string]string),
	}, nil
}

// Sprites returns the underlying sprites-go/v2 SDK client configured with
// Sprites-Api-Version: 2026-12-01.
func (c *FlyClient) Sprites() *spritesdk.Client {
	return c.sprites
}

// scopedSprites uses the deployment credential without the installer
// transport's organization-token fallback.
func (c *FlyClient) scopedSprites(token string) *spritesdk.Client {
	hc := *c.httpClient
	hc.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return spritesdk.NewClient(
		spritesdk.WithBaseURL(c.spritesBaseURL),
		spritesdk.WithToken(token),
		spritesdk.WithHTTPClient(&hc),
		spritesdk.WithMaxRetries(0),
	)
}

// SpritesChildTokenID returns the ID of a deployed child token, or an empty ID
// if Sprites no longer accepts it. Never return a root ID: deleting a root
// would revoke its entire family. The pinned SDK does not expose tokens/self.
func (c *FlyClient) SpritesChildTokenID(ctx context.Context, token string) (string, error) {
	token = bareFlyToken(token)
	if token == bareFlyToken(c.token) {
		return "", errors.New("deployed token is FLY_API_TOKEN; use a separate management token and migrate the deployment to scoped child tokens")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.spritesBaseURL+"/tokens/self", nil)
	if err != nil {
		return "", fmt.Errorf("prepare token lookup: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Sprites-Api-Version", RequiredSpritesAPIVer)
	req.Header.Set("Accept", "application/json")
	client := *c.httpClient
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return "", fmt.Errorf("token lookup request failed (%T)", err)
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusUnauthorized:
		return "", nil // Expired, revoked, or otherwise rejected by Sprites.
	case http.StatusOK:
	default:
		return "", fmt.Errorf("token lookup returned HTTP %d", resp.StatusCode)
	}
	var self struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&self); err != nil || self.ID == "" {
		return "", errors.New("Fly did not return a valid token ID")
	}
	if root, child, ok := strings.Cut(self.ID, ":"); !ok || root == "" || child == "" {
		return "", errors.New("refusing to revoke a non-child token; migrate the deployment to scoped child tokens first")
	}
	return self.ID, nil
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
			base:   c.httpClient.Transport,
			org:    orgSlug,
			client: c,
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

func (c *FlyClient) cachedOrgToken(orgSlug string) string {
	c.orgTokensMu.Lock()
	defer c.orgTokensMu.Unlock()
	return c.orgTokens[orgSlug]
}

func (c *FlyClient) mintAndCacheOrgToken(ctx context.Context, orgSlug string) (string, error) {
	if c.mintSpritesToken == nil || orgSlug == "" {
		return "", nil
	}
	c.orgTokensMu.Lock()
	defer c.orgTokensMu.Unlock()
	if tok := c.orgTokens[orgSlug]; tok != "" {
		return tok, nil
	}
	tok, err := c.mintSpritesToken(ctx, orgSlug)
	if err != nil {
		return "", err
	}
	tok = bareFlyToken(strings.TrimSpace(tok))
	if tok == "" {
		return "", errors.New("minted Sprites token was empty")
	}
	c.orgTokens[orgSlug] = tok
	return tok, nil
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
	base   http.RoundTripper
	org    string
	client *FlyClient
}

func (t *spritesHeaderTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	base := t.base
	if base == nil {
		base = http.DefaultTransport
	}

	usedCached := false
	clone := req.Clone(req.Context())
	clone.Header.Set("Sprites-Api-Version", RequiredSpritesAPIVer)
	if t.org != "" {
		clone.Header.Set("Fly-Organization", t.org)
		if t.client != nil {
			if tok := t.client.cachedOrgToken(t.org); tok != "" {
				clone.Header.Set("Authorization", "Bearer "+tok)
				usedCached = true
			}
		}
	}

	resp, err := base.RoundTrip(clone)
	if err != nil || resp.StatusCode != http.StatusUnauthorized || usedCached || t.org == "" || t.client == nil || t.client.mintSpritesToken == nil {
		return resp, err
	}
	if req.Body != nil && req.GetBody == nil {
		return resp, nil
	}

	minted, mintErr := t.client.mintAndCacheOrgToken(req.Context(), t.org)
	if mintErr != nil || minted == "" {
		return resp, nil
	}

	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
	_ = resp.Body.Close()

	retry := req.Clone(req.Context())
	if req.Body != nil {
		body, bodyErr := req.GetBody()
		if bodyErr != nil {
			return nil, bodyErr
		}
		retry.Body = body
	}
	retry.Header.Set("Sprites-Api-Version", RequiredSpritesAPIVer)
	retry.Header.Set("Fly-Organization", t.org)
	retry.Header.Set("Authorization", "Bearer "+minted)
	return base.RoundTrip(retry)
}

func defaultMintSpritesToken(flyToken string) func(ctx context.Context, orgSlug string) (string, error) {
	return func(ctx context.Context, orgSlug string) (string, error) {
		bin, err := exec.LookPath("fly")
		if err != nil {
			bin, err = exec.LookPath("flyctl")
			if err != nil {
				return "", fmt.Errorf("flyctl not found in PATH: %w", err)
			}
		}
		// flyctl's --expiry narrows the token and disables child minting.
		// Only the scoped runtime tokens get a TTL; the parent stays local.
		cmd := exec.CommandContext(ctx, bin,
			"tokens", "create", "sprites",
			"--org", orgSlug,
			"--name", "mylca",
		)
		env := make([]string, 0, len(os.Environ())+1)
		for _, kv := range os.Environ() {
			if strings.HasPrefix(kv, "FLY_API_TOKEN=") || strings.HasPrefix(kv, "FLY_ACCESS_TOKEN=") {
				continue
			}
			env = append(env, kv)
		}
		cmd.Env = append(env, "FLY_API_TOKEN="+flyToken)

		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			return "", fmt.Errorf("mint Sprites token for %s: %w (%s)", orgSlug, err, strings.TrimSpace(stderr.String()))
		}
		return strings.TrimSpace(stdout.String()), nil
	}
}
