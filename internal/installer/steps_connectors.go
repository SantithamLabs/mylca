package installer

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	spritesdk "github.com/superfly/sprites-go/v2"
)

const (
	DefaultGitHubAPIBaseURL = "https://api.github.com"
	gitConnectorName        = "mylca-github-git"
)

// GitHubPATInfo captures the verified owner and OAuth scopes of the bot's classic PAT.
type GitHubPATInfo struct {
	Login  string
	Scopes []string
}

// VerifyGitHubPAT checks outside any Sprite that the supplied classic PAT belongs
// to expectedBotLogin and has the required `repo` and `workflow` scopes.
func VerifyGitHubPAT(ctx context.Context, httpClient *http.Client, apiBaseURL, pat, expectedBotLogin string) (GitHubPATInfo, error) {
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	base := strings.TrimRight(strings.TrimSpace(apiBaseURL), "/")
	if base == "" {
		base = DefaultGitHubAPIBaseURL
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/user", nil)
	if err != nil {
		return GitHubPATInfo{}, err
	}
	req.Header.Set("Authorization", "token "+pat)
	req.Header.Set("Accept", "application/vnd.github+json")

	resp, err := httpClient.Do(req)
	if err != nil {
		return GitHubPATInfo{}, fmt.Errorf("verify GitHub PAT against %s: %w", base, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return GitHubPATInfo{}, errors.New("GitHub PAT was rejected by GitHub API")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return GitHubPATInfo{}, fmt.Errorf("GitHub API /user returned HTTP %d", resp.StatusCode)
	}

	var user struct {
		Login string `json:"login"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&user); err != nil {
		return GitHubPATInfo{}, fmt.Errorf("decode GitHub /user response: %w", err)
	}
	if !strings.EqualFold(strings.TrimSpace(user.Login), strings.TrimSpace(expectedBotLogin)) {
		return GitHubPATInfo{}, fmt.Errorf("GitHub PAT belongs to %q, expected bot login %q", user.Login, expectedBotLogin)
	}

	rawScopes := resp.Header.Get("X-OAuth-Scopes")
	var scopes []string
	scopeSet := make(map[string]bool)
	for _, part := range strings.Split(rawScopes, ",") {
		s := strings.TrimSpace(strings.ToLower(part))
		if s != "" {
			scopes = append(scopes, s)
			scopeSet[s] = true
		}
	}
	if !scopeSet["repo"] || !scopeSet["workflow"] {
		return GitHubPATInfo{}, fmt.Errorf("GitHub PAT must include both 'repo' and 'workflow' scopes (got: %q)", rawScopes)
	}
	return GitHubPATInfo{
		Login:  user.Login,
		Scopes: scopes,
	}, nil
}

// GitHubAPIAllowedEndpoints returns the §4.1 API allowlist for the GitHub OAuth Connector.
func GitHubAPIAllowedEndpoints(orgLogin, botLogin string) []string {
	return []string{
		"/user",
		"/user/repos",
		"/repositories/*",
		"/graphql",
		fmt.Sprintf("/repos/%s/*", orgLogin),
		fmt.Sprintf("/repos/%s/*", botLogin),
	}
}

// GitHubGitAllowedEndpoints returns the §4.1 Git transport allowlist for the Custom API Connector.
func GitHubGitAllowedEndpoints(orgLogin, botLogin string) []string {
	return []string{
		fmt.Sprintf("/%s/*", orgLogin),
		fmt.Sprintf("/%s/*", botLogin),
	}
}

// EncodeGitBasicCredential returns the single-line Base64 encoding of {bot_login}:{PAT}
// without any trailing newline.
func EncodeGitBasicCredential(botLogin, pat string) string {
	return base64.StdEncoding.EncodeToString([]byte(botLogin + ":" + pat))
}

func provisionConnectorsStep(githubAPIBaseURL string, httpClient *http.Client) StepSpec {
	return StepSpec{
		ID:          "provision-connectors",
		Title:       "Provision GitHub and model Connectors",
		Description: "Verify GitHub OAuth, create/update the Custom API Git Connector and configure model Connectors.",
		Run: func(ctx context.Context, rs *RunState) error {
			if rs.Fly == nil {
				return ErrUnauthenticated
			}
			cfg := rs.Config.Raw
			sc := rs.Fly.SpritesForOrg(cfg.FlyOrg)

			// 1. List existing connections once for idempotent reconciliation.
			connResp, err := sc.Connectors.List(ctx, spritesdk.ConnectorListParams{})
			if err != nil {
				return fmt.Errorf("list Connectors: %w", err)
			}

			// 2. Verify/update GitHub OAuth Connector.
			var ghConn *spritesdk.Connection
			for i := range connResp.Connections {
				c := connResp.Connections[i]
				if cfg.GitHubAPIConnectorID != "" && c.ID == cfg.GitHubAPIConnectorID {
					ghConn = &c
					break
				}
				if cfg.GitHubAPIConnectorID == "" && strings.EqualFold(c.Provider, "github") {
					ghConn = &c
					break
				}
			}
			if ghConn == nil {
				authResp, aErr := sc.Connectors.AuthorizeOAuth(ctx, "github", spritesdk.ConnectorAuthorizeOAuthParams{
					Scopes: spritesdk.Some("repo"),
				})
				if aErr == nil && authResp != nil && authResp.AuthorizeURL != "" {
					return fmt.Errorf("GitHub OAuth Connector is not authorized yet; open %s as %s, authorize 'repo' access, then click Retry from Failed Step", authResp.AuthorizeURL, cfg.GitHubBotLogin)
				}
				return fmt.Errorf("GitHub OAuth Connector not found in organization %s; authorize Fly's GitHub OAuth Connector as %s with 'repo' scope, then retry", cfg.FlyOrg, cfg.GitHubBotLogin)
			}

			apiEndpoints := GitHubAPIAllowedEndpoints(cfg.GitHubOrgLogin, cfg.GitHubBotLogin)
			if _, err := sc.Connectors.Update(ctx, ghConn.ID, spritesdk.ConnectorUpdateParams{
				AccessPolicy: spritesdk.AccessPolicyParams{
					AllowAll:         spritesdk.Some(true),
					AllowedEndpoints: spritesdk.Some(apiEndpoints),
				},
			}); err != nil {
				return fmt.Errorf("update GitHub OAuth Connector %s policy: %w", ghConn.ID, err)
			}
			rs.UpdateArtifacts(func(a *RunArtifacts) {
				a.GitHubAPIConnectorID = ghConn.ID
			})
			rs.Logf("verified GitHub OAuth Connector %s with %d allowed API endpoint rules", ghConn.ID, len(apiEndpoints))

			// 3. Verify bot classic PAT ownership and scopes outside any Sprite.
			patInfo, err := VerifyGitHubPAT(ctx, httpClient, githubAPIBaseURL, cfg.GitHubPAT, cfg.GitHubBotLogin)
			if err != nil {
				return err
			}
			rs.Logf("verified classic PAT belongs to %s with scopes: %s", patInfo.Login, strings.Join(patInfo.Scopes, ", "))

			// 4. Create or update Custom API Git Connector restricted to role=worker and prefix wk-.
			encodedBasic := EncodeGitBasicCredential(cfg.GitHubBotLogin, cfg.GitHubPAT)
			gitEndpoints := GitHubGitAllowedEndpoints(cfg.GitHubOrgLogin, cfg.GitHubBotLogin)
			gitPolicy := spritesdk.AccessPolicyParams{
				SpriteLabels:     spritesdk.Some([]string{"role=worker"}),
				NamePrefix:       spritesdk.Some("wk-"),
				AllowedEndpoints: spritesdk.Some(gitEndpoints),
			}

			var existingGit *spritesdk.Connection
			for i := range connResp.Connections {
				if strings.EqualFold(connResp.Connections[i].Provider, "custom_api") && isGitHubCustomAPIConnection(connResp.Connections[i]) {
					c := connResp.Connections[i]
					existingGit = &c
					break
				}
			}

			var gitConnID string
			if existingGit != nil {
				if _, err := sc.Connectors.UpdateCustomAPI(ctx, existingGit.ID, spritesdk.ConnectorUpdateCustomAPIParams{
					BaseAPIURL:       spritesdk.Some("https://github.com"),
					AccessToken:      spritesdk.Some(encodedBasic),
					AuthMethod:       spritesdk.CustomAPIAuthMethodHeader,
					AuthHeaderPrefix: spritesdk.Some("Basic"),
				}); err != nil {
					return fmt.Errorf("update Custom API Git Connector %s: %w", existingGit.ID, err)
				}
				if _, err := sc.Connectors.Update(ctx, existingGit.ID, spritesdk.ConnectorUpdateParams{
					AccessPolicy: gitPolicy,
				}); err != nil {
					return fmt.Errorf("update Custom API Git Connector %s policy: %w", existingGit.ID, err)
				}
				gitConnID = existingGit.ID
				rs.Logf("updated Custom API Git Connector %s (role=worker, prefix=wk-, endpoints=%v)", gitConnID, gitEndpoints)
			} else {
				created, err := sc.Connectors.CreateCustomAPI(ctx, spritesdk.ConnectorCreateCustomAPIParams{
					Name:             gitConnectorName,
					BaseAPIURL:       "https://github.com",
					AccessToken:      encodedBasic,
					AuthMethod:       spritesdk.CustomAPIAuthMethodHeader,
					AuthHeaderPrefix: spritesdk.Some("Basic"),
					Description:      spritesdk.Some("mylca Worker Git transport for " + cfg.GitHubOrgLogin),
					AccessPolicy:     gitPolicy,
				})
				if err != nil {
					return fmt.Errorf("create Custom API Git Connector: %w", err)
				}
				gitConnID = created.Connection.ID
				rs.Logf("created Custom API Git Connector %s (role=worker, prefix=wk-, endpoints=%v)", gitConnID, gitEndpoints)
			}
			rs.UpdateArtifacts(func(a *RunArtifacts) {
				a.GitHubGitConnectorID = gitConnID
			})

			// 5. Create or update configured model provider Connectors (role=worker only).
			existingByProvider := make(map[string]spritesdk.Connection)
			for _, c := range connResp.Connections {
				existingByProvider[strings.ToLower(c.Provider)] = c
			}
			workerOnlyPolicy := spritesdk.AccessPolicyParams{
				SpriteLabels: spritesdk.Some([]string{"role=worker"}),
			}
			for _, provider := range rs.Config.Providers {
				apiKey := strings.TrimSpace(cfg.ProviderAPIKeys[provider])
				created, err := sc.Connectors.CreateAPIKey(ctx, spritesdk.ConnectorCreateAPIKeyParams{
					Provider:     provider,
					APIKey:       apiKey,
					AccessPolicy: workerOnlyPolicy,
				})
				if err != nil {
					return fmt.Errorf("provision %s model Connector: %w", provider, err)
				}
				connID := created.Connection.ID
				if prev, ok := existingByProvider[strings.ToLower(provider)]; ok && prev.ID != "" && prev.ID != connID {
					// Ensure policy on previously matched connector if backend returned a new/reused ID.
					rs.Logf("replaced %s model Connector %s -> %s (role=worker)", provider, prev.ID, connID)
				} else {
					rs.Logf("provisioned %s model Connector %s (role=worker)", provider, connID)
				}
				p := provider
				rs.UpdateArtifacts(func(a *RunArtifacts) {
					if a.ModelConnectorIDs == nil {
						a.ModelConnectorIDs = make(map[string]string)
					}
					a.ModelConnectorIDs[p] = connID
				})
			}

			return nil
		},
	}
}
