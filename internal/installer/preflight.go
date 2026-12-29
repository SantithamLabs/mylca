package installer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	spritesdk "github.com/superfly/sprites-go/v2"
)

// PreflightAction classifies what the installer will do for a resource.
type PreflightAction string

const (
	PreflightCreate   PreflightAction = "create"
	PreflightUpdate   PreflightAction = "update"
	PreflightReuse    PreflightAction = "reuse"
	PreflightConflict PreflightAction = "conflict"
)

// PreflightItem describes one planned Fly.io resource action.
type PreflightItem struct {
	Kind     string          `json:"kind"`
	Name     string          `json:"name"`
	Action   PreflightAction `json:"action"`
	Detail   string          `json:"detail"`
	Resource string          `json:"resource,omitempty"`
}

// PreflightPlan is a read-only dry-run summary of Fly.io changes.
// It contains no secret values.
type PreflightPlan struct {
	Organization string          `json:"organization"`
	HasConflicts bool            `json:"has_conflicts"`
	Items        []PreflightItem `json:"items"`
	Summary      ConfigSummary   `json:"summary"`
	GitHub       readinessReport `json:"github"`
}

var requiredGrantNames = []string{
	"orch-to-worker-sidecar",
	"worker-to-orch-callback",
	"orch-sprite-fork",
	"orch-sprite-destroy",
}

// RunPreflight inspects existing Sprites, Connectors and grants in the selected
// Fly organization and produces a secret-free dry-run plan.
func RunPreflight(ctx context.Context, fly *FlyClient, validated ValidatedConfig) (PreflightPlan, error) {
	if fly == nil {
		return PreflightPlan{}, ErrUnauthenticated
	}
	org := validated.Raw.FlyOrg
	sc := fly.SpritesForOrg(org)

	spritesByName := make(map[string]spritesdk.SpriteResponse)
	listResp, err := sc.Sprites.List(ctx, spritesdk.SpriteListParams{MaxResults: spritesdk.Some[int64](200)})
	if err != nil {
		return PreflightPlan{}, fmt.Errorf("list Sprites in %s: %w", org, err)
	}
	for _, sp := range listResp.Sprites {
		spritesByName[sp.Name] = sp
	}

	connsByProvider := make(map[string][]spritesdk.Connection)
	connsByID := make(map[string]spritesdk.Connection)
	connResp, err := sc.Connectors.List(ctx, spritesdk.ConnectorListParams{})
	if err != nil {
		return PreflightPlan{}, fmt.Errorf("list Connectors in %s: %w", org, err)
	}
	for _, c := range connResp.Connections {
		connsByProvider[strings.ToLower(c.Provider)] = append(connsByProvider[strings.ToLower(c.Provider)], c)
		connsByID[c.ID] = c
	}

	grantsByID := make(map[string]spritesdk.ServiceGrant)
	grantPage, err := sc.ServiceGrants.List(ctx, spritesdk.ServiceGrantListParams{})
	if err != nil {
		return PreflightPlan{}, fmt.Errorf("list Service Grants in %s: %w", org, err)
	}
	for _, g := range grantPage.Data {
		if g.ID != nil && *g.ID != "" {
			grantsByID[*g.ID] = g
		}
	}

	var items []PreflightItem
	hasConflicts := false
	addItem := func(it PreflightItem) {
		if it.Action == PreflightConflict {
			hasConflicts = true
		}
		items = append(items, it)
	}

	// 1. Sprites: worker-template & orchestrator
	for _, target := range []struct {
		name string
		role string
	}{
		{validated.Raw.WorkerTemplateName, "worker template"},
		{validated.Raw.OrchestratorSpriteName, "orchestrator"},
	} {
		if sp, ok := spritesByName[target.name]; ok {
			if sp.Backend != "" && sp.Backend != spritesdk.SpriteBackendSprites2 {
				addItem(PreflightItem{
					Kind:     "sprite",
					Name:     target.name,
					Action:   PreflightConflict,
					Detail:   fmt.Sprintf("existing %s runs on %q; sprites_2 is required", target.role, sp.Backend),
					Resource: sp.ID,
				})
			} else {
				addItem(PreflightItem{
					Kind:     "sprite",
					Name:     target.name,
					Action:   PreflightUpdate,
					Detail:   fmt.Sprintf("existing sprites_2 %s will be updated in place (state preserved)", target.role),
					Resource: sp.ID,
				})
			}
		} else {
			addItem(PreflightItem{
				Kind:   "sprite",
				Name:   target.name,
				Action: PreflightCreate,
				Detail: fmt.Sprintf("will create new sprites_2 %s", target.role),
			})
		}
	}

	// 2. GitHub OAuth Connector
	if reqID := validated.Raw.GitHubAPIConnectorID; reqID != "" {
		if c, ok := connsByID[reqID]; ok {
			addItem(PreflightItem{
				Kind:     "connector",
				Name:     "github-oauth",
				Action:   PreflightUpdate,
				Detail:   fmt.Sprintf("will reuse and verify GitHub OAuth Connector %s", c.ID),
				Resource: c.ID,
			})
		} else {
			addItem(PreflightItem{
				Kind:   "connector",
				Name:   "github-oauth",
				Action: PreflightConflict,
				Detail: fmt.Sprintf("configured GITHUB_API_CONNECTOR_ID %q was not found in organization %s", reqID, org),
			})
		}
	} else if ghConns := connsByProvider["github"]; len(ghConns) > 0 {
		addItem(PreflightItem{
			Kind:     "connector",
			Name:     "github-oauth",
			Action:   PreflightReuse,
			Detail:   fmt.Sprintf("will reuse existing GitHub OAuth Connector %s and verify policy", ghConns[0].ID),
			Resource: ghConns[0].ID,
		})
	} else {
		addItem(PreflightItem{
			Kind:   "connector",
			Name:   "github-oauth",
			Action: PreflightCreate,
			Detail: "requires GitHub OAuth Connector authorization during Connector provisioning",
		})
	}

	// 3. Git Custom API Connector
	if customConns := connsByProvider["custom_api"]; len(customConns) > 0 {
		var matched *spritesdk.Connection
		for i := range customConns {
			if isGitHubCustomAPIConnection(customConns[i]) {
				matched = &customConns[i]
				break
			}
		}
		if matched != nil {
			addItem(PreflightItem{
				Kind:     "connector",
				Name:     "github-git-custom-api",
				Action:   PreflightUpdate,
				Detail:   fmt.Sprintf("will update existing Custom API Git Connector %s", matched.ID),
				Resource: matched.ID,
			})
		} else {
			addItem(PreflightItem{
				Kind:   "connector",
				Name:   "github-git-custom-api",
				Action: PreflightCreate,
				Detail: "will create Custom API Git Connector for https://github.com (role=worker, prefix wk-)",
			})
		}
	} else {
		addItem(PreflightItem{
			Kind:   "connector",
			Name:   "github-git-custom-api",
			Action: PreflightCreate,
			Detail: "will create Custom API Git Connector for https://github.com (role=worker, prefix wk-)",
		})
	}

	// 4. Model provider Connectors
	for _, provider := range validated.Providers {
		if existing := connsByProvider[strings.ToLower(provider)]; len(existing) > 0 {
			addItem(PreflightItem{
				Kind:     "connector",
				Name:     "model:" + provider,
				Action:   PreflightUpdate,
				Detail:   fmt.Sprintf("will update existing %s model Connector %s", provider, existing[0].ID),
				Resource: existing[0].ID,
			})
		} else {
			addItem(PreflightItem{
				Kind:   "connector",
				Name:   "model:" + provider,
				Action: PreflightCreate,
				Detail: fmt.Sprintf("will create %s model Connector for role=worker", provider),
			})
		}
	}

	// 5. Four directional Sprites 2 grants
	for _, grantName := range requiredGrantNames {
		if _, ok := grantsByID[grantName]; ok {
			addItem(PreflightItem{
				Kind:     "grant",
				Name:     grantName,
				Action:   PreflightReuse,
				Detail:   "existing grant will be verified and preserved",
				Resource: grantName,
			})
		} else {
			addItem(PreflightItem{
				Kind:   "grant",
				Name:   grantName,
				Action: PreflightCreate,
				Detail: "will create directional Sprites 2 service/lifecycle grant",
			})
		}
	}

	return PreflightPlan{
		Organization: org,
		HasConflicts: hasConflicts,
		Items:        items,
		Summary:      validated.Summary(),
	}, nil
}

func isGitHubCustomAPIConnection(c spritesdk.Connection) bool {
	if c.ProviderInfo != nil {
		if baseURL, ok := c.ProviderInfo["base_api_url"].(string); ok && strings.Contains(strings.ToLower(baseURL), "github.com") {
			return true
		}
	}
	if c.ProviderAccountName != nil {
		lower := strings.ToLower(*c.ProviderAccountName)
		if strings.Contains(lower, "git") || strings.Contains(lower, "github") {
			return true
		}
	}
	return false
}

func (s *Server) handlePreflight(w http.ResponseWriter, r *http.Request) {
	var in auditRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 256<<10)).Decode(&in); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid JSON payload")
		return
	}
	validated, fieldErrs := ValidateInstallConfig(in.InstallConfig)
	if len(fieldErrs) > 0 {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]any{
			"valid":        false,
			"field_errors": fieldErrs,
		})
		return
	}

	s.auth.ensureDetected()
	client, _, _ := s.auth.currentClient()
	if client == nil {
		writeJSONError(w, http.StatusUnauthorized, ErrUnauthenticated.Error())
		return
	}

	plan, err := RunPreflight(r.Context(), client, validated)
	if err != nil {
		if errors.Is(err, ErrUnauthenticated) {
			writeJSONError(w, http.StatusUnauthorized, err.Error())
			return
		}
		writeJSONError(w, http.StatusBadGateway, err.Error())
		return
	}
	plan.GitHub = s.githubReadiness(r.Context(), validated, in.OperatorToken, "")
	plan.HasConflicts = plan.HasConflicts || plan.GitHub.Blocked
	writeJSON(w, http.StatusOK, map[string]any{
		"valid": true,
		"plan":  plan,
	})
}
