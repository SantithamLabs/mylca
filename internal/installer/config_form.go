package installer

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/dkh/mylca/internal/config"
	"go.yaml.in/yaml/v3"
)

var (
	spriteNamePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
	ghLoginPattern    = regexp.MustCompile(`^[a-zA-Z0-9]+(-[a-zA-Z0-9]+)*$`)
)

// ModelEntry represents one alias in deploy/models.yaml.
type ModelEntry struct {
	Alias             string `json:"alias"`
	ConnectorProvider string `json:"connector_provider"`
	UpstreamModel     string `json:"upstream_model"`
	ReasoningEffort   string `json:"reasoning_effort,omitempty"`
}

// InstallConfig holds all configuration form values collected by the installer UI.
// Secret fields are write-only and must never be returned in preflight plans or summaries.
type InstallConfig struct {
	// Fly.io target
	FlyOrg                  string `json:"fly_org"`
	FlyBillingURL           string `json:"fly_billing_url,omitempty"`
	FlyBillingToken         string `json:"fly_billing_token,omitempty"`
	OrchestratorSpriteName  string `json:"orchestrator_sprite_name"`
	WorkerTemplateName      string `json:"worker_template_name"`
	GlueRouterBinaryPath    string `json:"glue_router_binary_path,omitempty"`
	WorkerSidecarBinaryPath string `json:"worker_sidecar_binary_path,omitempty"`
	PromptsDir              string `json:"prompts_dir,omitempty"`

	// GitHub identity & credentials
	GitHubOrgID          string `json:"github_org_id"`
	GitHubOrgLogin       string `json:"github_org_login"`
	GitHubBotLogin       string `json:"github_bot_login"`
	GitHubWebhookSecret  string `json:"github_webhook_secret,omitempty"`
	GitHubAPIConnectorID string `json:"github_api_connector_id,omitempty"`
	GitHubPAT            string `json:"github_pat,omitempty"`

	// Model catalog
	DefaultModel    string            `json:"default_model"`
	Models          []ModelEntry      `json:"models"`
	ProviderAPIKeys map[string]string `json:"provider_api_keys,omitempty"`

	// Timing & budget overrides (§2 defaults)
	IdleTimeoutMS         string `json:"idle_timeout_ms"`
	LeaseTTL              string `json:"lease_ttl"`
	LeaseRenewEvery       string `json:"lease_renew_every"`
	MaxConcurrentWorkers  string `json:"max_concurrent_workers"`
	FlyMonthlyBudgetCents string `json:"fly_monthly_budget_cents"`
	TurnTimeout           string `json:"turn_timeout"`
	ReviewCoalesceWindow  string `json:"review_coalesce_window"`
	MaxCIFixAttempts      string `json:"max_ci_fix_attempts"`
	InactiveWorkerTTL     string `json:"inactive_worker_ttl"`
}

// DefaultInstallConfig returns a secret-free InstallConfig populated with §2 defaults
// and the repository's default model catalog entries.
func DefaultInstallConfig() InstallConfig {
	return InstallConfig{
		OrchestratorSpriteName: "orchestrator",
		WorkerTemplateName:     "worker-template",
		PromptsDir:             "deploy/prompts",
		DefaultModel:           "gemini-flash-lite",
		Models: []ModelEntry{
			{
				Alias:             "gemini-flash-lite",
				ConnectorProvider: "gemini",
				UpstreamModel:     "gemini-3.1-flash-lite",
			},
			{
				Alias:             "gpt-4.1-mini",
				ConnectorProvider: "openai",
				UpstreamModel:     "gpt-4.1-mini-2025-04-14",
			},
		},
		IdleTimeoutMS:         "30000",
		LeaseTTL:              "10m",
		LeaseRenewEvery:       "3m",
		MaxConcurrentWorkers:  "2",
		FlyMonthlyBudgetCents: "1800",
		TurnTimeout:           "20m",
		ReviewCoalesceWindow:  "5s",
		MaxCIFixAttempts:      "3",
		InactiveWorkerTTL:     "720h",
	}
}

// ConfigSummary is a secret-free representation of validated configuration suitable
// for preflight display, logs, and completion handoff.
type ConfigSummary struct {
	FlyOrg                 string       `json:"fly_org"`
	OrchestratorSpriteName string       `json:"orchestrator_sprite_name"`
	WorkerTemplateName     string       `json:"worker_template_name"`
	GitHubOrgID            int64        `json:"github_org_id"`
	GitHubOrgLogin         string       `json:"github_org_login"`
	GitHubBotLogin         string       `json:"github_bot_login"`
	GitHubAPIConnectorID   string       `json:"github_api_connector_id,omitempty"`
	DefaultModel           string       `json:"default_model"`
	Models                 []ModelEntry `json:"models"`
	Providers              []string     `json:"providers"`
	IdleTimeoutMS          int64        `json:"idle_timeout_ms"`
	LeaseTTL               string       `json:"lease_ttl"`
	LeaseRenewEvery        string       `json:"lease_renew_every"`
	MaxConcurrentWorkers   int64        `json:"max_concurrent_workers"`
	FlyMonthlyBudgetCents  int64        `json:"fly_monthly_budget_cents"`
	TurnTimeout            string       `json:"turn_timeout"`
	ReviewCoalesceWindow   string       `json:"review_coalesce_window"`
	MaxCIFixAttempts       int64        `json:"max_ci_fix_attempts"`
	InactiveWorkerTTL      string       `json:"inactive_worker_ttl"`
}

// ValidatedConfig pairs the normalized InstallConfig with the parsed internal/config
// structs and rendered models.yaml bytes.
type ValidatedConfig struct {
	Raw        InstallConfig
	Router     config.Config
	Catalog    config.Catalog
	ModelsYAML []byte
	Providers  []string
}

// Summary returns a secret-free summary of the validated configuration.
func (v ValidatedConfig) Summary() ConfigSummary {
	models := make([]ModelEntry, len(v.Raw.Models))
	copy(models, v.Raw.Models)
	providers := make([]string, len(v.Providers))
	copy(providers, v.Providers)
	return ConfigSummary{
		FlyOrg:                 v.Raw.FlyOrg,
		OrchestratorSpriteName: v.Raw.OrchestratorSpriteName,
		WorkerTemplateName:     v.Raw.WorkerTemplateName,
		GitHubOrgID:            v.Router.GitHubOrgID,
		GitHubOrgLogin:         v.Raw.GitHubOrgLogin,
		GitHubBotLogin:         v.Router.GitHubBotLogin,
		GitHubAPIConnectorID:   v.Raw.GitHubAPIConnectorID,
		DefaultModel:           v.Catalog.Default,
		Models:                 models,
		Providers:              providers,
		IdleTimeoutMS:          v.Router.IdleTimeoutMS,
		LeaseTTL:               v.Router.LeaseTTL.String(),
		LeaseRenewEvery:        v.Router.LeaseRenewEvery.String(),
		MaxConcurrentWorkers:   v.Router.MaxConcurrentWorkers,
		FlyMonthlyBudgetCents:  v.Router.FlyMonthlyBudgetCents,
		TurnTimeout:            v.Router.TurnTimeout.String(),
		ReviewCoalesceWindow:   v.Router.ReviewCoalesceWindow.String(),
		MaxCIFixAttempts:       v.Router.MaxCIFixAttempts,
		InactiveWorkerTTL:      v.Router.InactiveWorkerTTL.String(),
	}
}

// Secrets returns all non-empty secret strings supplied in this configuration so
// the provisioning engine can register them with the log redactor.
func (v ValidatedConfig) Secrets() []string {
	var out []string
	if s := strings.TrimSpace(v.Raw.GitHubWebhookSecret); s != "" {
		out = append(out, s)
	}
	if v.Raw.FlyBillingToken != "" {
		out = append(out, v.Raw.FlyBillingToken)
	}
	if s := strings.TrimSpace(v.Raw.GitHubPAT); s != "" {
		out = append(out, s)
	}
	for _, k := range v.Raw.ProviderAPIKeys {
		if s := strings.TrimSpace(k); s != "" {
			out = append(out, s)
		}
	}
	return out
}

// ValidateInstallConfig validates all form inputs against internal/config rules
// and returns field-level errors keyed by JSON field name.
func ValidateInstallConfig(in InstallConfig) (ValidatedConfig, map[string]string) {
	errs := make(map[string]string)
	cfg := applyInstallDefaults(in)
	cfg.GlueRouterBinaryPath = strings.TrimSpace(cfg.GlueRouterBinaryPath)
	cfg.WorkerSidecarBinaryPath = strings.TrimSpace(cfg.WorkerSidecarBinaryPath)
	for key, path := range map[string]string{
		"glue_router_binary_path":    cfg.GlueRouterBinaryPath,
		"worker_sidecar_binary_path": cfg.WorkerSidecarBinaryPath,
	} {
		if path != "" && checkBinary(path) != nil {
			errs[key] = "must be a readable, non-empty binary file"
		}
	}

	if cfg.FlyBillingToken != "" && cfg.FlyBillingURL == "" {
		errs["fly_billing_url"] = "required when a billing token is supplied"
	}
	if cfg.FlyOrg == "" {
		errs["fly_org"] = "Fly.io organization slug is required"
	}
	if !spriteNamePattern.MatchString(cfg.OrchestratorSpriteName) || strings.Contains(cfg.OrchestratorSpriteName, "--") || len("callback--")+len(cfg.OrchestratorSpriteName) > 63 {
		errs["orchestrator_sprite_name"] = "use lowercase letters, digits and single hyphens (1–53 chars) for the private callback address"
	}
	if !spriteNamePattern.MatchString(cfg.WorkerTemplateName) {
		errs["worker_template_name"] = "must be lowercase alphanumeric and hyphens (1–63 chars)"
	}
	if cfg.OrchestratorSpriteName != "" && cfg.OrchestratorSpriteName == cfg.WorkerTemplateName {
		errs["worker_template_name"] = "worker template name must differ from orchestrator sprite name"
	}

	if !validGitHubOrgLogin(cfg.GitHubOrgLogin) {
		errs["github_org_login"] = "must be a valid GitHub organization login"
	}
	if strings.TrimSpace(cfg.GitHubPAT) == "" {
		errs["github_pat"] = "GitHub classic PAT (repo, workflow) is required for the Git Connector"
	}

	// Build environment map for authoritative internal/config validation.
	env := map[string]string{
		"GITHUB_WEBHOOK_SECRET":    cfg.GitHubWebhookSecret,
		"GITHUB_ORG_ID":            cfg.GitHubOrgID,
		"GITHUB_BOT_LOGIN":         cfg.GitHubBotLogin,
		"GITHUB_API_CONNECTOR_ID":  cfg.GitHubAPIConnectorID,
		"DEFAULT_MODEL":            cfg.DefaultModel,
		"FLY_ORG":                  cfg.FlyOrg,
		"FLY_BILLING_URL":          cfg.FlyBillingURL,
		"FLY_BILLING_TOKEN":        cfg.FlyBillingToken,
		"ORCHESTRATOR_SPRITE_NAME": cfg.OrchestratorSpriteName,
		"WORKER_TEMPLATE_NAME":     cfg.WorkerTemplateName,
		"IDLE_TIMEOUT_MS":          cfg.IdleTimeoutMS,
		"LEASE_TTL":                cfg.LeaseTTL,
		"LEASE_RENEW_EVERY":        cfg.LeaseRenewEvery,
		"MAX_CONCURRENT_WORKERS":   cfg.MaxConcurrentWorkers,
		"FLY_MONTHLY_BUDGET_CENTS": cfg.FlyMonthlyBudgetCents,
		"TURN_TIMEOUT":             cfg.TurnTimeout,
		"REVIEW_COALESCE_WINDOW":   cfg.ReviewCoalesceWindow,
		"MAX_CI_FIX_ATTEMPTS":      cfg.MaxCIFixAttempts,
		"INACTIVE_WORKER_TTL":      cfg.InactiveWorkerTTL,
	}

	// Validate each internal/config field individually so every broken field is
	// reported in a single pass rather than failing on the first error only.
	routerCfg, routerErr := config.LoadFromMap(env)
	if routerErr != nil {
		classifyRouterConfigErrors(env, errs)
	}

	// Validate model catalog via internal/config.ParseCatalog.
	catalog, modelsYAML, providers := validateModels(cfg, errs)

	if len(errs) > 0 {
		return ValidatedConfig{}, errs
	}

	return ValidatedConfig{
		Raw:        cfg,
		Router:     routerCfg,
		Catalog:    catalog,
		ModelsYAML: modelsYAML,
		Providers:  providers,
	}, nil
}

func applyInstallDefaults(in InstallConfig) InstallConfig {
	def := DefaultInstallConfig()
	cfg := in
	cfg.FlyOrg = strings.TrimSpace(cfg.FlyOrg)
	cfg.FlyBillingURL = strings.TrimSpace(cfg.FlyBillingURL)
	cfg.FlyBillingToken = strings.TrimSpace(cfg.FlyBillingToken)
	cfg.OrchestratorSpriteName = strings.TrimSpace(cfg.OrchestratorSpriteName)
	if cfg.OrchestratorSpriteName == "" {
		cfg.OrchestratorSpriteName = def.OrchestratorSpriteName
	}
	cfg.WorkerTemplateName = strings.TrimSpace(cfg.WorkerTemplateName)
	if cfg.WorkerTemplateName == "" {
		cfg.WorkerTemplateName = def.WorkerTemplateName
	}
	cfg.PromptsDir = strings.TrimSpace(cfg.PromptsDir)
	if cfg.PromptsDir == "" {
		cfg.PromptsDir = def.PromptsDir
	}
	cfg.GitHubOrgID = strings.TrimSpace(cfg.GitHubOrgID)
	cfg.GitHubOrgLogin = strings.TrimSpace(cfg.GitHubOrgLogin)
	cfg.GitHubBotLogin = strings.TrimSpace(cfg.GitHubBotLogin)
	cfg.GitHubWebhookSecret = strings.TrimSpace(cfg.GitHubWebhookSecret)
	cfg.GitHubAPIConnectorID = strings.TrimSpace(cfg.GitHubAPIConnectorID)
	cfg.GitHubPAT = strings.TrimSpace(cfg.GitHubPAT)
	cfg.DefaultModel = strings.TrimSpace(cfg.DefaultModel)

	setDefault := func(dst *string, val string) {
		*dst = strings.TrimSpace(*dst)
		if *dst == "" {
			*dst = val
		}
	}
	setDefault(&cfg.IdleTimeoutMS, def.IdleTimeoutMS)
	setDefault(&cfg.LeaseTTL, def.LeaseTTL)
	setDefault(&cfg.LeaseRenewEvery, def.LeaseRenewEvery)
	setDefault(&cfg.MaxConcurrentWorkers, def.MaxConcurrentWorkers)
	setDefault(&cfg.FlyMonthlyBudgetCents, def.FlyMonthlyBudgetCents)
	setDefault(&cfg.TurnTimeout, def.TurnTimeout)
	setDefault(&cfg.ReviewCoalesceWindow, def.ReviewCoalesceWindow)
	setDefault(&cfg.MaxCIFixAttempts, def.MaxCIFixAttempts)
	setDefault(&cfg.InactiveWorkerTTL, def.InactiveWorkerTTL)

	return cfg
}

func classifyRouterConfigErrors(env map[string]string, errs map[string]string) {
	// Baseline valid env so each field can be tested through internal/config.LoadFromMap.
	base := map[string]string{
		"GITHUB_WEBHOOK_SECRET":    "baseline-secret",
		"GITHUB_ORG_ID":            "1",
		"GITHUB_BOT_LOGIN":         "mylca-bot",
		"DEFAULT_MODEL":            "gemini-flash-lite",
		"IDLE_TIMEOUT_MS":          "30000",
		"LEASE_TTL":                "10m",
		"LEASE_RENEW_EVERY":        "3m",
		"MAX_CONCURRENT_WORKERS":   "2",
		"FLY_MONTHLY_BUDGET_CENTS": "1800",
		"TURN_TIMEOUT":             "20m",
		"REVIEW_COALESCE_WINDOW":   "5s",
		"MAX_CI_FIX_ATTEMPTS":      "3",
		"INACTIVE_WORKER_TTL":      "720h",
	}

	fieldMap := []struct {
		envKey    string
		jsonField string
	}{
		{"FLY_BILLING_URL", "fly_billing_url"},
		{"FLY_BILLING_TOKEN", "fly_billing_token"},
		{"GITHUB_WEBHOOK_SECRET", "github_webhook_secret"},
		{"GITHUB_ORG_ID", "github_org_id"},
		{"GITHUB_BOT_LOGIN", "github_bot_login"},
		{"DEFAULT_MODEL", "default_model"},
		{"IDLE_TIMEOUT_MS", "idle_timeout_ms"},
		{"LEASE_TTL", "lease_ttl"},
		{"LEASE_RENEW_EVERY", "lease_renew_every"},
		{"MAX_CONCURRENT_WORKERS", "max_concurrent_workers"},
		{"FLY_MONTHLY_BUDGET_CENTS", "fly_monthly_budget_cents"},
		{"TURN_TIMEOUT", "turn_timeout"},
		{"REVIEW_COALESCE_WINDOW", "review_coalesce_window"},
		{"MAX_CI_FIX_ATTEMPTS", "max_ci_fix_attempts"},
		{"INACTIVE_WORKER_TTL", "inactive_worker_ttl"},
	}

	for _, f := range fieldMap {
		probe := make(map[string]string, len(base))
		for k, v := range base {
			probe[k] = v
		}
		probe[f.envKey] = env[f.envKey]
		// For LEASE_TTL / LEASE_RENEW_EVERY individual syntax checks, avoid tripping
		// the cross-field comparison prematurely.
		if f.envKey == "LEASE_TTL" {
			probe["LEASE_RENEW_EVERY"] = "1ns"
		}
		if f.envKey == "LEASE_RENEW_EVERY" {
			probe["LEASE_TTL"] = "8760h"
		}
		if _, err := config.LoadFromMap(probe); err != nil {
			errs[f.jsonField] = err.Error()
		}
	}

	// Cross-field check: LEASE_RENEW_EVERY < LEASE_TTL.
	if errs["lease_ttl"] == "" && errs["lease_renew_every"] == "" {
		probe := make(map[string]string, len(base))
		for k, v := range base {
			probe[k] = v
		}
		probe["LEASE_TTL"] = env["LEASE_TTL"]
		probe["LEASE_RENEW_EVERY"] = env["LEASE_RENEW_EVERY"]
		if _, err := config.LoadFromMap(probe); err != nil {
			errs["lease_renew_every"] = err.Error()
		}
	}
}

func validateModels(cfg InstallConfig, errs map[string]string) (config.Catalog, []byte, []string) {
	if len(cfg.Models) == 0 {
		errs["models"] = "at least one model alias is required"
		return config.Catalog{}, nil, nil
	}

	doc := config.Catalog{
		Default: cfg.DefaultModel,
		Models:  make(map[string]config.Model, len(cfg.Models)),
	}
	seenAliases := make(map[string]bool, len(cfg.Models))
	providerSet := make(map[string]bool)

	for i, m := range cfg.Models {
		alias := strings.TrimSpace(m.Alias)
		provider := strings.TrimSpace(m.ConnectorProvider)
		upstream := strings.TrimSpace(m.UpstreamModel)
		if alias == "" {
			errs[fmt.Sprintf("models[%d].alias", i)] = "model alias is required"
			continue
		}
		if seenAliases[alias] {
			errs[fmt.Sprintf("models[%d].alias", i)] = fmt.Sprintf("duplicate model alias %q", alias)
			continue
		}
		seenAliases[alias] = true
		if provider == "" {
			errs[fmt.Sprintf("models[%d].connector_provider", i)] = "connector_provider is required"
		} else {
			providerSet[provider] = true
		}
		if upstream == "" {
			errs[fmt.Sprintf("models[%d].upstream_model", i)] = "upstream_model is required"
		}
		doc.Models[alias] = config.Model{
			Provider:        provider,
			Upstream:        upstream,
			ReasoningEffort: strings.TrimSpace(m.ReasoningEffort),
		}
	}

	providers := make([]string, 0, len(providerSet))
	for p := range providerSet {
		providers = append(providers, p)
	}
	sort.Strings(providers)

	for _, p := range providers {
		if strings.TrimSpace(cfg.ProviderAPIKeys[p]) == "" {
			errs["provider_api_keys."+p] = fmt.Sprintf("API key is required for model connector provider %q", p)
		}
	}

	rawYAML, err := yaml.Marshal(doc)
	if err != nil {
		errs["models"] = fmt.Sprintf("encode model catalog: %v", err)
		return config.Catalog{}, nil, providers
	}
	parsed, err := config.ParseCatalog(bytes.NewReader(rawYAML))
	if err != nil {
		if strings.Contains(err.Error(), "default model") {
			errs["default_model"] = "default_model must match one of the configured model aliases"
		} else if errs["models"] == "" {
			errs["models"] = err.Error()
		}
		return config.Catalog{}, nil, providers
	}
	return parsed, rawYAML, providers
}

func (s *Server) handleConfigDefaults(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, DefaultInstallConfig())
}

func validGitHubOrgLogin(login string) bool {
	return len(login) <= 39 && ghLoginPattern.MatchString(login)
}

func (s *Server) handleLookupGitHubOrg(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Login string `json:"github_org_login"`
		PAT   string `json:"github_pat"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 4<<10)).Decode(&in); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid JSON payload")
		return
	}
	login := strings.TrimSpace(in.Login)
	if !validGitHubOrgLogin(login) {
		writeJSONError(w, http.StatusBadRequest, "Enter a valid GitHub organization login, not a URL or display name.")
		return
	}
	gh := newAuditClient(r.Context(), s.githubHTTP, s.githubBase, strings.TrimSpace(in.PAT))
	org, status := gh.organization(login)
	switch status {
	case http.StatusOK:
		writeJSON(w, http.StatusOK, map[string]string{
			"github_org_id":    strconv.FormatInt(org.ID, 10),
			"github_org_login": org.Login,
		})
	case http.StatusNotFound:
		writeJSONError(w, http.StatusNotFound, "GitHub could not find that organization. Check the login and, if needed, enter the bot PAT and authorize it for SSO.")
	default:
		writeJSONError(w, http.StatusBadGateway, "Could not look up the organization. Check GitHub availability, rate limits and bot PAT access, or enter the ID manually.")
	}
}

func (s *Server) handleGenerateWebhookSecret(w http.ResponseWriter, _ *http.Request) {
	var buf [32]byte
	if _, err := io.ReadFull(rand.Reader, buf[:]); err != nil {
		writeJSONError(w, http.StatusInternalServerError, "failed to generate random secret")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{
		"secret": hex.EncodeToString(buf[:]),
	})
}

func (s *Server) handleConfigValidate(w http.ResponseWriter, r *http.Request) {
	var in InstallConfig
	if err := json.NewDecoder(io.LimitReader(r.Body, 256<<10)).Decode(&in); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid JSON payload")
		return
	}
	validated, fieldErrs := ValidateInstallConfig(in)
	if len(fieldErrs) > 0 {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]any{
			"valid":        false,
			"field_errors": fieldErrs,
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"valid":   true,
		"summary": validated.Summary(),
	})
}
