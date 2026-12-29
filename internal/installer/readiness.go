package installer

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"time"
)

const (
	passed        = "passed"
	failed        = "failed"
	unverifiable  = "unverifiable"
	notApplicable = "not applicable"
)

type ReadinessCheck struct {
	Name     string `json:"name"`
	Status   string `json:"status"`
	Guidance string `json:"guidance"`
}

type readinessReport struct {
	Checks  []ReadinessCheck `json:"checks"`
	Blocked bool             `json:"blocked"`
}

type githubAudit struct {
	ctx        context.Context
	bot        *auditClient
	operator   *auditClient
	org, login string
	orgID      int64
	checks     []ReadinessCheck
}

func (a *githubAudit) add(name, status, guidance string) {
	a.checks = append(a.checks, ReadinessCheck{Name: name, Status: status, Guidance: guidance})
}

// The operator token belongs to this HTTP request, never InstallConfig or run state.
type auditRequest struct {
	InstallConfig
	OperatorToken string `json:"github_operator_token"`
}

func (s *Server) githubReadiness(ctx context.Context, cfg ValidatedConfig, operator, webhook string) readinessReport {
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	operator = strings.TrimSpace(operator)
	a := githubAudit{
		ctx: ctx, org: cfg.Raw.GitHubOrgLogin, orgID: cfg.Router.GitHubOrgID, login: cfg.Router.GitHubBotLogin,
		bot: newAuditClient(ctx, s.githubHTTP, s.githubBase, cfg.Raw.GitHubPAT),
	}
	if operator != "" {
		for _, secret := range cfg.Secrets() {
			if operator == secret {
				a.add("Operator credential", failed, "Use a separate read-only GitHub operator token or leave it blank. Never reuse a deployment secret.")
				return readinessReport{Checks: a.checks, Blocked: true}
			}
		}
		a.operator = newAuditClient(ctx, s.githubHTTP, s.githubBase, operator)
	}
	// Identity is mandatory: a typo here would provision policies for the wrong namespace.
	_, patErr := a.bot.verifyPAT(a.login)
	if patErr != nil {
		status := failed
		guidance := patErr.Error()
		if patErr == errPATUnavailable {
			status = unverifiable
			guidance = "GitHub did not confirm identity and scopes. Check access, SSO and rate limits, then retry."
		}
		a.add("Bot identity and classic PAT", status, guidance)
		return readinessReport{Checks: a.checks, Blocked: true}
	}
	a.add("Bot identity and classic PAT", passed, "The bot login matches and the only scopes are repo and workflow.")
	var org struct {
		ID    int64
		Login string
	}
	status, _ := a.bot.get("/orgs/"+a.org, &org)
	if status != http.StatusOK || org.ID == 0 || org.Login == "" {
		a.add("Organization identity", unverifiable, "Cannot install until the bot can read the organization. Check the login, SSO authorization and GitHub availability.")
		return readinessReport{Checks: a.checks, Blocked: true}
	}
	if org.ID != a.orgID || org.Login != a.org {
		a.add("Organization identity", failed, "Use the canonical organization login (including case) and its matching numeric ID.")
		return readinessReport{Checks: a.checks, Blocked: true}
	}
	a.add("Organization identity", passed, "Canonical login and numeric ID match GitHub.")
	if a.operator == nil {
		a.add("Operator access", unverifiable, "No operator token supplied. Check privileged settings manually or rerun with separate read-only access.")
	}
	a.policies(webhook)
	a.repositories()
	if a.bot.limited || (a.operator != nil && a.operator.limited) || ctx.Err() != nil {
		a.add("Audit coverage", unverifiable, "GitHub rate limit or audit timeout reached. Retry later to check remaining settings.")
	}
	a.add("E03-01 · Organization access", unverifiable, "Confirm enterprise and SSO policies permit Fly OAuth and the classic PAT. Check PAT expiry and compare visible repositories with intended grants; public visibility is not enrollment.")
	a.add("E03-01 · Workflow review", unverifiable, "Inspect non-default bases and unprivileged pull_request jobs. Withhold write tokens, secrets and variables. Organization members can trigger public workflows without approval.")
	a.add("E03-01 · Live onboarding", unverifiable, "Test assignment, matching private and public forks, rename and revocation. Confirm the bot cannot push upstream or merge. Shared Connectors can expose private data to public PR code.")
	a.add("E03-06 · Signed delivery", unverifiable, "Verify the webhook secret with a signed delivery (202), redelivery (200, one inbox row), wrong organization (200, ignored) and bad signature (401).")
	report := readinessReport{Checks: a.checks}
	redactor := NewRedactor(cfg.Secrets()...)
	redactor.Add(operator)
	for i := range report.Checks {
		check := &report.Checks[i]
		check.Name = redactor.Scrub(check.Name)
		check.Guidance = redactor.Scrub(check.Guidance)
		if check.Status == failed {
			report.Blocked = true
		}
	}
	return report
}

// Handoff always inspects the original deployment and its actual endpoint, not
// potentially edited form fields. The caller can supply a fresh operator token.
func (s *Server) handleReadiness(w http.ResponseWriter, r *http.Request) {
	var in struct {
		OperatorToken string `json:"github_operator_token"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 16<<10)).Decode(&in); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid JSON payload")
		return
	}
	cfg, url, ok := s.engine.handoffConfig(r.PathValue("id"))
	if !ok {
		writeJSONError(w, http.StatusConflict, "a completed installation with a webhook URL is required")
		return
	}
	writeJSON(w, http.StatusOK, s.githubReadiness(r.Context(), cfg, in.OperatorToken, url))
}
