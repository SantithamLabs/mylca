package installer

import "slices"

// Never substitute the bot credential for a missing operator credential.
func (a *githubAudit) readPolicy(path string, out any) bool {
	if a.operator == nil {
		return false
	}
	status, _ := a.operator.get(path, out)
	return status == 200
}

func (a *githubAudit) policies(webhookURL string) {
	prefix := "/orgs/" + a.org
	var org struct {
		Base string `json:"default_repository_permission"`
		Fork *bool  `json:"members_can_fork_private_repositories"`
	}
	base, fork := unverifiable, unverifiable
	if a.readPolicy(prefix, &org) {
		switch org.Base {
		case "none":
			base = passed
		case "read", "write", "admin", "triage", "maintain":
			base = failed
		}
		if org.Fork != nil {
			fork = failed
			if *org.Fork {
				fork = passed
			}
		}
	}
	a.add("Organization base permissions", base, "E03-01: Set organization base permissions to No permission.")
	a.add("Organization private forking", fork, "E03-01: Allow private forks and confirm enterprise policies permit forks into the bot’s personal account.")
	a.workflowPolicy(prefix, "public", "Organization")
	a.workflowPolicy(prefix, "private", "Organization")
	if webhookURL == "" {
		a.add("Organization webhook", notApplicable, "E03-06: Refresh at handoff with the deployment’s webhook URL.")
		return
	}
	a.add("Organization webhook", a.webhookPolicy(prefix, webhookURL), "E03-06: Configure one active application/json hook at the handoff URL with exactly the six listed events. Leave unrelated hooks alone.")
}

func (a *githubAudit) workflowPolicy(prefix, visibility, label string) {
	path := prefix + "/actions/permissions/"
	status := unverifiable
	switch visibility {
	case "public":
		var policy struct {
			Approval string `json:"approval_policy"`
		}
		if a.readPolicy(path+"fork-pr-contributor-approval", &policy) {
			switch policy.Approval {
			case "all_external_contributors":
				status = passed
			case "first_time_contributors", "first_time_contributors_new_to_github":
				status = failed
			}
		}
		a.add(label+" public fork PR approval", status, "E03-01: Require approval for all external contributors. Organization members may bypass approval.")
	case "private":
		var policy struct {
			Run      *bool `json:"run_workflows_from_fork_pull_requests"`
			Approval *bool `json:"require_approval_for_fork_pr_workflows"`
			Write    *bool `json:"send_write_tokens_to_workflows"`
			Secrets  *bool `json:"send_secrets_and_variables"`
		}
		if a.readPolicy(path+"fork-pr-workflows-private-repos", &policy) {
			// A known violation blocks provisioning even if another field is absent.
			switch {
			case policy.Run != nil && !*policy.Run, policy.Approval != nil && !*policy.Approval,
				policy.Write != nil && *policy.Write, policy.Secrets != nil && *policy.Secrets:
				status = failed
			case policy.Run != nil && policy.Approval != nil && policy.Write != nil && policy.Secrets != nil:
				status = passed
			}
		}
		a.add(label+" private fork PR workflows", status, "E03-01: Enable private fork PR workflows, require approval and disable sending write tokens, secrets and variables.")
	}
}

type organizationHook struct {
	Active *bool    `json:"active"`
	Events []string `json:"events"`
	Config struct {
		URL         string `json:"url"`
		ContentType string `json:"content_type"`
	} `json:"config"`
}

func (a *githubAudit) webhookPolicy(prefix, webhookURL string) string {
	if a.operator == nil {
		return unverifiable
	}
	hooks, complete := auditPages[organizationHook](a.operator, prefix+"/hooks")
	if !complete {
		return unverifiable
	}
	var match *organizationHook
	unknownURL := false
	for i := range hooks {
		switch hooks[i].Config.URL {
		case "":
			unknownURL = true
		case webhookURL:
			if match != nil {
				return failed
			}
			match = &hooks[i]
		}
	}
	if match == nil {
		if unknownURL {
			return unverifiable
		}
		return failed
	}
	if match.Active != nil && !*match.Active || match.Config.ContentType != "" && match.Config.ContentType != "json" {
		return failed
	}
	if match.Events != nil {
		if len(match.Events) != len(RequiredWebhookEvents) {
			return failed
		}
		for _, event := range RequiredWebhookEvents {
			if !slices.Contains(match.Events, event) {
				return failed
			}
		}
	}
	if unknownURL || match.Active == nil || match.Config.ContentType == "" || match.Events == nil {
		return unverifiable
	}
	return passed
}
