package installer

import (
	"net/http"
	"net/url"
	"regexp"
	"strings"
)

var auditRepoName = regexp.MustCompile(`^[a-zA-Z0-9._-]+$`)

type auditRepository struct {
	ID               int64
	Name, Visibility string
	DefaultBranch    string `json:"default_branch"`
	AllowForking     *bool  `json:"allow_forking"`
	Fork             *bool
	Owner            struct {
		ID    int64
		Login string
	}
	Parent      struct{ ID int64 }
	Permissions struct {
		Pull, Push              *bool
		Admin, Maintain, Triage bool
	}
}

func (a *githubAudit) repositories() {
	repos, complete := auditPages[auditRepository](a.bot, "/user/repos?affiliation=collaborator,organization_member")
	count := 0
	for _, repo := range repos {
		if a.ctx.Err() != nil {
			complete = false
			break
		}
		if repo.Owner.ID <= 0 || repo.Owner.Login == "" {
			complete = false
			continue
		}
		byID := repo.Owner.ID == a.orgID
		byName := strings.EqualFold(repo.Owner.Login, a.org)
		if byID != byName {
			complete = false
			continue
		}
		if !byID {
			continue
		}
		if repo.ID <= 0 || !auditRepoName.MatchString(repo.Name) || repo.Name == "." || repo.Name == ".." {
			complete = false
			continue
		}
		count++
		a.upstream(repo)
	}
	const name = "Bot repository discovery"
	switch {
	case !complete:
		a.add(name, unverifiable, "Refresh after checking bot access and organization identity. The grant list may be incomplete.")
	case count == 0:
		a.add(name, notApplicable, "No organization grants found. Grant Read when onboarding an upstream (E03-01).")
	default:
		a.add(name, passed, "Compare discovered grants with intended upstreams (E03-01).")
	}
}

func (a *githubAudit) upstream(repo auditRepository) {
	fullName := a.org + "/" + repo.Name
	path := "/repos/" + fullName
	p := repo.Permissions
	access := unverifiable
	switch {
	case p.Admin || p.Maintain || p.Triage || (p.Push != nil && *p.Push) || (p.Pull != nil && !*p.Pull):
		access = failed
	case p.Pull != nil && p.Push != nil:
		access = passed
	}
	a.add(fullName+" bot access", access, "Grant the bot Read only; remove inherited write or merge access (E03-01).")

	visibility := passed
	switch repo.Visibility {
	case "public", "private":
		a.workflowPolicy(path, repo.Visibility, fullName)
	case "":
		visibility = unverifiable
	default:
		visibility = failed
	}
	a.add(fullName+" visibility", visibility, "Use public or private upstreams only. Public fork pushes are immediately public (E03-01).")
	if repo.Visibility == "private" {
		allowed := repo.AllowForking
		for _, client := range []*auditClient{a.bot, a.operator} {
			if allowed != nil || client == nil {
				break
			}
			var detail auditRepository
			if status, _ := client.get(path, &detail); status == http.StatusOK && detail.ID == repo.ID {
				allowed = detail.AllowForking
			}
		}
		status := unverifiable
		if allowed != nil {
			status = passed
			if !*allowed {
				status = failed
			}
		}
		a.add(fullName+" private forking", status, "Allow private forks into the bot's personal namespace; check enterprise overrides (E03-01).")
	}
	a.defaultChecks(path, fullName, repo.DefaultBranch)
	a.botFork(repo)
}

type auditContext struct{ Context string }

type auditRule struct {
	Type       string
	Parameters struct {
		Checks []auditContext `json:"required_status_checks"`
	}
}

type auditProtection struct {
	Required struct {
		Level    string `json:"enforcement_level"`
		Checks   []auditContext
		Contexts []string
	} `json:"required_status_checks"`
}

func (p auditProtection) status() string {
	r := p.Required
	if r.Level == "off" {
		return failed
	}
	for _, c := range r.Checks {
		if strings.TrimSpace(c.Context) != "" {
			return passed
		}
	}
	for _, c := range r.Contexts {
		if strings.TrimSpace(c) != "" {
			return passed
		}
	}
	if r.Checks != nil && r.Contexts != nil && len(r.Checks)+len(r.Contexts) == 0 {
		return failed
	}
	return unverifiable
}

// The rules endpoint includes active inherited rules, not evaluate-only rules.
func auditActiveChecks(client *auditClient, path string) (bool, bool) {
	rules, complete := auditPages[auditRule](client, path)
	found := false
	for _, rule := range rules {
		if rule.Type == "" {
			complete = false
		}
		if rule.Type != "required_status_checks" {
			continue
		}
		if rule.Parameters.Checks == nil {
			complete = false
		}
		for _, check := range rule.Parameters.Checks {
			if strings.TrimSpace(check.Context) == "" {
				complete = false
			} else {
				found = true
			}
		}
	}
	return found, complete
}

// A missing classic policy is conclusive only if rules were also enumerated.
func (a *githubAudit) defaultChecks(path, fullName, branch string) {
	name := fullName + " default branch required checks"
	const guidance = "Require status checks via an active ruleset or branch protection. Review other PR bases separately (E03-01)."
	if branch == "" || branch == "." || branch == ".." {
		a.add(name, unverifiable, guidance)
		return
	}
	branch = url.PathEscape(branch)
	rulesPath := path + "/rules/branches/" + branch
	found, botComplete := auditActiveChecks(a.bot, rulesPath)
	if !botComplete {
		a.add(fullName+" bot check visibility", unverifiable, "Verify the bot can read all active rules on the default branch (E03-01).")
		complete := false
		if a.operator != nil {
			found, complete = auditActiveChecks(a.operator, rulesPath)
		}
		if !complete {
			a.add(name, unverifiable, guidance)
			return
		}
	}
	if found {
		a.add(name, passed, guidance)
		return
	}
	branchPath := path + "/branches/" + branch
	var summary struct {
		Protected  *bool
		Protection auditProtection
	}
	status := unverifiable
	if code, _ := a.bot.get(branchPath, &summary); code == http.StatusOK {
		status = summary.Protection.status()
		if summary.Protected != nil && !*summary.Protected {
			status = failed
		}
	}
	if status == unverifiable && a.operator != nil {
		var policy auditProtection
		if code, _ := a.operator.get(branchPath+"/protection", &policy); code == http.StatusOK {
			status = policy.status()
			if status == passed && botComplete {
				a.add(fullName+" bot check visibility", unverifiable, "Only the operator confirmed protection. Verify bot visibility on a live PR (E03-01).")
			}
		}
	}
	a.add(name, status, guidance)
}

func (a *githubAudit) botFork(up auditRepository) {
	fullName := a.login + "/" + up.Name
	path := "/repos/" + fullName
	var fork auditRepository
	if code, _ := a.bot.get(path, &fork); code != http.StatusOK {
		a.add(fullName+" fork", unverifiable, "Fork absent or inaccessible. Verify after the first assignment; no fork is needed to install (E03-01).")
		return
	}
	status := unverifiable
	switch {
	case (fork.Fork != nil && !*fork.Fork) || fork.ID == up.ID ||
		(fork.Name != "" && !strings.EqualFold(fork.Name, up.Name)) ||
		(fork.Owner.Login != "" && !strings.EqualFold(fork.Owner.Login, a.login)) ||
		(fork.Parent.ID > 0 && fork.Parent.ID != up.ID) ||
		(fork.Visibility != "" && up.Visibility != "" && fork.Visibility != up.Visibility) ||
		(fork.Permissions.Push != nil && !*fork.Permissions.Push):
		status = failed
	case fork.ID > 0 && fork.Name != "" && fork.Owner.Login != "" && fork.Parent.ID > 0 &&
		fork.Visibility != "" && fork.Permissions.Push != nil && (up.Visibility == "public" || up.Visibility == "private"):
		status = passed
	}
	a.add(fullName+" fork", status, "Verify bot ownership, the original parent, matching visibility and bot write access (E03-01).")

	status = unverifiable
	for _, client := range []*auditClient{a.bot, a.operator} {
		if client == nil {
			continue
		}
		var actions struct{ Enabled *bool }
		if code, _ := client.get(path+"/actions/permissions", &actions); code == http.StatusOK && actions.Enabled != nil {
			status = passed
			if *actions.Enabled {
				status = failed
			}
			break
		}
	}
	a.add(fullName+" fork Actions", status, "Disable GitHub Actions on the bot fork (E03-01).")
}
