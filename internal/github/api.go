package github

import (
	"context"
	"errors"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/connectors"
	gh "github.com/google/go-github/v94/github"
)

// API is scoped to a freshly discovered OAuth connection and verified bot.
type API struct {
	client *gh.Client
	bot    *gh.User
	orgID  int64
}

// Denied identifies a confirmed eligibility failure. Other failures leave
// eligibility unknown and must be retried. Only fixed diagnostics leave the API.
type Denied string

func (d Denied) Error() string { return string(d) }

func Connect(ctx context.Context, gateway connectors.Gateway, cfg config.Config) (*API, error) {
	base, err := gateway.Resolve(ctx, cfg.GitHubAPIConnectorID, "github")
	if err != nil {
		return nil, err
	}
	client, err := gh.NewClient(gh.WithURLs(&base, &base), gh.WithTransport(gateway), gh.WithTimeout(10*time.Second))
	if err != nil {
		return nil, errors.New("invalid GitHub connector")
	}
	bot, _, err := client.Users.Get(ctx, "")
	if err != nil || bot.GetLogin() == "" {
		return nil, errors.New("cannot verify GitHub connector account")
	}
	if !strings.EqualFold(bot.GetLogin(), cfg.GitHubBotLogin) {
		return nil, errors.New("GitHub connector account mismatch")
	}
	return &API{client: client, bot: bot, orgID: cfg.GitHubOrgID}, nil
}

type Repository struct {
	ID            int64
	Owner         string
	Name          string
	Visibility    string
	DefaultBranch string
}

func (r Repository) FullName() string { return r.Owner + "/" + r.Name }

var repoPart = regexp.MustCompile(`^[a-zA-Z0-9._-]+$`)

func validPart(s string) bool {
	return s != "." && s != ".." && repoPart.MatchString(s)
}

// VerifyUpstream is shared by routing, admission and Worker revalidation.
func (api *API) VerifyUpstream(ctx context.Context, id int64) (Repository, error) {
	repo, resp, err := api.client.Repositories.GetByID(ctx, id)
	if err != nil {
		if resp != nil && resp.StatusCode == http.StatusNotFound {
			return Repository{}, Denied("upstream missing or inaccessible")
		}
		return Repository{}, errors.New("upstream lookup failed")
	}
	owner := repo.GetOwner()
	if id <= 0 || repo.GetID() != id || owner.GetType() != "Organization" ||
		api.orgID <= 0 || owner.GetID() != api.orgID {
		return Repository{}, Denied("upstream identity or organization mismatch")
	}
	if !validPart(owner.GetLogin()) || !validPart(repo.GetName()) {
		return Repository{}, errors.New("incomplete upstream name")
	}
	visibility := repo.GetVisibility()
	if visibility != "public" && visibility != "private" {
		return Repository{}, Denied("unsupported upstream visibility")
	}
	p := repo.GetPermissions()
	if !p.GetPull() || p.Push == nil || p.GetPush() || p.GetMaintain() || p.GetAdmin() {
		return Repository{}, Denied("upstream requires read access without write access")
	}
	if visibility == "public" {
		if err := api.verifyGrant(ctx, id); err != nil {
			return Repository{}, err
		}
	}
	return Repository{id, owner.GetLogin(), repo.GetName(), visibility, repo.GetDefaultBranch()}, nil
}

func (api *API) verifyGrant(ctx context.Context, id int64) error {
	opts := gh.RepositoryListByAuthenticatedUserOptions{
		Visibility: "public", Affiliation: "collaborator,organization_member",
		ListOptions: gh.ListOptions{Page: 1, PerPage: 100},
	}
	for {
		repos, resp, err := api.client.Repositories.ListByAuthenticatedUser(ctx, &opts)
		if err != nil || repos == nil || resp.StatusCode != http.StatusOK {
			return errors.New("public repository grant lookup incomplete")
		}
		for _, repo := range repos {
			if repo.GetID() <= 0 {
				return errors.New("public repository grant missing ID")
			}
			if repo.GetID() == id {
				return nil
			}
		}
		if resp.NextPage == 0 && resp.LastPage <= opts.Page && !strings.Contains(resp.Header.Get("Link"), `rel="next"`) {
			return Denied("no explicit public repository grant")
		}
		if resp.NextPage != opts.Page+1 {
			return errors.New("public repository pagination incomplete")
		}
		// Rebuild the request through the gateway, never follow a Link URL.
		opts.Page = resp.NextPage
	}
}

func (api *API) VerifyAssignment(ctx context.Context, up Repository, number int) error {
	issue, _, err := api.client.Issues.Get(ctx, up.Owner, up.Name, number)
	if err != nil || issue.GetNumber() != number {
		return errors.New("live assignment lookup failed")
	}
	if !issue.IsPullRequest() && issue.GetState() != "closed" {
		for _, user := range issue.Assignees {
			if strings.EqualFold(user.GetLogin(), api.bot.GetLogin()) {
				return nil
			}
		}
	}
	return Denied("issue closed or no longer assigned to bot")
}
