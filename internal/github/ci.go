package github

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"

	gh "github.com/google/go-github/v94/github"
)

// CITarget is the publication confirmed by the Worker, never a webhook claim.
type CITarget struct {
	RepoID, ForkID int64
	PR             int
	Branch, Head   string
}

type CIReport struct {
	Upstream Repository `json:"-"`
	State    string     `json:"state"`
	Commit   string     `json:"commit"`
	Base     string     `json:"base"`
	Failed   []Check    `json:"failed,omitempty"`
}

type Check struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	AppID      int64  `json:"app_id,omitempty"`
	DetailsURL string `json:"-"`
}

type requirement struct {
	Context       string
	IntegrationID int64 `json:"integration_id"`
}
type app struct{ DatabaseID int64 }
type protection struct {
	RequiresStatusChecks *bool
	RequiredStatusChecks []struct {
		Context string
		App     *app
	}
}
type result struct {
	ID, Name, Context, Status, Conclusion, State, DetailsURL string
	IsRequired                                               *bool
	CheckSuite                                               *struct{ App *app }
}

const checksQuery = `query($owner:String!, $repo:String!, $pr:Int!, $cursor:String, $merge:Boolean!) {
 repository(owner:$owner,name:$repo) {
  databaseId
  pullRequest(number:$pr) {
   state author { login } headRefName headRefOid headRepository { databaseId }
   baseRef { name branchProtectionRule { requiresStatusChecks requiredStatusChecks { context app { databaseId } } } }
   potentialMergeCommit { oid statusCheckRollup { contexts(first:1) { totalCount } } ...checks @include(if:$merge) }
   commits(last:1) @skip(if:$merge) { nodes { commit { ...checks } } }
  }
 }
}
fragment checks on Commit {
 oid
 rollup:statusCheckRollup { contexts(first:100,after:$cursor) {
  totalCount pageInfo { hasNextPage endCursor }
  nodes {
   ... on CheckRun { id name status conclusion detailsUrl isRequired(pullRequestNumber:$pr) checkSuite { app { databaseId } } }
   ... on StatusContext { id context state isRequired(pullRequestNumber:$pr) }
  }
 } }
}`

type commitChecks struct {
	OID               string
	StatusCheckRollup *struct{ Contexts struct{ TotalCount *int } }
	Rollup            *struct {
		Contexts struct {
			TotalCount *int
			PageInfo   struct {
				HasNextPage bool
				EndCursor   string
			}
			Nodes []result
		}
	}
}
type pullChecks struct {
	State, HeadRefName, HeadRefOID string
	Author                         struct{ Login string }
	HeadRepository                 struct{ DatabaseID int64 }
	BaseRef                        struct {
		Name                 string
		BranchProtectionRule json.RawMessage
	}
	PotentialMergeCommit *commitChecks
	Commits              struct {
		Nodes []struct{ Commit commitChecks }
	}
}

func (api *API) checkPage(ctx context.Context, up Repository, t CITarget, cursor any, merge bool) (*pullChecks, error) {
	var reply struct {
		Errors []json.RawMessage
		Data   struct {
			Repository struct {
				DatabaseID  int64
				PullRequest *pullChecks
			}
		}
	}
	req, err := api.client.NewRequest(ctx, "POST", "graphql", map[string]any{"query": checksQuery, "variables": map[string]any{
		"owner": up.Owner, "repo": up.Name, "pr": t.PR, "cursor": cursor, "merge": merge,
	}})
	if err != nil {
		return nil, errors.New("invalid checks query")
	}
	_, err = api.client.Do(req, &reply)
	p := reply.Data.Repository.PullRequest
	if err != nil || len(reply.Errors) > 0 || p == nil || reply.Data.Repository.DatabaseID != up.ID || p.BaseRef.Name == "" || p.HeadRefOID == "" {
		return nil, errors.New("cannot read PR, branch protection or checks")
	}
	if p.State != "OPEN" || !strings.EqualFold(p.Author.Login, api.bot.GetLogin()) || p.HeadRepository.DatabaseID != t.ForkID || p.HeadRefName != t.Branch || p.HeadRefOID != t.Head {
		return nil, Denied("PR closed or publication changed")
	}
	return p, nil
}

func (api *API) requirements(ctx context.Context, up Repository, base string, b *protection) ([]requirement, error) {
	type rule struct {
		Type       string
		Parameters struct {
			Checks []requirement `json:"required_status_checks"`
		}
	}
	rules, err := pages(func(o *gh.ListOptions) ([]*rule, *gh.Response, error) {
		path := fmt.Sprintf("repos/%s/rules/branches/%s?per_page=100&page=%d", up.FullName(), url.PathEscape(base), o.Page)
		req, err := api.client.NewRequest(ctx, "GET", path, nil)
		if err != nil {
			return nil, nil, err
		}
		var rows []*rule
		resp, err := api.client.Do(req, &rows)
		return rows, resp, err
	})
	if err != nil {
		return nil, errors.New("cannot read active branch rules")
	}
	var required []requirement
	for _, r := range rules {
		switch r.Type {
		case "required_status_checks":
			if r.Parameters.Checks == nil {
				return nil, errors.New("missing ruleset requirements")
			}
			required = append(required, r.Parameters.Checks...)
		case "", "workflows":
			return nil, errors.New("unverifiable branch rule")
		}
	}
	if b != nil {
		if b.RequiresStatusChecks == nil || (*b.RequiresStatusChecks && b.RequiredStatusChecks == nil) {
			return nil, errors.New("missing branch protection requirements")
		}
		if *b.RequiresStatusChecks {
			for _, c := range b.RequiredStatusChecks {
				r := requirement{Context: c.Context}
				if c.App != nil {
					if c.App.DatabaseID <= 0 {
						return nil, errors.New("missing required app")
					}
					r.IntegrationID = c.App.DatabaseID
				}
				required = append(required, r)
			}
		}
	}
	return required, nil
}

// RequiredChecks uses the test merge commit only when it has reported results.
// Read the policy separately so a missing check cannot look like success.
func (api *API) RequiredChecks(ctx context.Context, t CITarget) (CIReport, error) {
	up, err := api.VerifyUpstream(ctx, t.RepoID)
	if err != nil {
		return CIReport{}, err
	}
	report := CIReport{Upstream: up}
	var cursor any
	var results []result
	var merge bool
	for {
		p, err := api.checkPage(ctx, up, t, cursor, merge)
		if err != nil {
			return CIReport{}, err
		}
		m := p.PotentialMergeCommit
		useMerge := m != nil && m.StatusCheckRollup != nil
		if useMerge {
			count := m.StatusCheckRollup.Contexts.TotalCount
			if count == nil {
				return CIReport{}, errors.New("missing merge check count")
			}
			useMerge = *count > 0
		}
		if report.Base == "" {
			report.Base, report.Commit = p.BaseRef.Name, t.Head
			if useMerge {
				merge = true
				report.Commit = m.OID
				continue
			}
		}
		if useMerge != merge || p.BaseRef.Name != report.Base {
			return CIReport{}, errors.New("PR changed while reading checks")
		}
		c := m
		if !merge {
			if len(p.Commits.Nodes) != 1 {
				return CIReport{}, errors.New("missing head commit")
			}
			c = &p.Commits.Nodes[0].Commit
		}
		if c.OID == "" || c.OID != report.Commit {
			return CIReport{}, errors.New("test commit changed")
		}
		if c.Rollup != nil {
			page := c.Rollup.Contexts
			results = append(results, page.Nodes...)
			if page.PageInfo.HasNextPage {
				if page.PageInfo.EndCursor == "" || cursor == page.PageInfo.EndCursor {
					return CIReport{}, errors.New("incomplete check pagination")
				}
				cursor = page.PageInfo.EndCursor
				continue
			}
			if page.TotalCount == nil || *page.TotalCount != len(results) {
				return CIReport{}, errors.New("incomplete check results")
			}
		} else if merge || cursor != nil {
			return CIReport{}, errors.New("missing check results")
		}
		// A null protection rule is an explicit absence. A missing field
		// cannot establish that rulesets are the entire policy.
		var branch *protection
		if json.Unmarshal(p.BaseRef.BranchProtectionRule, &branch) != nil {
			return CIReport{}, errors.New("incomplete branch protection response")
		}
		required, err := api.requirements(ctx, up, report.Base, branch)
		if err != nil {
			return CIReport{}, err
		}
		err = report.evaluate(required, results)
		return report, err
	}
}

func (r *CIReport) evaluate(required []requirement, results []result) error {
	seen := make([]bool, len(required))
	ids := make(map[string]bool, len(results))
	r.State = "satisfied"
	for _, c := range results {
		if c.IsRequired == nil || c.ID == "" || ids[c.ID] {
			return errors.New("missing check identity or requirement")
		}
		ids[c.ID] = true
		if !*c.IsRequired {
			continue
		}
		check := Check{ID: c.ID, Name: c.Name, DetailsURL: c.DetailsURL}
		outcome := c.Conclusion
		if c.Context != "" {
			check.Name = c.Context
			outcome = c.State
		} else if c.CheckSuite != nil && c.CheckSuite.App != nil {
			check.AppID = c.CheckSuite.App.DatabaseID
		}
		matched := false
		for i, q := range required {
			if q.Context == check.Name && check.Name != "" && (q.IntegrationID <= 0 || q.IntegrationID == check.AppID) {
				seen[i], matched = true, true
			}
		}
		if !matched {
			return errors.New("required check source or policy mismatch")
		}
		if c.Context == "" && c.Status != "COMPLETED" {
			outcome = "PENDING"
		}
		switch outcome {
		case "SUCCESS", "SKIPPED", "NEUTRAL":
		case "FAILURE", "ERROR", "TIMED_OUT", "CANCELLED", "STARTUP_FAILURE":
			r.Failed = append(r.Failed, check)
		default:
			r.State = "pending"
		}
	}
	if len(required) == 0 {
		r.State = "pending"
	}
	for _, ok := range seen {
		if !ok {
			r.State = "pending"
		}
	}
	if len(r.Failed) > 0 {
		r.State = "failing"
	}
	return nil
}
