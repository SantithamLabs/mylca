package github

import (
	"context"
	"errors"
	"strings"

	gh "github.com/google/go-github/v94/github"
)

var errUnconfirmed = errors.New("GitHub write unconfirmed")

// Publication describes a single API write. Its target is fixed by the
// dispatch and verified context, never supplied by the agent.
type Publication struct {
	TurnID, Outcome, Summary, Commit string
}

func (p Publication) marker() string { return "<!-- mylca-turn:" + p.TurnID + " -->" }
func (p Publication) body() string   { return p.Summary + "\n\n" + p.marker() }
func (p Publication) marked(body string) bool {
	return strings.HasSuffix(strings.TrimSpace(body), p.marker())
}

func (api *API) matchesPR(pr *gh.PullRequest, t TurnContext, e Event, p Publication) bool {
	return pr.GetNumber() > 0 && (e.PRNumber == 0 || pr.GetNumber() == e.PRNumber) &&
		api.isBot(pr.GetUser()) && pr.GetBase().GetRepo().GetID() == t.Upstream.ID && pr.GetBase().GetRef() == t.Base &&
		pr.GetHead().GetRepo().GetID() == t.Fork.ID && pr.GetHead().GetRef() == t.Branch &&
		pr.GetHead().GetSHA() == p.Commit && p.marked(pr.GetBody())
}

// Write returns the PR, review or comment ID confirmed by GitHub.
func (api *API) Write(ctx context.Context, t TurnContext, e Event, p Publication) (int64, error) {
	u, n := t.Upstream, e.PRNumber
	body := p.body()
	switch p.Outcome {
	case "PUSHED":
		var pr *gh.PullRequest
		var err error
		if n == 0 {
			pr, _, err = api.client.PullRequests.Create(ctx, u.Owner, u.Name, gh.CreatePullRequest{Title: &t.Title, Head: t.Fork.Owner + ":" + t.Branch, Base: t.Base, Body: &body})
		} else {
			body = t.Body + "\n\n" + body
			pr, _, err = api.client.PullRequests.Edit(ctx, u.Owner, u.Name, n, &gh.PullRequest{Body: &body})
		}
		if err == nil && api.matchesPR(pr, t, e, p) {
			return int64(pr.GetNumber()), nil
		}
	case "COMMENT", "REQUEST_CHANGES":
		if p.Commit == "" || t.HeadSHA != p.Commit || n <= 0 {
			return 0, Denied("invalid review commit")
		}
		r, _, err := api.client.PullRequests.CreateReview(ctx, u.Owner, u.Name, n, gh.PullRequestReviewRequest{CommitID: &p.Commit, Body: &body, Event: &p.Outcome})
		if err == nil && api.matchesReview(r, p) {
			return r.GetID(), nil
		}
	case "REPLIED":
		if n <= 0 || e.Comment == nil {
			return 0, Denied("missing reply target")
		}
		if root := e.Comment.ThreadRootID; root > 0 {
			c, _, err := api.client.PullRequests.CreateCommentInReplyTo(ctx, u.Owner, u.Name, n, body, root)
			if err == nil && c.GetID() > 0 && c.GetInReplyTo() == root && api.isBot(c.GetUser()) && p.marked(c.GetBody()) {
				return c.GetID(), nil
			}
			return 0, errUnconfirmed
		}
		fallthrough
	case "BLOCKED", "NO_CHANGES", "NOTIFIED":
		if n == 0 {
			n = e.IssueNumber
		}
		c, _, err := api.client.Issues.CreateComment(ctx, u.Owner, u.Name, n, gh.IssueCommentRequest{Body: body})
		if err == nil && c.GetID() > 0 && api.isBot(c.GetUser()) && p.marked(c.GetBody()) {
			return c.GetID(), nil
		}
	}
	return 0, errUnconfirmed
}

func (api *API) matchesReview(r *gh.PullRequestReview, p Publication) bool {
	state := "COMMENTED"
	if p.Outcome == "REQUEST_CHANGES" {
		state = "CHANGES_REQUESTED"
	}
	return r.GetID() > 0 && r.GetCommitID() == p.Commit && r.GetState() == state && api.isBot(r.GetUser()) && p.marked(r.GetBody())
}

// Find searches only the intended conversation. A submitted review may
// already have consumed the request, so perform this read before requiring
// fresh authorization for another write. Incomplete reads are never misses.
func (api *API) Find(ctx context.Context, t TurnContext, e Event, p Publication) (int64, error) {
	u, err := api.VerifyUpstream(ctx, e.RepoID)
	if err != nil {
		return 0, err
	}
	if u.ID != t.Upstream.ID || u.Visibility != t.Upstream.Visibility {
		return 0, Denied("target changed")
	}
	n := e.PRNumber
	switch p.Outcome {
	case "PUSHED":
		var prs []*gh.PullRequest
		if n > 0 {
			pr, _, err := api.client.PullRequests.Get(ctx, u.Owner, u.Name, n)
			if err != nil || pr.GetNumber() != n {
				return 0, errUnconfirmed
			}
			prs = []*gh.PullRequest{pr}
		} else {
			prs, err = pages(func(o *gh.ListOptions) ([]*gh.PullRequest, *gh.Response, error) {
				return api.client.PullRequests.List(ctx, u.Owner, u.Name, &gh.PullRequestListOptions{State: "all", Head: t.Fork.Owner + ":" + t.Branch, Base: t.Base, ListOptions: *o})
			})
			if err != nil {
				return 0, err
			}
		}
		for _, pr := range prs {
			if api.matchesPR(pr, t, e, p) {
				return int64(pr.GetNumber()), nil
			}
			if api.isBot(pr.GetUser()) && p.marked(pr.GetBody()) {
				return 0, errUnconfirmed
			}
		}
	case "COMMENT", "REQUEST_CHANGES":
		reviews, err := pages(func(o *gh.ListOptions) ([]*gh.PullRequestReview, *gh.Response, error) {
			return api.client.PullRequests.ListReviews(ctx, u.Owner, u.Name, n, o)
		})
		if err != nil {
			return 0, err
		}
		for _, r := range reviews {
			if api.matchesReview(r, p) {
				return r.GetID(), nil
			}
			if api.isBot(r.GetUser()) && p.marked(r.GetBody()) {
				return 0, errUnconfirmed
			}
		}
	case "REPLIED":
		if e.Comment == nil {
			return 0, errUnconfirmed
		}
		if root := e.Comment.ThreadRootID; root > 0 {
			comments, err := pages(func(o *gh.ListOptions) ([]*gh.PullRequestComment, *gh.Response, error) {
				return api.client.PullRequests.ListComments(ctx, u.Owner, u.Name, n, &gh.PullRequestListCommentsOptions{ListOptions: *o})
			})
			if err != nil {
				return 0, err
			}
			for _, c := range comments {
				if api.isBot(c.GetUser()) && p.marked(c.GetBody()) {
					if c.GetInReplyTo() != root || c.GetID() <= 0 {
						return 0, errUnconfirmed
					}
					return c.GetID(), nil
				}
			}
			return 0, nil
		}
		fallthrough
	case "NO_CHANGES", "BLOCKED", "NOTIFIED":
		if n == 0 {
			n = e.IssueNumber
		}
		comments, err := api.conversation(ctx, u, n)
		if err != nil {
			return 0, err
		}
		for _, c := range comments {
			if api.isBot(c.GetUser()) && p.marked(c.GetBody()) {
				if c.GetID() <= 0 {
					return 0, errUnconfirmed
				}
				return c.GetID(), nil
			}
		}
	default:
		return 0, errUnconfirmed
	}
	return 0, nil
}
