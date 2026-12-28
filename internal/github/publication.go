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
	case "BLOCKED", "NO_CHANGES":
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
