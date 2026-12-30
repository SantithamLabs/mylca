package github

import (
	"context"
	"errors"
	"fmt"
	"strings"

	gh "github.com/google/go-github/v94/github"
)

// TurnContext contains only the target and text needed by the Worker.
// Repository names come from numeric lookups, never from the delivery.
type TurnContext struct {
	Repair                *RepairContext `json:",omitempty"`
	Upstream, Fork        Repository
	Base, Branch, HeadSHA string
	Title, Body, Review   string
	Conversation, Inline  []Feedback
	issueAuthor           *User // Live authority for initial model selection; not agent context.
}

type Feedback struct {
	AuthorID           int64
	ID, Root           int64
	Author, Body, Path string
}

func pages[T any](list func(*gh.ListOptions) ([]*T, *gh.Response, error)) ([]*T, error) {
	var all []*T
	for page := 1; ; page++ {
		items, r, err := list(&gh.ListOptions{Page: page, PerPage: 100})
		if err != nil || r == nil || r.StatusCode != 200 || items == nil {
			return nil, errors.New("incomplete GitHub listing")
		}
		for _, item := range items {
			if item == nil {
				return nil, errors.New("invalid GitHub listing")
			}
		}
		all = append(all, items...)
		if r.NextPage == 0 && r.LastPage <= page && !strings.Contains(r.Header.Get("Link"), `rel="next"`) {
			return all, nil
		}
		if r.NextPage != page+1 {
			return nil, errors.New("incomplete GitHub pagination")
		}
		// Only take the page number from Link. Rebuild URLs through the Connector.
	}
}

func (api *API) isBot(u *gh.User) bool {
	return strings.EqualFold(u.GetLogin(), api.bot.GetLogin()) && (api.bot.GetID() == 0 || u.GetID() == api.bot.GetID())
}

func (api *API) LoadTurn(ctx context.Context, mode string, e Event) (TurnContext, error) {
	var t TurnContext
	up, err := api.VerifyUpstream(ctx, e.RepoID)
	if err != nil {
		return t, err
	}
	t.Upstream, t.Base = up, e.BaseRef
	code := mode == "CODE" || mode == "NOTICE"
	if code {
		if e.IssueNumber <= 0 || e.ForkRepoID <= 0 || (e.PRNumber == 0 && t.Base == "") {
			return t, Denied("missing coding target")
		}
		fork, err := api.lookupFork(ctx, up, e.ForkRepoID, "")
		if err != nil {
			return t, err
		}
		if !fork.GetFork() || !validPart(fork.GetOwner().GetLogin()) {
			return t, Denied("invalid fork")
		}
		t.Fork = Repository{fork.GetID(), fork.GetOwner().GetLogin(), fork.GetName(), fork.GetVisibility(), fork.GetDefaultBranch()}
		t.Branch = fmt.Sprintf("mylca/issue-%d", e.IssueNumber)
		if e.PRNumber == 0 && mode == "CODE" {
			issue, _, err := api.client.Issues.Get(ctx, up.Owner, up.Name, e.IssueNumber)
			if err != nil {
				return t, errors.New("issue unavailable")
			}
			if issue.GetNumber() != e.IssueNumber || issue.IsPullRequest() || issue.GetState() != "open" {
				return t, Denied("invalid or closed issue")
			}
			for _, u := range issue.Assignees {
				if api.isBot(u) {
					t.Title, t.Body = issue.GetTitle(), issue.GetBody()
					t.issueAuthor = user(issue.GetUser())
					return t, nil
				}
			}
			return t, Denied("assignment withdrawn")
		}
	} else if (mode != "REVIEW" && mode != "REPLY") || e.ForkRepoID != 0 || e.IssueNumber != 0 {
		return t, Denied("invalid human PR target")
	}
	pr, err := api.openPR(ctx, up, e.PRNumber, t.Fork.ID, t.Branch)
	if err != nil {
		return t, err
	}
	// A turn starts from the live base and head; Recheck compares them against
	// the target pinned at the start of this turn, not an older delivery.
	t.Base, t.HeadSHA, t.Title, t.Body = pr.GetBase().GetRef(), pr.GetHead().GetSHA(), pr.GetTitle(), pr.GetBody()
	if mode == "REVIEW" {
		requested := false
		for _, u := range pr.RequestedReviewers {
			requested = requested || api.isBot(u)
		}
		if !requested || e.EventType != "pull_request" || e.Action != "review_requested" || e.RequestedReviewer == nil || !strings.EqualFold(e.RequestedReviewer.Login, api.bot.GetLogin()) {
			return t, Denied("no explicit review request")
		}
	}
	if mode == "REPLY" && (e.Comment == nil || !e.Comment.MentionsBot || e.Comment.ID <= 0 ||
		(e.EventType != "issue_comment" && e.EventType != "pull_request_review_comment") ||
		(e.EventType == "pull_request_review_comment") != (e.Comment.ThreadRootID > 0)) {
		return t, Denied("invalid reply target")
	}
	err = api.feedback(ctx, &t, e)
	return t, err
}

// VerifyOpenPR checks the recorded target before reactivating a Worker. A
// nonzero fork ID identifies a bot PR and binds it to the recorded branch.
func (api *API) VerifyOpenPR(ctx context.Context, up Repository, number int, forkID int64, branch string) error {
	_, err := api.openPR(ctx, up, number, forkID, branch)
	return err
}

func (api *API) openPR(ctx context.Context, up Repository, number int, forkID int64, branch string) (*gh.PullRequest, error) {
	if number <= 0 {
		return nil, Denied("missing PR")
	}
	pr, _, err := api.client.PullRequests.Get(ctx, up.Owner, up.Name, number)
	if err != nil {
		return nil, errors.New("PR unavailable")
	}
	head, base := pr.GetHead(), pr.GetBase()
	botPR := forkID != 0
	if pr.GetNumber() != number || pr.GetState() != "open" || base.GetRepo().GetID() != up.ID ||
		base.GetRef() == "" || head.GetSHA() == "" || pr.GetUser().GetLogin() == "" || botPR != api.isBot(pr.GetUser()) {
		return nil, Denied("PR target changed")
	}
	if botPR && (head.GetRepo().GetID() != forkID || head.GetRef() != branch) {
		return nil, Denied("unexpected fork branch")
	}
	return pr, nil
}

func (api *API) feedback(ctx context.Context, t *TurnContext, e Event) error {
	u, n := t.Upstream, e.PRNumber
	if e.ReviewID > 0 {
		review, _, err := api.client.PullRequests.GetReview(ctx, u.Owner, u.Name, n, e.ReviewID)
		if err != nil || review.GetID() != e.ReviewID {
			return errors.New("review unavailable")
		}
		t.Review = review.GetBody()
	}
	needed := map[int64]bool{}
	for _, id := range e.ReviewCommentIDs {
		needed[id] = true
	}
	var root int64
	if e.Comment != nil {
		if e.EventType == "issue_comment" {
			comments, err := api.conversation(ctx, u, n)
			if err != nil {
				return err
			}
			found := false
			for _, c := range comments {
				found = found || c.GetID() == e.Comment.ID
				t.Conversation = append(t.Conversation, Feedback{AuthorID: c.GetUser().GetID(), ID: c.GetID(), Author: c.GetUser().GetLogin(), Body: c.GetBody()})
			}
			if !found {
				return Denied("missing conversation comment")
			}
		} else {
			root = e.Comment.ThreadRootID
			needed[e.Comment.ID] = true
		}
	}
	if e.ReviewID == 0 && len(needed) == 0 {
		return nil
	}
	comments, err := pages(func(o *gh.ListOptions) ([]*gh.PullRequestComment, *gh.Response, error) {
		if e.ReviewID > 0 && root == 0 {
			return api.client.PullRequests.ListReviewComments(ctx, u.Owner, u.Name, n, e.ReviewID, o)
		}
		return api.client.PullRequests.ListComments(ctx, u.Owner, u.Name, n, &gh.PullRequestListCommentsOptions{ListOptions: *o})
	})
	if err != nil {
		return err
	}
	foundRoot := root == 0
	for _, c := range comments {
		if root > 0 && c.GetInReplyTo() != root {
			if c.GetID() != root || c.GetInReplyTo() != 0 {
				continue
			}
			foundRoot = true
		}
		delete(needed, c.GetID())
		t.Inline = append(t.Inline, Feedback{AuthorID: c.GetUser().GetID(), ID: c.GetID(), Root: c.GetInReplyTo(), Author: c.GetUser().GetLogin(), Body: c.GetBody(), Path: c.GetPath()})
	}
	if !foundRoot || len(needed) > 0 {
		return Denied("missing review thread or feedback")
	}
	return nil
}

func (api *API) conversation(ctx context.Context, u Repository, n int) ([]*gh.IssueComment, error) {
	return pages(func(o *gh.ListOptions) ([]*gh.IssueComment, *gh.Response, error) {
		return api.client.Issues.ListComments(ctx, u.Owner, u.Name, n, &gh.IssueListCommentsOptions{ListOptions: *o})
	})
}

// Recheck resolves canonical names again, including after a rename. A
// visibility change invalidates the entire turn even if the fork followed it.
func (api *API) Recheck(ctx context.Context, mode string, e Event, before TurnContext) (TurnContext, error) {
	now, err := api.LoadTurn(ctx, mode, e)
	if err != nil {
		return now, err
	}
	if now.Upstream.ID != before.Upstream.ID || now.Upstream.Visibility != before.Upstream.Visibility ||
		now.Fork.ID != before.Fork.ID || now.Base != before.Base || now.Branch != before.Branch {
		return now, Denied("repository or target changed")
	}
	return now, nil
}
