package github

import (
	"context"
	"errors"
	"fmt"
	"strings"

	gh "github.com/google/go-github/v94/github"
)

// RequestIssueAuthorReview notifies the issue author after opening a bot PR or
// publishing changes in response to feedback. CI repairs do not notify reviewers.
// The caller has already confirmed publication; a request failure must not undo it.
func (api *API) RequestIssueAuthorReview(ctx context.Context, t TurnContext, e Event, p Publication, number int64) error {
	if p.Outcome != "PUSHED" || e.IssueNumber <= 0 || t.Fork.ID <= 0 || len(e.CIFailures) > 0 {
		return nil
	}
	if e.PRNumber != 0 && (int64(e.PRNumber) != number || e.ReviewID == 0 && e.Comment == nil && len(e.ReviewCommentIDs) == 0) {
		return nil
	}
	up, err := api.VerifyUpstream(ctx, e.RepoID)
	if err != nil {
		return err
	}
	if up.ID != t.Upstream.ID || up.Visibility != t.Upstream.Visibility {
		return Denied("review request target changed")
	}
	issue, _, err := api.client.Issues.Get(ctx, up.Owner, up.Name, e.IssueNumber)
	if err != nil || issue.GetNumber() != e.IssueNumber || issue.IsPullRequest() {
		return errors.New("could not verify issue author for review request")
	}
	author := issue.GetUser()
	if author.GetID() <= 0 || !validPart(author.GetLogin()) || api.isBot(author) || author.GetType() == "Bot" {
		return nil
	}
	pr, err := api.openPR(ctx, up, int(number), t.Fork.ID, t.Branch)
	if err != nil {
		return err
	}
	if pr.GetDraft() || pr.GetBase().GetRef() != t.Base || pr.GetHead().GetSHA() != p.Commit {
		return nil
	}
	for _, reviewer := range pr.RequestedReviewers {
		if reviewer.GetID() == author.GetID() {
			return nil
		}
	}
	// Recovery can re-enter after a successful request, including after the
	// author already submitted a review and GitHub cleared the request.
	reviews, err := pages(func(o *gh.ListOptions) ([]*gh.PullRequestReview, *gh.Response, error) {
		return api.client.PullRequests.ListReviews(ctx, up.Owner, up.Name, int(number), o)
	})
	if err != nil {
		return err
	}
	for _, review := range reviews {
		if review.GetUser().GetID() == author.GetID() && review.GetCommitID() == p.Commit {
			switch strings.ToUpper(review.GetState()) {
			case "COMMENTED", "APPROVED", "CHANGES_REQUESTED":
				return nil
			}
		}
	}
	_, resp, err := api.client.PullRequests.RequestReviewers(ctx, up.Owner, up.Name, int(number), gh.ReviewersRequest{Reviewers: []string{author.GetLogin()}})
	if err != nil {
		if resp != nil {
			return fmt.Errorf("GitHub rejected review request (HTTP %d)", resp.StatusCode)
		}
		return errors.New("could not confirm GitHub review request")
	}
	return nil
}
