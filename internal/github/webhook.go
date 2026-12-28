// Package github handles GitHub webhook intake for the orchestrator.
package github

import (
	"encoding/json"
	"net/http"
	"regexp"
	"strings"

	"github.com/dkh/mylca/internal/config"
	gh "github.com/google/go-github/v94/github"
)

var modelCommand = regexp.MustCompile(`(^|[ \t\r\n])/model[ \t]+([^ \t\r\n]+)`)

// WebhookFilter authenticates and normalizes deliveries for one deployment.
type WebhookFilter struct {
	secret     []byte
	orgID      int64
	botLogin   string
	botMention *regexp.Regexp
}

// NewWebhookFilter builds a reusable filter from validated router configuration.
func NewWebhookFilter(cfg config.Config) *WebhookFilter {
	login := regexp.QuoteMeta(cfg.GitHubBotLogin)
	return &WebhookFilter{
		secret:     []byte(cfg.GitHubWebhookSecret),
		orgID:      cfg.GitHubOrgID,
		botLogin:   cfg.GitHubBotLogin,
		botMention: regexp.MustCompile(`(?i)(^|[^a-z0-9_@/\\-])@` + login + `($|[^a-z0-9_@/\[-])`),
	}
}

// Decision tells the intake handler whether to reject, ignore or store a delivery.
type Decision uint8

const (
	InvalidSignature Decision = iota
	InvalidPayload
	Ignored
	Accepted
)

// Event contains the signed payload fields needed for routing and live revalidation,
// along with the delivery ID and event type from the request headers.
type Event struct {
	DeliveryID   string `json:"delivery_id"`
	EventType    string `json:"event_type"`
	Action       string `json:"action"`
	RepoID       int64  `json:"repo_id"`
	RepoFullName string `json:"repo_full_name"`
	ForkRepoID   int64  `json:"fork_repo_id,omitempty"` // Set only after routing verifies the fork.
	Sender       *User  `json:"sender,omitempty"`

	IssueNumber       int          `json:"issue_number,omitempty"`
	PRNumber          int          `json:"pr_number,omitempty"`
	BaseRef           string       `json:"base_ref,omitempty"`
	Assignee          *User        `json:"assignee,omitempty"`
	RequestedReviewer *User        `json:"requested_reviewer,omitempty"`
	RequestedTeam     string       `json:"requested_team,omitempty"`
	PRAuthor          *User        `json:"pr_author,omitempty"`
	ReviewID          int64        `json:"review_id,omitempty"`
	ReviewState       string       `json:"review_state,omitempty"`
	ReviewCommentIDs  []int64      `json:"review_comment_ids,omitempty"` // Unique inline feedback merged into a coding turn.
	Comment           *Comment     `json:"comment,omitempty"`
	CIFailures        []CIFailure  `json:"ci_failures,omitempty"`
	WorkflowRun       *WorkflowRun `json:"workflow_run,omitempty"`
}

type User struct {
	Type  string `json:"type,omitempty"`
	ID    int64  `json:"id,omitempty"`
	Login string `json:"login,omitempty"`
}

type Comment struct {
	ID             int64  `json:"id"`
	Author         *User  `json:"author,omitempty"`
	ThreadRootID   int64  `json:"thread_root_id,omitempty"` // Set for inline replies.
	MentionsBot    bool   `json:"mentions_bot,omitempty"`
	RequestedModel string `json:"requested_model,omitempty"`
}

type WorkflowRun struct {
	ID         int64  `json:"id"`
	Trigger    string `json:"trigger,omitempty"`
	HeadRepoID int64  `json:"head_repo_id,omitempty"`
	HeadBranch string `json:"head_branch,omitempty"`
	HeadSHA    string `json:"head_sha,omitempty"`
}

// Normalize authenticates the exact JSON request body before parsing it.
// Only Accepted results contain an Event. Task eligibility is evaluated by the scheduler.
func (f *WebhookFilter) Normalize(headers http.Header, body []byte) (Event, Decision) {
	signatures := headers.Values(gh.SHA256SignatureHeader)
	if len(f.secret) == 0 || len(signatures) != 1 || !strings.HasPrefix(signatures[0], "sha256=") ||
		gh.ValidateSignature(signatures[0], body, f.secret) != nil {
		return Event{}, InvalidSignature
	}

	var envelope struct {
		Action       string `json:"action"`
		Organization struct {
			ID int64 `json:"id"`
		} `json:"organization"`
		Repo struct {
			ID       int64  `json:"id"`
			FullName string `json:"full_name"`
		} `json:"repository"`
		Sender *User `json:"sender"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return Event{}, InvalidPayload
	}
	if f.orgID <= 0 || envelope.Organization.ID != f.orgID {
		return Event{}, Ignored
	}

	eventType := headers.Get(gh.EventTypeHeader)
	if eventType == "" {
		return Event{}, InvalidPayload
	}
	switch eventType + "." + envelope.Action {
	case "pull_request.closed", "workflow_run.completed":
		// Closures and completed runs are relevant regardless of sender.
	case "issues.assigned", "pull_request.review_requested", "pull_request_review.submitted",
		"pull_request_review_comment.created", "issue_comment.created":
		if envelope.Sender != nil && strings.EqualFold(envelope.Sender.Login, f.botLogin) {
			return Event{}, Ignored
		}
	default:
		return Event{}, Ignored
	}

	deliveryID := headers.Get(gh.DeliveryIDHeader)
	if strings.TrimSpace(deliveryID) == "" || envelope.Repo.ID <= 0 || strings.TrimSpace(envelope.Repo.FullName) == "" {
		return Event{}, InvalidPayload
	}

	payload, err := gh.ParseWebHook(eventType, body)
	if err != nil {
		return Event{}, InvalidPayload
	}
	event := Event{
		DeliveryID:   deliveryID,
		EventType:    eventType,
		Action:       envelope.Action,
		RepoID:       envelope.Repo.ID,
		RepoFullName: envelope.Repo.FullName,
		Sender:       envelope.Sender,
	}
	if !f.normalizeDetails(&event, payload) {
		return Event{}, InvalidPayload
	}
	return event, Accepted
}

func (f *WebhookFilter) normalizeDetails(event *Event, payload any) bool {
	switch detail := payload.(type) {
	case *gh.IssuesEvent:
		event.IssueNumber = detail.GetIssue().GetNumber()
		event.Assignee = user(detail.GetAssignee())
		event.BaseRef = detail.GetRepo().GetDefaultBranch()
		return event.IssueNumber > 0
	case *gh.PullRequestEvent:
		pr := detail.GetPullRequest()
		event.PRNumber = pr.GetNumber()
		if event.PRNumber == 0 {
			event.PRNumber = detail.GetNumber()
		}
		if event.Action == "review_requested" {
			event.RequestedReviewer = user(detail.GetRequestedReviewer())
			event.RequestedTeam = detail.GetRequestedTeam().GetSlug()
			event.PRAuthor = user(pr.GetUser())
			event.BaseRef = pr.GetBase().GetRef()
		}
		return event.PRNumber > 0 && (detail.GetNumber() == 0 || detail.GetNumber() == event.PRNumber)
	case *gh.PullRequestReviewEvent:
		event.PRNumber = detail.GetPullRequest().GetNumber()
		event.ReviewID = detail.GetReview().GetID()
		event.ReviewState = strings.ToLower(detail.GetReview().GetState())
		return event.PRNumber > 0 && event.ReviewID > 0
	case *gh.PullRequestReviewCommentEvent:
		comment := detail.GetComment()
		event.PRNumber = detail.GetPullRequest().GetNumber()
		event.ReviewID = comment.GetPullRequestReviewID()
		event.Comment = &Comment{
			ID:           comment.GetID(),
			Author:       user(comment.GetUser()),
			ThreadRootID: comment.GetInReplyTo(),
			MentionsBot:  f.botMention.MatchString(comment.GetBody()),
		}
		return event.PRNumber > 0 && event.Comment.ID > 0
	case *gh.IssueCommentEvent:
		issue, comment := detail.GetIssue(), detail.GetComment()
		if issue.GetNumber() <= 0 || comment.GetID() <= 0 {
			return false
		}
		body := comment.GetBody()
		event.Comment = &Comment{
			ID:          comment.GetID(),
			Author:      user(comment.GetUser()),
			MentionsBot: f.botMention.MatchString(body),
		}
		if issue.IsPullRequest() {
			event.PRNumber = issue.GetNumber()
			if match := modelCommand.FindStringSubmatch(body); match != nil {
				event.Comment.RequestedModel = match[2]
			}
		} else {
			event.IssueNumber = issue.GetNumber()
		}
		return true
	case *gh.WorkflowRunEvent:
		run := detail.GetWorkflowRun()
		event.WorkflowRun = &WorkflowRun{
			ID:         run.GetID(),
			Trigger:    run.GetEvent(),
			HeadRepoID: run.GetHeadRepository().GetID(),
			HeadBranch: run.GetHeadBranch(),
			HeadSHA:    run.GetHeadSHA(),
		}
		return event.WorkflowRun.ID > 0
	default:
		return false
	}
}

func user(account *gh.User) *User {
	if account == nil {
		return nil
	}
	return &User{ID: account.GetID(), Login: account.GetLogin(), Type: account.GetType()}
}
