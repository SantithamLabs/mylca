package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/connectors"
	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/store"
)

type action int

const (
	deferDelivery action = iota
	ignore
	retryDelivery
	enqueue
	queueFeedback
)

type decision struct {
	ciState      string
	action       action
	mode         string
	forkRepoID   int64
	defaultModel string
	repoFullName string
	baseRef      string
	routingJSON  string
	retryAt      time.Time
	readyAfter   time.Time
	request      *forkRequest
	failures     []github.CIFailure
}

type router struct {
	state   *store.Store
	cfg     config.Config
	gateway connectors.Gateway
}

func (r router) prepare(ctx context.Context, d store.Delivery, task store.Task) (decision, error) {
	event := d.Event
	var followup decision
	switch event.EventType {
	case "workflow_run", "ci":
		// A wake signal only: CI authorization comes from live required checks
		// on the tracked bot PR and its recorded publication, not the sender.
		return r.ci(ctx, event, task)
	case "issues":
		if event.Action != "assigned" || event.Assignee == nil || !strings.EqualFold(event.Assignee.Login, r.cfg.GitHubBotLogin) {
			return decision{action: ignore}, nil
		}
	case "pull_request":
		if event.Action != "review_requested" || event.RequestedReviewer == nil ||
			!strings.EqualFold(event.RequestedReviewer.Login, r.cfg.GitHubBotLogin) ||
			event.PRAuthor == nil || event.PRAuthor.Login == "" ||
			strings.EqualFold(event.PRAuthor.Login, r.cfg.GitHubBotLogin) || task.IsBotAuthoredPR {
			return decision{action: ignore}, nil
		}
	case "pull_request_review":
		if event.Action != "submitted" || task.ID == "" || !task.IsBotAuthoredPR || event.ReviewID <= 0 ||
			(event.ReviewState != "changes_requested" && event.ReviewState != "commented") {
			return decision{action: ignore}, nil
		}
		followup = r.feedback(d, task)
	case "issue_comment", "pull_request_review_comment":
		followup = r.routeComment(d, task)
		if followup.action == ignore {
			return followup, nil
		}
	default:
		return decision{action: deferDelivery}, nil
	}

	var progress routingProgress
	if d.RoutingJSON != "" {
		if err := json.Unmarshal([]byte(d.RoutingJSON), &progress); err != nil {
			return decision{}, err
		}
	}
	// Bound the entire check, including pagination. The scheduler owns the
	// only write phase and starts it after these calls return.
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	api, err := github.Connect(ctx, r.gateway, r.cfg)
	if err != nil {
		return progress.failure(err), nil
	}
	up, err := api.VerifyUpstream(ctx, event.RepoID)
	if err != nil {
		return progress.failure(err), nil
	}
	if err := api.VerifyOrgMember(ctx, up, event.Sender); err != nil {
		return progress.failure(err), nil
	}
	if followup.action != deferDelivery {
		return followup, nil
	}
	plan := decision{action: enqueue, repoFullName: up.FullName(), defaultModel: r.cfg.DefaultModel}
	if event.EventType == "pull_request" {
		if event.BaseRef == "" {
			return progress.failure(github.Denied("missing PR base ref")), nil
		}
		plan.mode = "REVIEW"
		return plan, nil
	}
	if err := api.VerifyAssignment(ctx, up, event.IssueNumber); err != nil {
		return progress.failure(err), nil
	}
	plan.mode, plan.baseRef = "CODE", up.DefaultBranch
	if task.ID != "" {
		if task.ForkRepoID <= 0 {
			return progress.failure(github.Denied("missing stored fork identity")), nil
		}
		plan.baseRef = task.BaseRef
	}
	if plan.baseRef == "" {
		return progress.failure(errors.New("missing upstream default branch")), nil
	}
	return r.assignment(ctx, api, up, d, task, plan, progress)
}

func (r router) feedback(d store.Delivery, task store.Task) decision {
	plan := decision{action: queueFeedback, forkRepoID: task.ForkRepoID}
	if d.Event.ReviewID > 0 {
		plan.readyAfter = d.ReceivedAt.Add(r.cfg.ReviewCoalesceWindow)
	}
	return plan
}

func (r router) routeComment(d store.Delivery, task store.Task) decision {
	event := d.Event
	if event.Action != "created" || event.PRNumber <= 0 || task.ID == "" || event.Comment == nil || event.Comment.ID <= 0 {
		return decision{action: ignore}
	}
	inline := event.EventType == "pull_request_review_comment"
	if inline && task.IsBotAuthoredPR {
		return r.feedback(d, task)
	}
	if !event.Comment.MentionsBot || (inline && event.Comment.ThreadRootID <= 0) {
		return decision{action: ignore}
	}
	if task.IsBotAuthoredPR {
		return decision{action: enqueue, mode: "CODE", forkRepoID: task.ForkRepoID}
	}
	return decision{action: enqueue, mode: "REPLY"}
}
