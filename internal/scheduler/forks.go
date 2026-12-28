package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/store"
)

// Only non-secret, operator-facing state goes into inbox.routing_json.
type routingProgress struct {
	Destination string `json:"destination,omitempty"`
	Phase       string `json:"phase,omitempty"`
	Reason      string `json:"reason"`
}

func (p routingProgress) encode() string {
	data, _ := json.Marshal(p) // string fields only
	return string(data)
}

func (p routingProgress) failure(err error) decision {
	p.Reason = err.Error()
	var denied github.Denied
	if errors.As(err, &denied) {
		p.Phase = "blocked"
		return decision{action: ignore, routingJSON: p.encode()}
	}
	return decision{action: retryDelivery, routingJSON: p.encode()}
}

type forkRequest struct {
	api      *github.API
	up       github.Repository
	progress routingProgress
}

func (r router) assignment(ctx context.Context, api *github.API, up github.Repository, d store.Delivery,
	task store.Task, plan decision, p routingProgress) (decision, error) {
	destination := r.cfg.GitHubBotLogin + "/" + up.Name
	// Each assignment has its own eligibility checks. Once this
	// delivery knows GitHub accepted the request it can check readiness on
	// its own schedule, even if another issue is temporarily inaccessible.
	var sharedRetry time.Time
	if task.ID == "" && p.Phase != "accepted" {
		info, due, err := r.state.PendingFork(ctx, up.ID)
		if err != nil {
			return decision{}, err
		}
		if info != "" {
			if p.Destination == "" && due.After(time.Now()) {
				return decision{action: retryDelivery, routingJSON: info, retryAt: due}, nil
			}
			sharedRetry = due
			if err := json.Unmarshal([]byte(info), &p); err != nil {
				return decision{}, err
			}
		}
		if p.Destination == "" {
			p.Destination = destination
		}
	}

	id, err := api.VerifyFork(ctx, up, task.ForkRepoID, p.Destination)
	if errors.Is(err, github.ErrForkMissing) {
		if sharedRetry.After(time.Now()) {
			return decision{action: retryDelivery, routingJSON: p.encode(), retryAt: sharedRetry}, nil
		}
		switch p.Phase {
		case "accepted":
			return p.failure(err), nil // GitHub is still creating the fork.
		case "conflict":
			return p.failure(github.Denied("fork name conflict or creation rejected")), nil
		}
		// A lost response can only be retried after looking up the saved
		// destination. Do not silently change the destination after a rename.
		if !strings.EqualFold(destination, p.Destination) {
			return p.failure(github.Denied("fork destination changed during creation")), nil
		}
		p.Phase, p.Reason = "requesting", "fork creation requested"
		return decision{action: retryDelivery, routingJSON: p.encode(),
			request: &forkRequest{api: api, up: up, progress: p}}, nil
	}
	if err != nil {
		return p.failure(err), nil
	}
	if !d.RetryAfter.IsZero() {
		if err := api.VerifyAssignment(ctx, up, d.Event.IssueNumber); err != nil {
			return p.failure(err), nil
		}
	}
	plan.forkRepoID = id
	return plan, nil
}

// send runs only after the destination and retry time have committed. Even a
// crash immediately after the POST leaves enough information to recover.
func (f *forkRequest) send(ctx context.Context, state *store.Store, deliveryID string, delay time.Duration) (time.Time, error) {
	p := f.progress
	err := f.api.RequestFork(ctx, f.up)
	retry := time.Now().Add(delay)
	var denied github.Denied
	switch {
	case err == nil:
		p.Phase, p.Reason = "accepted", "waiting for GitHub fork readiness"
	case errors.Is(err, github.ErrForkConflict):
		p.Phase, p.Reason = "conflict", err.Error()
	case errors.As(err, &denied):
		p.Phase, p.Reason = "blocked", err.Error()
		retry = time.Time{}
	default:
		p.Phase, p.Reason = "ambiguous", err.Error()
	}
	return retry, state.RecordForkResult(ctx, deliveryID, f.progress.encode(), p.encode(), retry)
}
