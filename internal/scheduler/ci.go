package scheduler

import (
	"context"
	"encoding/json"
	"time"

	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/store"
)

func (r router) ci(ctx context.Context, e github.Event, t store.Task) (decision, error) {
	w := e.WorkflowRun
	if w == nil || w.Trigger != "pull_request" || e.EventType == "workflow_run" && e.Action != "completed" {
		return decision{action: ignore}, nil
	}
	if w.HeadRepoID <= 0 || w.HeadBranch == "" || w.HeadSHA == "" {
		return decision{action: deferDelivery}, nil
	}
	if t.ID == "" || e.PRNumber != 0 && e.PRNumber != t.PRNumber {
		return decision{action: ignore}, nil
	}
	if t.PRNumber == 0 || t.LastPushedSHA == "" {
		return decision{action: deferDelivery}, nil
	}
	if w.HeadSHA != t.LastPushedSHA {
		pending, err := r.state.Publishing(ctx, t.ID)
		if pending || err != nil {
			return decision{action: deferDelivery}, err
		}
		return decision{action: ignore}, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	api, err := github.Connect(ctx, r.gateway, r.cfg)
	var report github.CIReport
	var failures []github.CIFailure
	target := github.CITarget{RepoID: t.RepoID, ForkID: t.ForkRepoID, PR: t.PRNumber, Branch: t.BranchName, Head: t.LastPushedSHA}
	if err == nil {
		report, err = api.RequiredChecks(ctx, target)
		if err == nil {
			failures, err = api.ActionableFailures(ctx, target, report)
		}
	}
	if err != nil {
		return decision{action: retryDelivery, routingJSON: routingProgress{Phase: "unverifiable", Reason: err.Error()}.encode()}, nil
	}
	data, _ := json.Marshal(report)
	return decision{action: ignore, ciState: report.State, routingJSON: string(data), failures: failures, baseRef: report.Base}, nil
}
