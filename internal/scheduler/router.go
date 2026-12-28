package scheduler

import (
	"context"
	"strings"

	"github.com/dkh/mylca/internal/store"
)

type action int

const (
	deferDelivery action = iota
	ignore
	waitForFork
	enqueue
)

// A decision contains data only. All GitHub reads and fork requests belong
// in prepare, before the scheduler takes the SQLite write lock.
type decision struct {
	action       action
	mode         string
	forkRepoID   int64
	defaultModel string
	routingJSON  string
}

type router struct {
	botLogin string
}

func (r router) prepare(ctx context.Context, d store.Delivery, task store.Task) (decision, error) {
	event := d.Event
	switch event.EventType {
	case "issues":
		if event.Assignee == nil || !strings.EqualFold(event.Assignee.Login, r.botLogin) {
			return decision{action: ignore}, nil
		}
	case "pull_request":
		if event.RequestedReviewer == nil || !strings.EqualFold(event.RequestedReviewer.Login, r.botLogin) ||
			(event.PRAuthor != nil && strings.EqualFold(event.PRAuthor.Login, r.botLogin)) {
			return decision{action: ignore}, nil
		}
	case "issue_comment":
		if event.PRNumber == 0 || event.Comment == nil || !event.Comment.MentionsBot || task.ID == "" {
			return decision{action: ignore}, nil
		}
		if task.IsBotAuthoredPR {
			return decision{action: enqueue, mode: "CODE"}, nil
		}
		return decision{action: enqueue, mode: "REPLY"}, nil
	}
	// Preserve work that requires the eligibility and fork handlers (E02-03),
	// review feedback routing (E02-04/05) or CI reconciliation (E08).
	return decision{action: deferDelivery}, nil
}
