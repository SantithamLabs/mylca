// Package scheduler drains the durable webhook inbox under one owner.
package scheduler

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/connectors"
	"github.com/dkh/mylca/internal/store"
)

type Scheduler struct {
	state   *store.Store
	prepare func(context.Context, store.Delivery, store.Task) (decision, error)
	active  chan struct{} // A sweep and the wake loop share the same owner.
}

func New(state *store.Store, cfg config.Config) *Scheduler {
	return NewWithGateway(state, cfg, connectors.Gateway{})
}

// NewWithGateway uses the supplied Sprite gateway for all GitHub requests.
func NewWithGateway(state *store.Store, cfg config.Config, gateway connectors.Gateway) *Scheduler {
	if cfg.ReviewCoalesceWindow == 0 {
		cfg.ReviewCoalesceWindow = config.DefaultReviewCoalesceWindow
	}
	return &Scheduler{
		state:   state,
		prepare: router{state: state, cfg: cfg, gateway: gateway}.prepare,
		active:  make(chan struct{}, 1),
	}
}

// Run drains on startup and coalesced wakes. Limit automated readiness checks
// to a short window per wake. The next wake resumes from durable retry times.
func (s *Scheduler) Run(ctx context.Context, wake <-chan struct{}, logger *log.Logger) {
	const retryWindow = 15 * time.Second
	until := time.Now().Add(retryWindow)
	round := 0
	for ctx.Err() == nil {
		next, err := s.drain(ctx, round)
		if err != nil && ctx.Err() == nil {
			// A routing error can contain private GitHub response data.
			logger.Print("inbox drain failed, pending deliveries will retry on wake")
		}
		var retry <-chan time.Time
		if !next.IsZero() && !next.After(until) && time.Now().Before(until) {
			retry = time.After(time.Until(next))
		}
		select {
		case <-ctx.Done():
			return
		case _, ok := <-wake:
			if !ok {
				return
			}
			until = time.Now().Add(retryWindow)
			round = 0
		case <-retry:
			round++
		}
	}
}

// Drain runs one pass for the daily sweep, without waiting for future retries.
func (s *Scheduler) Drain(ctx context.Context) error {
	_, err := s.drain(ctx, 0)
	return err
}

// Timer passes only revisit assignments waiting for a fork. Failed and
// deliberately deferred rows get one attempt per external wake or sweep.
func (s *Scheduler) drain(ctx context.Context, round int) (time.Time, error) {
	select {
	case s.active <- struct{}{}:
		defer func() { <-s.active }()
	case <-ctx.Done():
		return time.Time{}, ctx.Err()
	}

	var cursor int64
	var next time.Time
	var failures []error
	for {
		d, err := s.state.NextPending(ctx, cursor)
		if errors.Is(err, sql.ErrNoRows) {
			return next, errors.Join(failures...)
		}
		if err != nil {
			failures = append(failures, err)
			if d.Sequence == 0 {
				return next, errors.Join(failures...)
			}
			cursor = d.Sequence
			continue
		}
		cursor = d.Sequence
		assignment := d.Event.EventType == "issues" && d.Event.Action == "assigned"
		if round > 0 && (!assignment || d.RetryAfter.IsZero()) {
			continue
		}

		retryAt := d.RetryAfter
		if !retryAt.After(time.Now()) {
			retryAt, err = s.route(ctx, d, time.Second<<min(round, 3))
			if err != nil {
				failures = append(failures, fmt.Errorf("route delivery %q: %w", d.Event.DeliveryID, err))
				continue
			}
		}
		if assignment && !retryAt.IsZero() && (next.IsZero() || retryAt.Before(next)) {
			next = retryAt
		}
	}
}

func (s *Scheduler) route(ctx context.Context, d store.Delivery, delay time.Duration) (time.Time, error) {
	task, err := s.state.RoutingTask(ctx, d.Event)
	if err != nil {
		return time.Time{}, err
	}
	// Intake already invalidated the matching PR. Never route the closure
	// against a replacement task, even if it now has the same PR number.
	plan := decision{action: ignore}
	if d.Event.EventType != "pull_request" || d.Event.Action != "closed" {
		plan, err = s.prepare(ctx, d, task)
		if err != nil || plan.action == deferDelivery {
			return time.Time{}, err
		}
	}

	now := time.Now()
	retryAt := plan.retryAt
	if plan.action == retryDelivery && retryAt.IsZero() {
		retryAt = now.Add(delay)
	}
	err = s.state.WithTx(ctx, func(tx *store.Tx) error {
		if err := tx.ClaimDelivery(ctx, d, task, now, retryAt, plan.routingJSON); err != nil {
			return err
		}
		if plan.action != enqueue && plan.action != queueFeedback {
			return nil
		}
		if plan.repoFullName != "" {
			d.Event.RepoFullName = plan.repoFullName
		}
		if plan.baseRef != "" {
			d.Event.BaseRef = plan.baseRef
		}
		d.Event.ForkRepoID = plan.forkRepoID
		var err error
		if task.ID == "" {
			task, err = tx.CreateTask(ctx, d.Event, plan.forkRepoID, plan.defaultModel, now)
		} else if task.RepoFullName != d.Event.RepoFullName {
			// ClaimDelivery already verified the task. Only a rename needs a refresh.
			task, err = tx.FindTask(ctx, d.Event, now)
		}
		if err != nil {
			return err
		}
		if plan.action == queueFeedback {
			return tx.QueueFeedback(ctx, task.ID, d.Event, now, plan.readyAfter)
		}
		_, _, err = tx.QueueTurn(ctx, task.ID, store.TurnRequest{Event: d.Event, Mode: plan.mode}, now)
		return err
	})
	if err == nil && plan.request != nil {
		return plan.request.send(ctx, s.state, d.Event.DeliveryID, delay)
	}
	return retryAt, err
}
