// Package scheduler drains the durable webhook inbox under one owner.
package scheduler

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/dkh/mylca/internal/billing"
	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/connectors"
	"github.com/dkh/mylca/internal/lease"
	"github.com/dkh/mylca/internal/sidecar"
	"github.com/dkh/mylca/internal/store"
)

// Options configures full scheduler admission, lease management, and callbacks.
type Options struct {
	Gateway        connectors.Gateway
	Billing        billing.Evaluator
	Provisioner    WorkerProvisioner
	DestroyWorker  func(context.Context, string) error
	Sidecar        *sidecar.Client
	Leases         *lease.Manager
	Now            func() time.Time
	OnAdmitted     func(ctx context.Context, claimed store.ClaimedTurn) error
	BillingBackoff []time.Duration
}

type Scheduler struct {
	state         *store.Store
	cfg           config.Config
	gateway       connectors.Gateway
	billing       billing.Evaluator
	provisioner   WorkerProvisioner
	destroyWorker func(context.Context, string) error
	sidecar       *sidecar.Client
	leases        *lease.Manager
	now           func() time.Time

	onAdmitted        func(ctx context.Context, claimed store.ClaimedTurn) error
	onCompletedResult func(ctx context.Context, turnID, spriteName string, res sidecar.TurnResult) error
	onAlreadyAcked    func(ctx context.Context, turnID, spriteName string) error
	billingBackoff    []time.Duration
	admitEnabled      bool

	prepare func(context.Context, store.Delivery, store.Task) (decision, error)
	active  chan struct{} // A sweep and the wake loop share the same owner.

	wakeMu          sync.Mutex
	internalWake    chan struct{}
	notifyMu        sync.Mutex
	pendingNotifies map[string]struct{}
	billingFailures int
	billingRetryAt  time.Time
}

func New(state *store.Store, cfg config.Config) *Scheduler {
	return NewWithGateway(state, cfg, connectors.Gateway{})
}

// NewWithGateway uses the supplied Sprite gateway for all GitHub requests.
func NewWithGateway(state *store.Store, cfg config.Config, gateway connectors.Gateway) *Scheduler {
	return newScheduler(state, cfg, Options{Gateway: gateway}, false)
}

// NewWithOptions creates a scheduler with admission checks, lease management,
// and optional dispatch/recovery hooks enabled.
func NewWithOptions(state *store.Store, cfg config.Config, opts Options) *Scheduler {
	return newScheduler(state, cfg, opts, true)
}

func newScheduler(state *store.Store, cfg config.Config, opts Options, admitEnabled bool) *Scheduler {
	if cfg.ReviewCoalesceWindow == 0 {
		cfg.ReviewCoalesceWindow = config.DefaultReviewCoalesceWindow
	}
	if cfg.MaxConcurrentWorkers == 0 {
		cfg.MaxConcurrentWorkers = store.DefaultMaxConcurrentWorkers
	}
	if cfg.MaxCIFixAttempts <= 0 {
		cfg.MaxCIFixAttempts = 3
	}
	if cfg.TurnTimeout == 0 {
		cfg.TurnTimeout = 20 * time.Minute
	}
	if cfg.InactiveWorkerTTL <= 0 {
		cfg.InactiveWorkerTTL = config.DefaultInactiveWorkerTTL
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	backoff := opts.BillingBackoff
	if len(backoff) == 0 {
		backoff = defaultBillingBackoff
	}
	s := &Scheduler{
		state:          state,
		cfg:            cfg,
		gateway:        opts.Gateway,
		billing:        opts.Billing,
		provisioner:    opts.Provisioner,
		destroyWorker:  opts.DestroyWorker,
		sidecar:        opts.Sidecar,
		leases:         opts.Leases,
		now:            now,
		onAdmitted:     opts.OnAdmitted,
		billingBackoff: backoff,
		admitEnabled:   admitEnabled,
		prepare:        router{state: state, cfg: cfg, gateway: opts.Gateway}.prepare,
		active:         make(chan struct{}, 1),
		internalWake:   make(chan struct{}, 1),
	}
	s.onCompletedResult = func(ctx context.Context, turnID, spriteName string, res sidecar.TurnResult) error {
		_, err := s.commitAndAckResultLocked(ctx, turnID, spriteName, res)
		return err
	}
	s.onAlreadyAcked = func(ctx context.Context, turnID, spriteName string) error {
		_, err := s.handleAlreadyAcknowledgedLocked(ctx, turnID, spriteName)
		return err
	}
	return s
}

// Wake signals the running scheduler loop to reconsider pending work.
func (s *Scheduler) Wake() {
	select {
	case s.internalWake <- struct{}{}:
	default:
	}
}

// NotifySlotReleased signals the scheduler that Worker capacity may have freed.
func (s *Scheduler) NotifySlotReleased() {
	s.Wake()
}

// Run drains on startup and coalesced wakes. Limit automated readiness checks
// and billing error retries to a short window per wake so the router sleeps
// when work remains blocked.
func (s *Scheduler) Run(ctx context.Context, wake <-chan struct{}, logger *log.Logger) {
	const retryWindow = 15 * time.Second
	until := s.now().Add(retryWindow)
	round := 0
	for ctx.Err() == nil {
		next, err := s.drain(ctx, round, false)
		if err != nil && ctx.Err() == nil {
			// A routing error can contain private GitHub response data.
			logger.Print("inbox drain failed, pending deliveries will retry on wake")
		}
		var retry <-chan time.Time
		now := s.now()
		if !next.IsZero() && !next.After(until) && now.Before(until) {
			wait := next.Sub(now)
			if wait < 0 {
				wait = 0
			}
			retry = time.After(wait)
		}
		select {
		case <-ctx.Done():
			return
		case _, ok := <-wake:
			if !ok {
				return
			}
			until = s.now().Add(retryWindow)
			round = 0
		case <-s.internalWake:
			until = s.now().Add(retryWindow)
			round = 0
		case <-retry:
			round++
		}
	}
}

// Drain runs one pass for the daily sweep, without waiting for future retries.
func (s *Scheduler) Drain(ctx context.Context) error {
	_, err := s.drain(ctx, 0, true)
	return err
}

func (s *Scheduler) acquireOwner(ctx context.Context) (func(), error) {
	select {
	case s.active <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	unlock, err := s.state.LockScheduler(ctx)
	if err != nil {
		<-s.active
		return nil, err
	}
	var handle *lease.Handle
	if s.leases != nil {
		handle, _ = s.leases.Acquire(ctx)
	}
	return func() {
		defer func() { <-s.active }()
		defer unlock()
		if handle != nil {
			releaseCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = handle.Release(releaseCtx)
		}
	}, nil
}

// Timer passes only revisit assignments waiting for a fork and due admission retries.
// Failed and deliberately deferred rows get one attempt per external wake or sweep.
func (s *Scheduler) drain(ctx context.Context, round int, sweep bool) (time.Time, error) {
	release, err := s.acquireOwner(ctx)
	if err != nil {
		return time.Time{}, err
	}
	defer release()

	var failures []error
	end := int64(-1)
	if sweep {
		if err := s.state.ScheduleCI(ctx, s.now()); err != nil {
			failures = append(failures, err)
		}
		end, err = s.state.PendingInboxEnd(ctx)
		if err != nil {
			failures = append(failures, err)
			end = 0
		}
	}
	next, err := s.drainInboxLocked(ctx, round, 0, end)
	if err != nil {
		failures = append(failures, err)
	}

	if s.admitEnabled {
		for _, turnID := range s.takePendingNotifies() {
			if _, err := s.reconcileTurnResultLocked(ctx, turnID); err != nil {
				failures = append(failures, err)
			}
		}
		if err := s.recoverLocked(ctx); err != nil {
			failures = append(failures, err)
		}
	}
	if sweep {
		// Recovery records new push reconciliations durably. Visit newly
		// appended entries without repeating earlier inbox work.
		if ciEnd, err := s.state.PendingInboxEnd(ctx); err != nil {
			failures = append(failures, err)
		} else if _, err := s.drainInboxLocked(ctx, 0, end, ciEnd); err != nil {
			failures = append(failures, err)
		}
	}
	if s.admitEnabled {
		if err := s.reconcileWorkersLocked(ctx, sweep); err != nil {
			failures = append(failures, err)
		}
		admitNext, err := s.admitLocked(ctx, sweep)
		if err != nil {
			failures = append(failures, err)
		}
		next = earliestTime(next, admitNext)
	}
	return next, errors.Join(failures...)
}

// An end of -1 drains until idle; a sweep uses a finite inbox snapshot.
func (s *Scheduler) drainInboxLocked(ctx context.Context, round int, cursor, end int64) (time.Time, error) {
	var next time.Time
	var failures []error
	for end < 0 || cursor < end {
		d, err := s.state.NextPending(ctx, cursor)
		if errors.Is(err, sql.ErrNoRows) || end >= 0 && d.Sequence > end {
			break
		}
		if err != nil {
			failures = append(failures, err)
			if d.Sequence == 0 {
				break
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
		if !retryAt.After(s.now()) {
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

	return next, errors.Join(failures...)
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

	now := s.now()
	retryAt := plan.retryAt
	if plan.action == retryDelivery && retryAt.IsZero() {
		retryAt = now.Add(delay)
	}
	err = s.state.WithTx(ctx, func(tx *store.Tx) error {
		if err := tx.ClaimDelivery(ctx, d, task, now, retryAt, plan.routingJSON); err != nil {
			return err
		}
		if plan.ciState == "satisfied" {
			return tx.ResetCI(ctx, task.ID, now)
		}
		if plan.ciState != "" {
			if err := tx.AdvanceCI(ctx, task.ID); err != nil {
				return err
			}
		}
		if len(plan.failures) > 0 {
			d.Event.CIFailures = plan.failures
			d.Event.BaseRef = plan.baseRef
			return tx.QueueRepair(ctx, task, d.Event, s.cfg.MaxCIFixAttempts, now)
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
