//go:build integration

package scheduler

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"log"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dkh/mylca/internal/billing"
	"github.com/dkh/mylca/internal/connectors"
	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/lease"
	"github.com/dkh/mylca/internal/store"
	"github.com/dkh/mylca/internal/testgithub"
	_ "modernc.org/sqlite"
)

type fakeLeaseRunner struct {
	mu       sync.Mutex
	commands [][]string
}

func (f *fakeLeaseRunner) Run(_ context.Context, name string, args ...string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	cmd := append([]string{name}, args...)
	f.commands = append(f.commands, cmd)
	return nil
}

func (f *fakeLeaseRunner) snapshot() [][]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([][]string, len(f.commands))
	copy(out, f.commands)
	return out
}

type dynamicBilling struct {
	mu        sync.Mutex
	org       string
	threshold int64
	now       func() time.Time
	body      string
	err       error
	calls     int
}

func (b *dynamicBilling) Check(ctx context.Context) billing.Decision {
	b.mu.Lock()
	org := b.org
	threshold := b.threshold
	now := b.now
	body := b.body
	err := b.err
	b.calls++
	b.mu.Unlock()

	adapter := billing.New(billing.Options{
		Organization:   org,
		ThresholdCents: threshold,
		Now:            now,
		Source: billing.SourceFunc(func(context.Context) ([]byte, error) {
			if err != nil {
				return nil, err
			}
			return []byte(body), nil
		}),
	})
	return adapter.Check(ctx)
}

func (b *dynamicBilling) callCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.calls
}

func TestAdmissionDefersBlockedTurnsAndResumesAfterRolloverAndThresholdChange(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "state.db")
	st, err := store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })

	gh := testgithub.New(t)
	now := time.Date(2026, time.December, 31, 23, 59, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	bill := &dynamicBilling{
		org:       "my-org",
		threshold: 1800,
		now:       nowFn,
		body:      `{"organization":"my-org","period":{"start":"2026-12-01T00:00:00Z","end":"2027-01-01T00:00:00Z","usage_cents":1800}}`,
	}

	leaseRunner := &fakeLeaseRunner{}
	leases, err := lease.New(lease.Options{
		TTL:        10 * time.Minute,
		RenewEvery: 3 * time.Minute,
		Runner:     leaseRunner,
	})
	if err != nil {
		t.Fatal(err)
	}

	var admitted []string
	sched := NewWithOptions(st, gh.Config, Options{
		Gateway: connectors.Gateway{Transport: gh},
		Billing: bill,
		Leases:  leases,
		Now:     nowFn,
		OnAdmitted: func(_ context.Context, ct store.ClaimedTurn) error {
			admitted = append(admitted, ct.Turn.ID)
			return nil
		},
	})

	// Queue two coding turns on separate tasks (repo 12 issue 1 and issue 2).
	var task1, task2 store.Task
	var turn1, turn2 string
	if err := st.WithTx(ctx, func(tx *store.Tx) error {
		var err error
		task1, err = tx.CreateTask(ctx, github.Event{
			DeliveryID: "d1", EventType: "issues", Action: "assigned",
			RepoID: 12, RepoFullName: "org/current", IssueNumber: 1, BaseRef: "trunk",
		}, 44, "configured", now)
		if err != nil {
			return err
		}
		turn1, _, err = tx.QueueTurn(ctx, task1.ID, store.TurnRequest{
			Event: github.Event{
				DeliveryID: "d1", EventType: "issues", Action: "assigned",
				RepoID: 12, RepoFullName: "org/current", IssueNumber: 1, BaseRef: "trunk", ForkRepoID: 44,
			},
			Mode:     "CODE",
			DedupKey: "ci:abc123",
		}, now)
		if err != nil {
			return err
		}
		task2, err = tx.CreateTask(ctx, github.Event{
			DeliveryID: "d2", EventType: "issues", Action: "assigned",
			RepoID: 12, RepoFullName: "org/current", IssueNumber: 2, BaseRef: "trunk",
		}, 44, "configured", now.Add(time.Second))
		if err != nil {
			return err
		}
		turn2, _, err = tx.QueueTurn(ctx, task2.ID, store.TurnRequest{
			Event: github.Event{
				DeliveryID: "d2", EventType: "issues", Action: "assigned",
				RepoID: 12, RepoFullName: "org/current", IssueNumber: 2, BaseRef: "trunk", ForkRepoID: 44,
			},
			Mode:       "CODE",
			DedupKey:   "d2",
			ReadyAfter: now,
		}, now.Add(time.Second))
		return err
	}); err != nil {
		t.Fatal(err)
	}

	// Pass 1: At 1800 cents budget threshold, both turns stay QUEUED in order without lease held.
	if err := sched.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if len(admitted) != 0 {
		t.Fatalf("admitted during budget pause = %v, want none", admitted)
	}
	if leases.Active() != 0 {
		t.Fatalf("idle lease still held after blocked pass: active=%d", leases.Active())
	}

	// Verify operator inspection: deferral reason & last billing observation recorded, no deadline started, no CI attempt spent.
	def1, err := st.TurnDeferral(ctx, turn1)
	if err != nil || def1.Reason != billing.ReasonBudgetReached {
		t.Fatalf("turn1 deferral = %+v, %v", def1, err)
	}
	def2, err := st.TurnDeferral(ctx, turn2)
	if err != nil || def2.Reason != billing.ReasonBudgetReached {
		t.Fatalf("turn2 deferral = %+v, %v", def2, err)
	}
	obsRaw, _, err := st.SchedulerObservation(ctx, BillingObservationKey)
	if err != nil {
		t.Fatalf("billing observation missing: %v", err)
	}
	var savedBill billing.Decision
	if err := json.Unmarshal([]byte(obsRaw), &savedBill); err != nil || savedBill.Reason != billing.ReasonBudgetReached {
		t.Fatalf("saved billing observation = %q, %v", obsRaw, err)
	}
	// Verify turns remain QUEUED with NULL deadline_at and zero occupancy.
	if occ, err := st.OccupiedSlots(ctx); err != nil || occ != 0 {
		t.Fatalf("occupancy during pause = %d, %v, want 0", occ, err)
	}
	ready, err := st.ReadyTurns(ctx, now)
	if err != nil || len(ready) != 2 || ready[0].Turn.ID != turn1 || ready[1].Turn.ID != turn2 {
		t.Fatalf("blocked queue order changed: %+v, %v", ready, err)
	}
	if !ready[0].Turn.DeadlineAt.IsZero() || !ready[0].Turn.DispatchedAt.IsZero() {
		t.Fatalf("blocked turn started deadline or dispatch: %+v", ready[0].Turn)
	}

	// Pass 2: Threshold override raises budget to 2500 -> turn1 and turn2 are admitted in original order!
	bill.mu.Lock()
	bill.threshold = 2500
	bill.mu.Unlock()

	if err := sched.Admit(ctx); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(admitted, []string{turn1, turn2}) {
		t.Fatalf("admitted after threshold raise = %v, want [%s %s]", admitted, turn1, turn2)
	}
	if leases.Active() != 0 {
		t.Fatalf("lease not released after admission pass: active=%d", leases.Active())
	}

	// Queue a third turn and drop budget back to 1800, then test period rollover.
	var task3 store.Task
	var turn3 string
	if err := st.WithTx(ctx, func(tx *store.Tx) error {
		var err error
		task3, err = tx.CreateTask(ctx, github.Event{
			DeliveryID: "d3", EventType: "issues", Action: "assigned",
			RepoID: 12, RepoFullName: "org/current", IssueNumber: 3, BaseRef: "trunk",
		}, 44, "configured", now.Add(2*time.Second))
		if err != nil {
			return err
		}
		turn3, _, err = tx.QueueTurn(ctx, task3.ID, store.TurnRequest{
			Event: github.Event{
				DeliveryID: "d3", EventType: "issues", Action: "assigned",
				RepoID: 12, RepoFullName: "org/current", IssueNumber: 3, BaseRef: "trunk", ForkRepoID: 44,
			},
			Mode: "CODE", DedupKey: "d3", ReadyAfter: now,
		}, now.Add(2*time.Second))
		return err
	}); err != nil {
		t.Fatal(err)
	}

	// While both slots are full, task3 is deferred due to concurrency_full (and billing is not even hit).
	callsBefore := bill.callCount()
	if err := sched.Admit(ctx); err != nil {
		t.Fatal(err)
	}
	if bill.callCount() != callsBefore {
		t.Fatalf("billing queried while concurrency full: before=%d after=%d", callsBefore, bill.callCount())
	}
	def3, err := st.TurnDeferral(ctx, turn3)
	if err != nil || def3.Reason != DeferralConcurrencyFull {
		t.Fatalf("turn3 deferral = %+v, %v, want concurrency_full", def3, err)
	}

	// Finish turn1 & turn2 (admitted work completes even during pause) and lower budget to 1800.
	bill.mu.Lock()
	bill.threshold = 1800
	bill.mu.Unlock()
	if err := st.WithWriteTx(ctx, func(tx *store.Tx) error {
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// Mark turn1 completed via SQLite store query (simulating result commit during pause).
	completeTurnForTest(t, path, turn1, now)
	if err := sched.Admit(ctx); err != nil {
		t.Fatal(err)
	}
	if len(admitted) != 2 {
		t.Fatalf("turn3 admitted while paused at 1800 cents: %v", admitted)
	}

	// Advance past period rollover with fresh January usage = 0 cents -> turn3 admitted!
	now = time.Date(2027, time.January, 1, 0, 1, 0, 0, time.UTC)
	bill.mu.Lock()
	bill.body = `{"organization":"my-org","period":{"start":"2027-01-01T00:00:00Z","end":"2027-02-01T00:00:00Z","usage_cents":0}}`
	bill.mu.Unlock()

	if err := sched.Admit(ctx); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(admitted, []string{turn1, turn2, turn3}) {
		t.Fatalf("admitted after rollover = %v, want turn3 admitted", admitted)
	}
}

func TestAdmissionGitHubVerificationAndBoundedBillingBackoff(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "state.db")
	st, err := store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })

	gh := testgithub.New(t)
	now := time.Date(2026, time.December, 15, 10, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	bill := &dynamicBilling{
		org:       "my-org",
		threshold: 1800,
		now:       nowFn,
		err:       errors.New("billing outage"),
	}

	var admitted atomic.Int32
	sched := NewWithOptions(st, gh.Config, Options{
		Gateway:        connectors.Gateway{Transport: gh},
		Billing:        bill,
		Now:            nowFn,
		BillingBackoff: []time.Duration{2 * time.Second, 4 * time.Second},
		OnAdmitted: func(context.Context, store.ClaimedTurn) error {
			admitted.Add(1)
			return nil
		},
	})

	var task store.Task
	var turnID string
	if err := st.WithTx(ctx, func(tx *store.Tx) error {
		var err error
		task, err = tx.CreateTask(ctx, github.Event{
			DeliveryID: "d1", EventType: "issues", Action: "assigned",
			RepoID: 12, RepoFullName: "org/current", IssueNumber: 1, BaseRef: "trunk",
		}, 44, "configured", now)
		if err != nil {
			return err
		}
		turnID, _, err = tx.QueueTurn(ctx, task.ID, store.TurnRequest{
			Event: github.Event{
				DeliveryID: "d1", EventType: "issues", Action: "assigned",
				RepoID: 12, RepoFullName: "org/current", IssueNumber: 1, BaseRef: "trunk", ForkRepoID: 44,
			},
			Mode: "CODE", DedupKey: "d1",
		}, now)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	// Revoke fork visibility (stored fork ID 44 becomes public while upstream is private) -> github_fork_denied before billing!
	gh.SetRoute("repositories/44", `{"id":44,"name":"current","owner":{"id":99,"login":"helper"},"parent":{"id":12},"visibility":"public","permissions":{"push":true},"default_branch":"trunk"}`)
	if err := sched.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if bill.callCount() != 0 {
		t.Fatalf("billing called despite failed GitHub fork check: calls=%d", bill.callCount())
	}
	def, err := st.TurnDeferral(ctx, turnID)
	if err != nil || def.Reason != DeferralGitHubForkDenied {
		t.Fatalf("deferral = %+v, %v, want %q", def, err, DeferralGitHubForkDenied)
	}

	// Restore fork visibility; now billing outage triggers bounded backoff (2s then 4s).
	gh.SetRoute("repositories/44", testgithub.Fork)
	next1, err := sched.drain(ctx, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	if !next1.Equal(now.Add(2 * time.Second)) {
		t.Fatalf("first billing backoff = %v, want %v", next1, now.Add(2*time.Second))
	}
	def, err = st.TurnDeferral(ctx, turnID)
	if err != nil || def.Reason != billing.ReasonBillingUnavailable {
		t.Fatalf("deferral = %+v, %v, want billing_unavailable", def, err)
	}

	// Calling drain before backoff expires does not hammer billing.
	callsAtBackoff := bill.callCount()
	now = now.Add(time.Second)
	next2, err := sched.drain(ctx, 1, false)
	if err != nil {
		t.Fatal(err)
	}
	if bill.callCount() != callsAtBackoff || !next2.Equal(next1) {
		t.Fatalf("billing called before backoff expired: calls=%d next=%v", bill.callCount(), next2)
	}

	// Advance past first backoff: second error doubles backoff to 4s.
	now = next1
	next3, err := sched.drain(ctx, 2, false)
	if err != nil {
		t.Fatal(err)
	}
	if !next3.Equal(now.Add(4 * time.Second)) {
		t.Fatalf("second billing backoff = %v, want %v", next3, now.Add(4*time.Second))
	}

	// Restore billing and run daily sweep (Drain bypasses backoff) -> admitted!
	bill.mu.Lock()
	bill.err = nil
	bill.body = `{"organization":"my-org","period":{"start":"2026-12-01T00:00:00Z","end":"2027-01-01T00:00:00Z","usage_cents":100}}`
	bill.mu.Unlock()
	if err := sched.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if admitted.Load() != 1 {
		t.Fatalf("admitted = %d, want 1", admitted.Load())
	}
	if !slices.Contains(gh.Calls, "repositories/44") {
		t.Fatalf("expected stored fork lookup repositories/44, got %v", gh.Calls)
	}
}

func completeTurnForTest(t *testing.T, dbPath, turnID string, now time.Time) {
	t.Helper()
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.ExecContext(t.Context(),
		`UPDATE turns SET status = 'COMPLETED', finished_at = ? WHERE id = ?`,
		now.UTC().Format("2006-01-02T15:04:05.000000000Z"), turnID); err != nil {
		t.Fatal(err)
	}
}

func TestAdmissionResumesOnSlotReleaseWake(t *testing.T) {
	ctx := t.Context()

	path := filepath.Join(t.TempDir(), "state.db")
	st, err := store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })

	gh := testgithub.New(t)
	gh.Config.MaxConcurrentWorkers = 1
	now := time.Date(2026, time.December, 15, 10, 0, 0, 0, time.UTC)

	bill := &dynamicBilling{
		org:       "my-org",
		threshold: 1800,
		now:       func() time.Time { return now },
		body:      `{"organization":"my-org","period":{"start":"2026-12-01T00:00:00Z","end":"2027-01-01T00:00:00Z","usage_cents":100}}`,
	}

	admittedCh := make(chan string, 4)
	sched := NewWithOptions(st, gh.Config, Options{
		Gateway: connectors.Gateway{Transport: gh},
		Billing: bill,
		Now:     func() time.Time { return now },
		OnAdmitted: func(_ context.Context, ct store.ClaimedTurn) error {
			admittedCh <- ct.Turn.ID
			return nil
		},
	})

	var turn1, turn2 string
	if err := st.WithTx(ctx, func(tx *store.Tx) error {
		t1, err := tx.CreateTask(ctx, github.Event{
			DeliveryID: "d1", EventType: "issues", Action: "assigned",
			RepoID: 12, RepoFullName: "org/current", IssueNumber: 1, BaseRef: "trunk",
		}, 44, "configured", now)
		if err != nil {
			return err
		}
		turn1, _, err = tx.QueueTurn(ctx, t1.ID, store.TurnRequest{
			Event: github.Event{
				DeliveryID: "d1", EventType: "issues", Action: "assigned",
				RepoID: 12, RepoFullName: "org/current", IssueNumber: 1, BaseRef: "trunk", ForkRepoID: 44,
			},
			Mode: "CODE", DedupKey: "d1",
		}, now)
		if err != nil {
			return err
		}
		t2, err := tx.CreateTask(ctx, github.Event{
			DeliveryID: "d2", EventType: "issues", Action: "assigned",
			RepoID: 12, RepoFullName: "org/current", IssueNumber: 2, BaseRef: "trunk",
		}, 44, "configured", now.Add(time.Second))
		if err != nil {
			return err
		}
		turn2, _, err = tx.QueueTurn(ctx, t2.ID, store.TurnRequest{
			Event: github.Event{
				DeliveryID: "d2", EventType: "issues", Action: "assigned",
				RepoID: 12, RepoFullName: "org/current", IssueNumber: 2, BaseRef: "trunk", ForkRepoID: 44,
			},
			Mode: "CODE", DedupKey: "d2", ReadyAfter: now,
		}, now.Add(time.Second))
		return err
	}); err != nil {
		t.Fatal(err)
	}

	wake := make(chan struct{}, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		sched.Run(ctx, wake, log.New(io.Discard, "", 0))
	}()
	t.Cleanup(func() { <-done })

	select {
	case id := <-admittedCh:
		if id != turn1 {
			t.Fatalf("first admitted = %q, want %q", id, turn1)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for turn1 admission")
	}

	func() {
		// The first admission callback runs inside the drain. Wait for it to
		// finish recording the capacity deferral before writing to the DB.
		waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		release, err := sched.acquireOwner(waitCtx)
		if err != nil {
			t.Fatalf("wait for initial drain: %v", err)
		}
		defer release()
		deferral, err := st.TurnDeferral(waitCtx, turn2)
		if err != nil || deferral.Reason != DeferralConcurrencyFull {
			t.Fatalf("second turn deferral = %q, want %q (err: %v)", deferral.Reason, DeferralConcurrencyFull, err)
		}
		completeTurnForTest(t, path, turn1, now.Add(2*time.Second))
	}()
	sched.NotifySlotReleased()

	select {
	case id := <-admittedCh:
		if id != turn2 {
			t.Fatalf("second admitted = %q, want %q", id, turn2)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for turn2 admission on slot release")
	}
}
