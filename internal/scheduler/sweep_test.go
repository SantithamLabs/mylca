//go:build integration

package scheduler

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"log"
	"net/http"
	"testing"
	"time"

	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/store"
)

func TestSweepCoordinatesWithWebhookOwner(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	h := newE2EHarness(t, time.Now())
	other, err := store.Open(ctx, h.dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	wake := make(chan struct{}, 1)
	started := make(chan struct{})
	unblock := make(chan struct{})
	done := make(chan struct{})
	webhook := New(h.store, config.Config{})
	webhook.prepare = func(ctx context.Context, d store.Delivery, _ store.Task) (decision, error) {
		if d.Event.DeliveryID == "first" {
			close(started)
			select {
			case <-unblock:
			case <-ctx.Done():
				return decision{}, ctx.Err()
			}
		}
		return decision{action: ignore}, nil
	}
	record := func(id string) {
		t.Helper()
		e := github.Event{DeliveryID: id, EventType: "issues", Action: "assigned", RepoID: 12, IssueNumber: 7}
		if _, err := h.store.RecordDelivery(ctx, e, h.Now()); err != nil {
			t.Fatal(err)
		}
	}
	record("first")
	go func() {
		defer close(done)
		webhook.Run(ctx, wake, log.New(io.Discard, "", 0))
	}()
	defer func() { cancel(); <-done }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("webhook pass never began")
	}
	record("overlapping")
	wake <- struct{}{}
	cron := New(other, config.Config{})
	wait, stop := context.WithTimeout(ctx, 75*time.Millisecond)
	defer stop()
	if err := cron.Drain(wait); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("sweep entered during the webhook pass: %v", err)
	}
	close(unblock)
	for range 2 {
		if err := cron.Drain(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if pending, err := other.NextPending(ctx, 0); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("overlapping delivery not drained: %+v, %v", pending, err)
	}
}

func TestSweepReleasesLeaseAndDoesNotPollBlockedQueue(t *testing.T) {
	h := newE2EHarness(t, time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC))
	ctx := t.Context()
	task := h.CreateIssueTask(12, 44, "org/current", "trunk", 7)
	turn := h.QueueCodeTurn(task, "blocked", h.Now())
	h.SetBilling(http.StatusServiceUnavailable, "")
	cron := h.NewScheduler(nil)
	for pass := 1; pass <= 2; pass++ {
		if err := cron.Drain(ctx); err != nil {
			t.Fatal(err)
		}
		ct, err := h.store.TurnWithTask(ctx, turn)
		if err != nil || ct.Turn.Status != "QUEUED" || h.billCalls != pass || h.leases.Active() != 0 || h.spritesFake.forkCount() != 0 {
			t.Fatalf("pass %d: turn=%s, billing calls=%d, leases=%d, forks=%v, err=%v", pass, ct.Turn.Status, h.billCalls, h.leases.Active(), h.spritesFake.forkCalls, err)
		}
	}
}
