//go:build integration

package scheduler

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/sidecar"
	"github.com/dkh/mylca/internal/store"
)

func TestCleanupRetriesAfterUncertainDeletionAndRestart(t *testing.T) {
	ctx := t.Context()
	h := newE2EHarness(t, time.Now())
	task := h.CreateIssueTask(12, 44, "org/repo", "main", 7)
	if err := h.store.WithTx(ctx, func(tx *store.Tx) error {
		return tx.LinkPR(ctx, task.ID, 17, h.Now())
	}); err != nil {
		t.Fatal(err)
	}
	res, err := h.store.ReserveWorker(ctx, task.ID, h.Now())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.RecordDelivery(ctx, github.Event{DeliveryID: "close", EventType: "pull_request", Action: "closed", RepoID: 12, PRNumber: 17}, h.Now()); err != nil {
		t.Fatal(err)
	}
	lost := errors.New("destroy response lost")
	var targets []string
	inventory := map[string]bool{res.SpriteName: true, "wk-12-7-g2": true}
	newOwner := func() *Scheduler {
		return NewWithOptions(h.store, config.Config{}, Options{Now: h.Now, DestroyWorker: func(_ context.Context, name string) error {
			targets = append(targets, name)
			if inventory[name] {
				delete(inventory, name)
				return lost
			}
			return nil // Confirmed absent.
		}})
	}
	if err := newOwner().Recover(ctx); !errors.Is(err, lost) {
		t.Fatalf("recover after lost response: %v", err)
	}
	if got, err := h.store.TaskByID(ctx, task.ID); err != nil || got.SpriteName != res.SpriteName {
		t.Fatalf("uncertain deletion cleared identity: %+v, %v", got, err)
	}
	h.RestartStore()
	defer h.store.Close()
	owner := newOwner()
	for range 2 {
		if err := owner.Recover(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := h.store.TaskByID(ctx, task.ID); err != nil || got.SpriteName != "" || got.Generation != res.Generation {
		t.Fatalf("confirmed deletion did not clear only the name: %+v, %v", got, err)
	}
	if !slices.Equal(targets, []string{res.SpriteName, res.SpriteName}) || !inventory["wk-12-7-g2"] {
		t.Fatalf("unexpected deletion targets: %v", targets)
	}
}

func TestTerminalCleanupWaitsForLateResultOrDeadline(t *testing.T) {
	for _, complete := range []bool{true, false} {
		name := "late-push"
		if !complete {
			name = "no-result-at-deadline"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			h := newE2EHarness(t, time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC))
			h.destroyWorker = h.spritesFake.destroy
			owner := h.NewScheduler(nil)
			task := h.CreateIssueTask(12, 44, "org/current", "trunk", 7)
			if err := h.store.WithTx(ctx, func(tx *store.Tx) error {
				return tx.LinkPR(ctx, task.ID, 17, h.Now())
			}); err != nil {
				t.Fatal(err)
			}
			running := h.QueueCodeTurn(task, "running", h.Now())
			queued := h.QueueCodeTurn(task, "queued", h.Now())
			if err := owner.Drain(ctx); err != nil {
				t.Fatal(err)
			}
			h.SetBilling(http.StatusServiceUnavailable, "")
			closeEvent := github.Event{DeliveryID: "close", EventType: "pull_request", Action: "closed", RepoID: 12, PRNumber: 17}
			for _, wantNew := range []bool{true, false} {
				if inserted, err := h.store.RecordDelivery(ctx, closeEvent, h.Now()); err != nil || inserted != wantNew {
					t.Fatalf("record closure = %v, %v, want new=%v", inserted, err, wantNew)
				}
			}
			if err := owner.Drain(ctx); err != nil {
				t.Fatal(err)
			}
			if occ, err := h.store.OccupiedSlots(ctx); err != nil || occ != 1 {
				t.Fatalf("pending terminal cleanup occupies %d slots, err=%v", occ, err)
			}
			if ct, err := h.store.TurnWithTask(ctx, queued); err != nil || ct.Turn.Status != "SUPERSEDED" || ct.Turn.ErrorMessage != "PR_CLOSED" {
				t.Fatalf("queued turn after closure: %+v, %v", ct.Turn, err)
			}
			if h.sidecarFake.cancelled[running] != 1 || len(h.spritesFake.destroyCalls) != 0 {
				t.Fatalf("did not cancel before allowing for late result")
			}

			wantStatus := "SUPERSEDED"
			if complete {
				h.sidecarFake.CompleteTurn(sidecar.TurnResult{
					TurnID: running, Mode: "CODE", Status: "COMPLETED", Outcome: "PUSHED",
					PRNumber: 17, PushedSHA: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
				})
				owner.NotifyTurn(running)
				wantStatus = "COMPLETED"
			} else {
				h.Advance(20 * time.Minute)
			}
			if err := owner.Drain(ctx); err != nil {
				t.Fatal(err)
			}
			ct, err := h.store.TurnWithTask(ctx, running)
			if err != nil || ct.Turn.Status != wantStatus || ct.Turn.ErrorMessage != "PR_CLOSED" || ct.Task.State != "DESTROYED" || ct.Task.LastPushedSHA != "" {
				t.Fatalf("terminal result: %+v, %v", ct, err)
			}
			if occ, err := h.store.OccupiedSlots(ctx); err != nil || occ != 0 {
				t.Fatalf("confirmed destruction left %d occupied slots, err=%v", occ, err)
			}
			calls := h.sidecarFake.sidecarRequestCnt
			owner.NotifyTurn(running)
			if err := owner.Drain(ctx); err != nil {
				t.Fatal(err)
			}
			if h.sidecarFake.sidecarRequestCnt != calls || !slices.Equal(h.spritesFake.destroyCalls, []string{"wk-12-7-g1"}) {
				t.Fatalf("late callback contacted deleted Worker or retried deletion: %v", h.spritesFake.destroyCalls)
			}
		})
	}
}
