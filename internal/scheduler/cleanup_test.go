package scheduler

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/github"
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
