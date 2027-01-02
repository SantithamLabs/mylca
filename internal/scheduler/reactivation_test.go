//go:build integration

package scheduler

import (
	"errors"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/sidecar"
	"github.com/dkh/mylca/internal/store"
)

func TestDormantFollowupsWaitForDeletionAndAdmission(t *testing.T) {
	for _, name := range []string{"reactivate", "closed-while-paused"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			h := newE2EHarness(t, time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC))
			h.destroyWorker = h.spritesFake.destroy
			owner := h.NewScheduler(func(cfg *config.Config) { cfg.InactiveWorkerTTL = time.Hour })
			task := h.CreateIssueTask(12, 44, "org/current", "trunk", 7)
			if err := h.store.WithTx(ctx, func(tx *store.Tx) error {
				return tx.LinkPR(ctx, task.ID, 17, h.Now())
			}); err != nil {
				t.Fatal(err)
			}
			first := h.QueueCodeTurn(task, "initial", h.Now())
			if err := owner.Drain(ctx); err != nil {
				t.Fatal(err)
			}
			h.sidecarFake.CompleteTurn(sidecar.TurnResult{TurnID: first, Mode: "CODE", Status: "COMPLETED", Outcome: "NO_CHANGES", CommentID: 1, SelectedModel: "saved-model"})
			if err := owner.HandleTurnNotify(ctx, first); err != nil {
				t.Fatal(err)
			}
			h.Advance(2 * time.Hour)
			h.spritesFake.destroyErr = errors.New("destroy unavailable")
			if err := owner.Drain(ctx); !errors.Is(err, h.spritesFake.destroyErr) {
				t.Fatalf("retire old Worker: %v", err)
			}
			for i, delivery := range []string{"comment-a", "comment-b"} {
				if _, err := h.store.RecordDelivery(ctx, github.Event{
					DeliveryID: delivery, EventType: "issue_comment", Action: "created", RepoID: 12, PRNumber: 17,
					Sender: member(), Comment: &github.Comment{ID: int64(i + 10), MentionsBot: true},
				}, h.Now()); err != nil {
					t.Fatal(err)
				}
			}
			if err := owner.Drain(ctx); !errors.Is(err, h.spritesFake.destroyErr) {
				t.Fatalf("route follow-up while deletion pending: %v", err)
			}
			ready, err := h.store.ReadyTurns(ctx, h.Now())
			if err != nil || len(ready) != 2 || ready[0].Task.ID != task.ID || ready[1].Task.ID != task.ID || ready[0].Task.State != "DORMANT" || ready[0].Task.SpriteName != "wk-12-7-g1" {
				t.Fatalf("follow-ups did not stay on dormant task: %+v, %v", ready, err)
			}
			h.spritesFake.destroyErr = nil
			const pr = `{"number":17,"state":"open","user":{"id":99,"login":"Helper"},"base":{"ref":"release","repo":{"id":12}},"head":{"ref":"mylca/issue-7","repo":{"id":44},"sha":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}}`
			h.gh.SetRoute("repos/org/current/pulls/17", pr)
			goodBilling := h.billBody
			h.SetBilling(http.StatusServiceUnavailable, "")
			if err := owner.Drain(ctx); err != nil {
				t.Fatal(err)
			}
			if got, err := h.store.TaskByID(ctx, task.ID); err != nil || got.Generation != 1 || got.SpriteName != "" || got.State != "DORMANT" || h.spritesFake.forkCount() != 1 {
				t.Fatalf("billing pause did not keep cleared task dormant: %+v, %v", got, err)
			}
			h.SetBilling(http.StatusOK, goodBilling)
			if name == "closed-while-paused" {
				h.gh.SetRoute("repos/org/current/pulls/17", strings.Replace(pr, `"open"`, `"closed"`, 1))
				if err := owner.Drain(ctx); err != nil {
					t.Fatal(err)
				}
				if ct, err := h.store.TurnWithTask(ctx, ready[0].Turn.ID); err != nil || ct.Turn.Status != "QUEUED" || h.spritesFake.forkCount() != 1 {
					t.Fatalf("live PR closure did not block admission before webhook: %+v, %v", ct, err)
				}
				if _, err := h.store.RecordDelivery(ctx, github.Event{DeliveryID: "close", EventType: "pull_request", Action: "closed", RepoID: 12, PRNumber: 17}, h.Now()); err != nil {
					t.Fatal(err)
				}
				if err := owner.Drain(ctx); err != nil {
					t.Fatal(err)
				}
				if ct, err := h.store.TurnWithTask(ctx, ready[0].Turn.ID); err != nil || ct.Turn.Status != "SUPERSEDED" || ct.Task.State != "DESTROYED" || h.spritesFake.forkCount() != 1 {
					t.Fatalf("closed dormant task was reactivated: %+v, %v", ct, err)
				}
				return
			}
			for _, queued := range ready {
				if err := owner.Drain(ctx); err != nil {
					t.Fatal(err)
				}
				dispatch := h.sidecarFake.dispatches[len(h.sidecarFake.dispatches)-1]
				if dispatch.TurnID != queued.Turn.ID || dispatch.Model != "saved-model" || dispatch.Event.PRNumber != 17 || dispatch.Event.ForkRepoID != 44 {
					deferral, _ := h.store.TurnDeferral(ctx, queued.Turn.ID)
					t.Fatalf("reactivated dispatch = %+v, want turn %s; deferral: %+v", dispatch, queued.Turn.ID, deferral)
				}
				h.sidecarFake.CompleteTurn(sidecar.TurnResult{TurnID: dispatch.TurnID, Mode: "CODE", Status: "COMPLETED", Outcome: "NO_CHANGES", CommentID: 2})
				if err := owner.HandleTurnNotify(ctx, dispatch.TurnID); err != nil {
					t.Fatal(err)
				}
			}
			if !slices.Equal(h.spritesFake.forkCalls, []string{"wk-12-7-g1", "wk-12-7-g2"}) || len(h.sidecarFake.dispatches) != 3 {
				t.Fatalf("forks = %v, dispatches = %v", h.spritesFake.forkCalls, h.sidecarFake.dispatches)
			}
		})
	}
}
