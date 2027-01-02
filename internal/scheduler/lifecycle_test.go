//go:build integration

package scheduler

import (
	"context"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/sidecar"
	"github.com/dkh/mylca/internal/store"
	"github.com/dkh/mylca/internal/testgithub"
)

func TestWorkerLifecycleAcrossSweepCrashesAndReactivation(t *testing.T) {
	ctx := t.Context()
	h := newE2EHarness(t, time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC))
	t.Cleanup(func() { _ = h.store.Close() })
	newOwner := func() *Scheduler {
		return h.NewScheduler(func(cfg *config.Config) { cfg.InactiveWorkerTTL = time.Hour })
	}
	h.destroyWorker = h.spritesFake.destroy
	owner := newOwner()
	drain := func() {
		t.Helper()
		if err := owner.Drain(ctx); err != nil {
			t.Fatal(err)
		}
	}
	complete := func(res sidecar.TurnResult) {
		t.Helper()
		h.sidecarFake.CompleteTurn(res)
		if err := owner.HandleTurnNotify(ctx, res.TurnID); err != nil {
			t.Fatal(err)
		}
	}
	occupied := func(want int64) {
		t.Helper()
		if got, err := h.store.OccupiedSlots(ctx); err != nil || got != want {
			t.Fatalf("occupied slots = %d, %v, want %d", got, err, want)
		}
	}
	prClose := func(id string, pr int) {
		t.Helper()
		if _, err := h.store.RecordDelivery(ctx, github.Event{DeliveryID: id, EventType: "pull_request", Action: "closed", RepoID: 12, PRNumber: pr}, h.Now()); err != nil {
			t.Fatal(err)
		}
	}
	create := func(issue int, key string) (store.Task, string) {
		t.Helper()
		task := h.CreateIssueTask(12, 44, "org/current", "trunk", issue)
		return task, h.QueueCodeTurn(task, key, h.Now())
	}
	readTask := func(id string) store.Task {
		t.Helper()
		task, err := h.store.TaskByID(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		return task
	}
	checkBudget := func(id string, want int) {
		t.Helper()
		if attempts, notified, err := h.store.TaskCIState(ctx, id); err != nil || attempts != want || notified {
			t.Fatalf("saved CI budget = %d/%v, err=%v, want %d/false", attempts, notified, err, want)
		}
	}

	task, first := create(1, "initial")
	deferred, second := create(2, "deferred-initial")
	drain()
	const pushed = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	h.gh.SetRoute("graphql", testgithub.Checks(pushed, ""))
	h.gh.SetRoute("repos/org/current/rules/branches/trunk", testgithub.BuildRule)
	complete(sidecar.TurnResult{TurnID: first, Mode: "CODE", Status: "COMPLETED", Outcome: "PUSHED", PRNumber: 7,
		PushedSHA: pushed, SelectedModel: "saved-model", CIRepairRan: true})
	complete(sidecar.TurnResult{TurnID: second, Mode: "CODE", Status: "COMPLETED", Outcome: "NO_CHANGES", CommentID: 10})
	original := readTask(task.ID)
	h.QueueCodeTurn(deferred, "future", h.Now().Add(3*time.Hour))
	terminal, terminalTurn := create(3, "terminal-initial")
	if err := h.store.WithTx(ctx, func(tx *store.Tx) error { return tx.LinkPR(ctx, terminal.ID, 8, h.Now()) }); err != nil {
		t.Fatal(err)
	}
	drain()
	complete(sidecar.TurnResult{TurnID: terminalTurn, Mode: "CODE", Status: "COMPLETED", Outcome: "NO_CHANGES", CommentID: 11})

	h.Advance(2 * time.Hour)
	recent, _ := create(4, "recent")
	// Start recent work without sweeping the older idle tasks first.
	if err := owner.Admit(ctx); err != nil {
		t.Fatal(err)
	}
	prClose("terminal-close", 8)
	occupied(2) // recent RUNNING + terminal pending destruction
	goodBilling := h.billBody
	h.SetBilling(http.StatusServiceUnavailable, "")

	const crash = "simulated scheduler process crash"
	crashSweep := func(afterDestroy bool) {
		t.Helper()
		h.destroyWorker = func(ctx context.Context, name string) error {
			if name != original.SpriteName {
				return h.spritesFake.destroy(ctx, name)
			}
			if afterDestroy {
				if err := h.spritesFake.destroy(ctx, name); err != nil {
					return err
				}
			}
			panic(crash)
		}
		defer func() {
			if got := recover(); got != crash {
				t.Fatalf("did not reach crash boundary, recovered %v", got)
			}
		}()
		if err := newOwner().Drain(ctx); err != nil {
			t.Fatal(err)
		}
	}
	crashSweep(false)
	h.RestartStore()
	want := original
	want.State = "DORMANT"
	if got := readTask(task.ID); got != want || h.spritesFake.sprites[original.SpriteName] == nil {
		t.Fatalf("crash after marking dormancy: %+v, want %+v with live inventory", got, want)
	}
	crashSweep(true)
	h.RestartStore()
	if got := readTask(task.ID); got != want || h.spritesFake.sprites[original.SpriteName] != nil {
		t.Fatalf("crash after destruction: %+v, want %+v with no inventory", got, want)
	}
	h.destroyWorker = h.spritesFake.destroy
	owner = newOwner()
	drain()
	occupied(1)
	want.SpriteName = ""
	if got := readTask(task.ID); got != want {
		t.Fatalf("restart did not confirm old Worker absence: %+v, want %+v", got, want)
	}
	checkBudget(task.ID, 1)
	for _, keep := range []store.Task{recent, deferred} {
		got := readTask(keep.ID)
		if got.State != "ACTIVE" || h.spritesFake.sprites[got.SpriteName] == nil {
			t.Fatalf("sweep retired ineligible Worker: %+v", got)
		}
	}
	if got := readTask(terminal.ID); got.State != "DESTROYED" || got.SpriteName != "" {
		t.Fatalf("sweep did not clean up closed task during billing outage: %+v", got)
	}

	h.SetBilling(http.StatusOK, goodBilling)
	h.gh.SetRoute("repos/org/current/pulls/7", (&ciWorker{h: h, head: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}).pull(""))
	if _, err := h.store.RecordDelivery(ctx, github.Event{DeliveryID: "follow-up", EventType: "issue_comment", Action: "created", RepoID: 12, PRNumber: 7,
		Sender: member(), Comment: &github.Comment{ID: 12, MentionsBot: true, Author: member()}}, h.Now()); err != nil {
		t.Fatal(err)
	}
	drain()
	resumed := h.sidecarFake.dispatches[len(h.sidecarFake.dispatches)-1]
	want.State, want.SpriteName, want.Generation = "ACTIVE", "wk-12-1-g2", 2
	if got := readTask(task.ID); got != want || resumed.Event.PRNumber != 7 || resumed.Model != original.ModelAlias {
		t.Fatalf("reactivation changed durable task context or did not dispatch: task=%+v, dispatch=%+v", got, resumed)
	}
	checkBudget(task.ID, 0) // A new member instruction resets the repair budget.

	prClose("replacement-close", 7)
	occupied(2)
	if cleared, err := h.store.ClearSpriteName(ctx, task.ID, original.SpriteName, original.Generation, h.Now()); err != nil || cleared {
		t.Fatalf("delayed destruction completion cleared the replacement: %v, %v", cleared, err)
	}
	if got := readTask(task.ID); got.SpriteName != want.SpriteName || h.spritesFake.sprites[want.SpriteName] == nil {
		t.Fatalf("replacement lost before its own deletion: %+v", got)
	}
	complete(sidecar.TurnResult{TurnID: resumed.TurnID, Mode: "CODE", Status: "COMPLETED", Outcome: "NO_CHANGES", CommentID: 13})
	for range 2 {
		drain()
		occupied(1)
	}
	if !slices.Equal(h.spritesFake.forkCalls, []string{"wk-12-1-g1", "wk-12-2-g1", "wk-12-3-g1", "wk-12-4-g1", "wk-12-1-g2"}) {
		t.Fatalf("unexpected forks: %v", h.spritesFake.forkCalls)
	}
	destroyed := slices.Clone(h.spritesFake.destroyCalls)
	slices.Sort(destroyed)
	if !slices.Equal(destroyed, []string{"wk-12-1-g1", "wk-12-1-g1", "wk-12-1-g2", "wk-12-3-g1"}) || h.spritesFake.sprites[want.SpriteName] != nil {
		t.Fatalf("unexpected destroy targets or surviving replacement: %v", destroyed)
	}
	checkBudget(task.ID, 0)
}
