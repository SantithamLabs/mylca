//go:build integration

package scheduler

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/dkh/mylca/internal/connectors"
	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/store"
	"github.com/dkh/mylca/internal/testgithub"
)

func TestWorkflowRouting(t *testing.T) {
	h := newE2EHarness(t, time.Now())
	h.CreateIssueTask(12, 44, "org/current", "trunk", 1)
	s := NewWithGateway(h.store, h.gh.Config, connectors.Gateway{Transport: h.gh})
	db, err := sql.Open("sqlite", h.dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	run := func(id, sha string, fork int64) {
		_, err := h.store.RecordDelivery(t.Context(), github.Event{DeliveryID: id, RepoID: 12, EventType: "workflow_run", Action: "completed",
			WorkflowRun: &github.WorkflowRun{ID: 20, Trigger: "pull_request", HeadRepoID: fork, HeadBranch: "mylca/issue-1", HeadSHA: sha}}, time.Now())
		if err != nil {
			t.Fatal(err)
		}
	}
	drainCI := func(pending int) {
		if err := s.Drain(t.Context()); err != nil {
			t.Fatal(err)
		}
		var n int
		if err := db.QueryRow("SELECT count(*) FROM inbox WHERE processed_at IS NULL").Scan(&n); err != nil || n != pending {
			t.Fatalf("pending=%d want %d err=%v", n, pending, err)
		}
	}
	run("early", "head", 44)
	run("different fork", "head", 99)
	drainCI(1)
	if _, err := db.Exec("UPDATE tasks SET pr_number=7,last_pushed_sha='head',state='DORMANT'"); err != nil {
		t.Fatal(err)
	}
	run("late", "old", 44)
	h.gh.SetRoute("graphql", testgithub.Checks("head", "", testgithub.JobCheck("build", "SUCCESS", true, 1)))
	h.gh.SetRoute("repos/org/current/rules/branches/trunk", testgithub.BuildRule)
	drainCI(0)
	if len(h.gh.Calls) != 5 {
		t.Fatalf("expected one evaluation, got %v", h.gh.Calls)
	}
	h.gh.SetRoute("repos/org/current/rules/branches/trunk", "denied")
	drainCI(1)
	var phase string
	if err := db.QueryRow("SELECT json_extract(routing_json,'$.phase') FROM inbox WHERE processed_at IS NULL").Scan(&phase); err != nil || phase != "unverifiable" {
		t.Fatal(phase, err)
	}
}

func TestRepairPerHead(t *testing.T) {
	h := newE2EHarness(t, time.Now())
	task := h.CreateIssueTask(12, 44, "org/current", "trunk", 1)
	s := NewWithGateway(h.store, h.gh.Config, connectors.Gateway{Transport: h.gh})
	db, err := sql.Open("sqlite", h.dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	exec := func(q string) {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	exec("UPDATE tasks SET pr_number=7,last_pushed_sha='a',state='DORMANT'")
	h.gh.SetRoute("repos/org/current/rules/branches/trunk", `[{"type":"required_status_checks","parameters":{"required_status_checks":[{"context":"build"},{"context":"test"},{"context":"external"}]}}]`)
	drain := func(head string, want int, nodes ...string) {
		nodes = append(nodes, testgithub.JobCheck("extra", "FAILURE", false, 33), `{"id":"provider","context":"external","isRequired":true,"state":"FAILURE"}`)
		h.gh.SetRoute("graphql", testgithub.Checks(head, "", nodes...))
		h.gh.Actions(head, 1, "failure")
		if err := s.Drain(t.Context()); err != nil {
			t.Fatal(err)
		}
		var n int
		if err := db.QueryRow("SELECT count(*) FROM turns").Scan(&n); err != nil || n != want {
			t.Fatalf("turns=%d, want %d, err=%v", n, want, err)
		}
	}
	read := func() []github.CIFailure {
		var payload []byte
		if err := db.QueryRow("SELECT payload_json FROM turns WHERE dedup_key='ci:a' AND mode='CODE'").Scan(&payload); err != nil {
			t.Fatal(err)
		}
		var e github.Event
		if err := json.Unmarshal(payload, &e); err != nil {
			t.Fatal(err)
		}
		return e.CIFailures
	}
	build := testgithub.JobCheck("build", "FAILURE", true, 31)
	test := testgithub.JobCheck("test", "FAILURE", true, 32)
	drain("a", 0)
	drain("a", 1, build)
	first := read()
	if len(first) != 1 || first[0].JobID != 31 || first[0].RunID != 20 || first[0].ObservedAt.IsZero() {
		t.Fatal(first)
	}
	drain("a", 1, test, build)
	got := read()
	if len(got) != 2 || got[1].JobID != 32 || got[0].ObservedAt != first[0].ObservedAt {
		t.Fatal(got)
	}
	exec("UPDATE turns SET status='COMPLETED'")
	drain("a", 1, test, build)
	exec("UPDATE tasks SET last_pushed_sha='b'")
	drain("b", 2, test)
	if n, _, err := h.store.TaskCIState(t.Context(), task.ID); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	exec("UPDATE tasks SET last_pushed_sha='c',ci_fix_attempts=3")
	drain("c", 2, test)
}

func TestRepairResultAccounting(t *testing.T) {
	ctx := t.Context()
	h := newE2EHarness(t, time.Now())
	task := h.CreateIssueTask(12, 44, "org/current", "trunk", 1)
	db, err := sql.Open("sqlite", h.dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec("UPDATE tasks SET pr_number=7,last_pushed_sha='published',state='ACTIVE',sprite_name='wk-1'"); err != nil {
		t.Fatal(err)
	}
	for _, outcome := range []string{"SKIPPED", "BLOCKED", "PUSHED"} {
		id := h.QueueCodeTurn(task, "ci:"+outcome, h.Now())
		if _, err := h.store.ClaimNextTurn(ctx, 2, h.Now()); err != nil {
			t.Fatal(err)
		}
		out := store.TurnOutcome{TurnID: id, Mode: "CODE", Status: "COMPLETED", Outcome: outcome, CIRepairRan: outcome != "SKIPPED", PRNumber: 7}
		if outcome == "PUSHED" {
			out.PushedSHA = "next"
		}
		for _, want := range []bool{true, false} {
			if applied, err := h.store.CommitTurnResult(ctx, id, "wk-1", out, h.Now()); err != nil || applied != want {
				t.Fatal(outcome, applied, err)
			}
		}
	}
	h.RestartStore()
	got, err := h.store.TaskByID(ctx, task.ID)
	if err != nil || got.LastPushedSHA != "next" {
		t.Fatal(got, err)
	}
	n, _, err := h.store.TaskCIState(ctx, task.ID)
	if err != nil || n != 2 {
		t.Fatal(n, err)
	}
}

func TestPauseThreshold(t *testing.T) {
	ctx := t.Context()
	for _, limit := range []int64{1, 3} {
		h := newE2EHarness(t, time.Now())
		task, id, sprite := setupRunningTurn(t, h.store, 1, "ci:first", h.Now())
		for i := int64(1); i <= limit; i++ {
			if i > 1 {
				id = h.QueueCodeTurn(task, fmt.Sprintf("ci:%d", i), h.Now())
				if _, err := h.store.ClaimNextTurn(ctx, 2, h.Now()); err != nil {
					t.Fatal(err)
				}
			}
			out := store.TurnOutcome{TurnID: id, Mode: "CODE", Status: "COMPLETED", Outcome: "BLOCKED", PRNumber: 7, CIRepairRan: true}
			for _, want := range []bool{true, false} {
				applied, err := h.store.CommitTurnResultWithLimit(ctx, id, sprite, out, h.Now(), limit)
				if err != nil || applied != want {
					t.Fatal(applied, err)
				}
			}
			ready, err := h.store.ReadyTurns(ctx, h.Now())
			if err != nil || i < limit && len(ready) != 0 || i == limit && (len(ready) != 1 || ready[0].Turn.Mode != "NOTICE") {
				t.Fatal(i, ready, err)
			}
		}
		h.RestartStore()
		notice, err := h.store.ClaimNextTurn(ctx, 2, h.Now())
		if err != nil {
			t.Fatal(err)
		}
		ct, err := h.store.PrepareDispatch(ctx, notice.Turn.ID, sprite, time.Minute, h.Now())
		if err != nil || ct.Turn.Event.IssueNumber != 1 || ct.Turn.Event.PRNumber != 7 || ct.Turn.Event.ForkRepoID == 0 {
			t.Fatal(ct, err)
		}
		out := store.TurnOutcome{TurnID: ct.Turn.ID, Mode: "NOTICE", Status: "COMPLETED", Outcome: "NOTIFIED", PRNumber: 7}
		if _, err := h.store.CommitTurnResult(ctx, out.TurnID, sprite, out, h.Now()); err != nil {
			t.Fatal(err)
		}
		if n, notified, err := h.store.TaskCIState(ctx, task.ID); err != nil || !notified || int64(n) != limit {
			t.Fatal(n, notified, err)
		}
	}
}

func TestCIResetCycles(t *testing.T) {
	ctx := t.Context()
	h := newE2EHarness(t, time.Now())
	task, first, sprite := setupRunningTurn(t, h.store, 1, "ci:first", h.Now())
	s := NewWithGateway(h.store, h.gh.Config, connectors.Gateway{Transport: h.gh})
	budget := func(want int, notified bool) {
		t.Helper()
		if n, sent, err := h.store.TaskCIState(ctx, task.ID); err != nil || n != want || sent != notified {
			t.Fatal(n, sent, err)
		}
	}
	pause := func(id, head string) {
		t.Helper()
		out := store.TurnOutcome{TurnID: id, Mode: "CODE", Status: "COMPLETED", Outcome: "PUSHED", PRNumber: 7, PushedSHA: head, CIRepairRan: true}
		if ok, err := h.store.CommitTurnResultWithLimit(ctx, id, sprite, out, h.Now(), 1); err != nil || !ok {
			t.Fatal(ok, err)
		}
		budget(1, false)
	}
	pause(first, "head")
	notice, err := h.store.ClaimNextTurn(ctx, 2, h.Now())
	if err != nil || notice.Turn.Mode != "NOTICE" {
		t.Fatal(notice, err)
	}
	out := store.TurnOutcome{TurnID: notice.Turn.ID, Mode: "NOTICE", Status: "COMPLETED", Outcome: "NOTIFIED", PRNumber: 7}
	if _, err := h.store.CommitTurnResult(ctx, out.TurnID, sprite, out, h.Now()); err != nil {
		t.Fatal(err)
	}
	budget(1, true)
	rules := `[{"type":"required_status_checks","parameters":{"required_status_checks":[{"context":"build"},{"context":"external"}]}}]`
	h.gh.SetRoute("repos/org/current/rules/branches/trunk", rules)
	run := func(head string, nodes ...string) {
		t.Helper()
		h.gh.SetRoute("graphql", testgithub.Checks(head, "", nodes...))
		if err := s.Drain(ctx); err != nil {
			t.Fatal(err)
		}
	}
	skipped := testgithub.JobCheck("build", "SKIPPED", true, 31)
	external := `{"id":"status","context":"external","state":"SUCCESS","isRequired":true}`
	run("head")
	budget(1, true)
	run("head", skipped)
	budget(1, true)
	run("head", testgithub.JobCheck("build", "ACTION_REQUIRED", true, 31), external)
	budget(1, true)
	run("head", skipped, `{"id":"status","context":"external","state":"FAILURE","isRequired":true}`)
	budget(1, true)
	run("old", skipped, external)
	budget(1, true)
	// A new delivery is an immediate wake even if the sweep read was deferred.
	wake := github.Event{DeliveryID: "new-success", EventType: "workflow_run", Action: "completed", RepoID: 12,
		WorkflowRun: &github.WorkflowRun{HeadRepoID: 44, HeadBranch: "mylca/issue-1", HeadSHA: "head", Trigger: "pull_request"}}
	if _, err := h.store.RecordDelivery(ctx, wake, h.Now()); err != nil {
		t.Fatal(err)
	}
	run("head", skipped, external, testgithub.JobCheck("extra", "FAILURE", false, 33))
	budget(0, false)
	second := h.QueueCodeTurn(task, "ci:head", h.Now())
	if _, err := h.store.ClaimNextTurn(ctx, 2, h.Now()); err != nil {
		t.Fatal(err)
	}
	pause(second, "second")
	ready, err := h.store.ReadyTurns(ctx, time.Now())
	if err != nil || len(ready) != 1 || ready[0].Turn.Mode != "NOTICE" || ready[0].Turn.ID == notice.Turn.ID {
		t.Fatal(ready, err)
	}
	human := github.Event{DeliveryID: "human", EventType: "issue_comment", Action: "created", RepoID: 12, RepoFullName: "org/current", PRNumber: 7,
		Sender: member(), Comment: &github.Comment{ID: 99, MentionsBot: true, Author: member()}}
	if _, err := h.store.RecordDelivery(ctx, human, h.Now()); err != nil {
		t.Fatal(err)
	}
	run("second", skipped)
	budget(0, false)
	ready, err = h.store.ReadyTurns(ctx, time.Now())
	if err != nil || len(ready) != 1 || ready[0].Turn.Mode != "CODE" {
		t.Fatal(ready, err)
	}
	if _, err := h.store.ClaimNextTurn(ctx, 2, time.Now()); err != nil {
		t.Fatal(err)
	}
	pause(ready[0].Turn.ID, "third")
	if inserted, err := h.store.RecordDelivery(ctx, human, h.Now()); err != nil || inserted {
		t.Fatal(err)
	}
	run("third", skipped)
	budget(1, false)
	run("third", testgithub.JobCheck("build", "NEUTRAL", true, 31), external)
	budget(0, false)
}

func TestStaleSuccessDuringRouting(t *testing.T) {
	ctx := t.Context()
	h := newE2EHarness(t, time.Now())
	task, id, sprite := setupRunningTurn(t, h.store, 1, "ci:first", h.Now())
	out := store.TurnOutcome{TurnID: id, Mode: "CODE", Status: "COMPLETED", Outcome: "PUSHED", PRNumber: 7, PushedSHA: "head", CIRepairRan: true}
	if _, err := h.store.CommitTurnResult(ctx, id, sprite, out, h.Now()); err != nil {
		t.Fatal(err)
	}
	s := NewWithGateway(h.store, h.gh.Config, connectors.Gateway{Transport: h.gh})
	s.prepare = func(ctx context.Context, d store.Delivery, t store.Task) (decision, error) {
		// A second owner commits a newer failure while the first is reading GitHub.
		err := h.store.WithTx(ctx, func(tx *store.Tx) error { return tx.AdvanceCI(ctx, t.ID) })
		return decision{action: ignore, ciState: "satisfied"}, err
	}
	if err := s.Drain(ctx); err == nil {
		t.Fatal("stale delivery committed")
	}
	if n, _, err := h.store.TaskCIState(ctx, task.ID); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if _, err := h.store.NextPending(ctx, 0); err != nil {
		t.Fatal(err)
	}
}
