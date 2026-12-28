package scheduler

import (
	"database/sql"
	"testing"
	"time"

	"github.com/dkh/mylca/internal/connectors"
	"github.com/dkh/mylca/internal/github"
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
