//go:build integration

package scheduler

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/dkh/mylca/internal/connectors"
	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/sidecar"
	"github.com/dkh/mylca/internal/testgithub"
)

// Simulate the fork ref and the two GitHub writes used after PR creation.
// The real OAuth client still verifies the returned target and marker.
type ciWorker struct {
	h                        *e2eHarness
	head                     string
	calls, updates, comments int
}

func (w *ciWorker) pull(body string) string {
	return fmt.Sprintf(`{"number":7,"state":"open","user":{"login":"helper","id":99},
 "head":{"repo":{"id":44},"ref":"mylca/issue-1","sha":%q},
 "base":{"repo":{"id":12},"ref":"trunk"},"body":%q}`, w.head, body)
}

func (w *ciWorker) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method == "GET" || strings.HasSuffix(req.URL.Path, "/graphql") {
		return w.h.gh.RoundTrip(req)
	}
	var message struct{ Body string }
	if req.URL.Host != "sprite.internal" || req.Header.Get("Authorization") != "" || json.NewDecoder(req.Body).Decode(&message) != nil || !strings.Contains(message.Body, "<!-- mylca-turn:") {
		return nil, errors.New("invalid GitHub write")
	}
	switch req.Method + " " + req.URL.Path {
	case "PATCH /v1/gateway/oauth-bot/repos/org/current/pulls/7":
		w.updates++
		return makeHTTPResp(200, w.pull(message.Body)), nil
	case "POST /v1/gateway/oauth-bot/repos/org/current/issues/7/comments":
		w.comments++
		return makeHTTPResp(201, fmt.Sprintf(`{"id":123,"user":{"login":"helper","id":99},"body":%q}`, message.Body)), nil
	}
	return nil, errors.New("unexpected write")
}

func (w *ciWorker) execute(d sidecar.DispatchRequest, next string) sidecar.TurnResult {
	t := w.h.t
	t.Helper()
	ctx := t.Context()
	api, err := github.Connect(ctx, connectors.Gateway{Transport: w}, w.h.gh.Config)
	if err != nil {
		t.Fatal(err)
	}
	w.h.gh.SetRoute("repos/org/current/pulls/7", w.pull(""))
	live, err := api.LoadTurn(ctx, d.Mode, d.Event)
	if err != nil {
		t.Fatal(err)
	}
	result := sidecar.TurnResult{TurnID: d.TurnID, Mode: d.Mode, PRNumber: 7, Status: "COMPLETED"}
	pub := github.Publication{TurnID: d.TurnID}
	if d.Mode == "NOTICE" {
		if d.Model != "" {
			t.Fatal("notice selected a model")
		}
		pub.Outcome, pub.Summary = "NOTIFIED", "Repairs paused"
	} else {
		repair, err := api.Repair(ctx, d.Event, live)
		if errors.Is(err, github.ErrSkipRepair) {
			result.Outcome, result.Reason = "SKIPPED", err.Error()
			return result
		}
		if err != nil || len(repair.Jobs) != 1 || repair.FailedSteps != "failure\n[REDACTED]" {
			t.Fatal(repair, err)
		}
		w.calls++
		w.head = next
		result.CIRepairRan = true
		pub.Outcome, pub.Summary, pub.Commit = "PUSHED", "Fixed required job", next
	}
	id, err := api.Write(ctx, live, d.Event, pub)
	if err != nil {
		t.Fatal(err)
	}
	result.Outcome = pub.Outcome
	if d.Mode == "NOTICE" {
		result.CommentID = id
	} else {
		result.PushedSHA = next
		result.PRNumber = int(id)
	}
	return result
}

func TestE2ECIRepairAcrossReplacement(t *testing.T) {
	ctx := t.Context()
	h := newE2EHarness(t, time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC))
	h.gh.SetRoute("repositories/44", strings.Replace(testgithub.Fork, `"id":44`, `"id":44,"fork":true`, 1))
	for _, job := range []int{31, 32} {
		h.gh.SetRoute(fmt.Sprintf("repos/org/current/actions/jobs/%d/steps/2/logs", job), "failure\nTOKEN=synthetic")
	}
	s := h.NewScheduler(nil)
	task := h.CreateIssueTask(12, 44, "org/current", "trunk", 1)
	initial := h.QueueCodeTurn(task, "initial", h.Now())
	head := func(i int) string { return fmt.Sprintf("%040x", i) }
	w := ciWorker{h: h, head: head(1)}
	deliver := func(id string, i int) {
		t.Helper()
		_, err := h.store.RecordDelivery(ctx, github.Event{DeliveryID: id, EventType: "workflow_run", Action: "completed", RepoID: 12,
			WorkflowRun: &github.WorkflowRun{ID: 20, HeadRepoID: 44, HeadBranch: task.BranchName, HeadSHA: head(i), Trigger: "pull_request"}}, h.Now())
		if err != nil {
			t.Fatal(err)
		}
	}
	drain := func(want int) {
		t.Helper()
		h.Advance(time.Second)
		if err := s.Drain(ctx); err != nil {
			t.Fatal(err)
		}
		if got := len(h.sidecarFake.dispatches); got != want {
			t.Fatalf("dispatches=%d want %d", got, want)
		}
	}
	complete := func(res sidecar.TurnResult) {
		t.Helper()
		h.sidecarFake.CompleteTurn(res)
		for range 2 {
			if err := s.HandleTurnNotify(ctx, res.TurnID); err != nil {
				t.Fatal(err)
			}
		}
	}
	budget := func(want int, notice bool) {
		t.Helper()
		n, sent, err := h.store.TaskCIState(ctx, task.ID)
		if err != nil || n != want || sent != notice {
			t.Fatalf("budget=%d notified=%v, want %d/%v, err=%v", n, sent, want, notice, err)
		}
	}
	policy := func(required string, checks ...string) {
		h.gh.SetRoute("repos/org/current/rules/branches/trunk", strings.Replace(testgithub.BuildRule, "build", required, 1))
		h.gh.SetRoute("graphql", testgithub.Checks(w.head, "", checks...))
		h.gh.Actions(w.head, 1, "failure")
	}
	failure := func(name string, job int) {
		policy(name, testgithub.JobCheck(name, "FAILURE", true, job), testgithub.JobCheck("extra", "FAILURE", false, 33))
	}
	repair := func(i int, name string) {
		t.Helper()
		d := h.sidecarFake.dispatches[i]
		if d.Mode != "CODE" || d.Event.WorkflowRun.HeadSHA != head(i) || len(d.Event.CIFailures) != 1 || d.Event.CIFailures[0].Check.Name != name {
			t.Fatalf("unexpected dispatch %+v", d)
		}
		complete(w.execute(d, head(i+1)))
		budget(i, false)
	}

	drain(1)
	failure("build", 31)
	deliver("early", 1)
	drain(1)
	complete(sidecar.TurnResult{TurnID: initial, Mode: "CODE", PRNumber: 7, PushedSHA: w.head, Outcome: "PUSHED", Status: "COMPLETED"})
	deliver("early", 1)
	deliver("same-head", 1)
	h.SetBilling(503, "unavailable")
	drain(1)
	budget(0, false)
	h.SetBilling(200, `{"organization":"my-fly-org","period":{"start":"2026-12-01T00:00:00Z","end":"2027-01-01T00:00:00Z","usage_cents":100}}`)
	drain(2)
	repair(1, "build")

	// Simulate the inactivity sweep deleting generation 1 before a restart.
	db, err := sql.Open("sqlite", h.dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec("UPDATE tasks SET state='DORMANT',sprite_name=NULL WHERE id=?", task.ID); err != nil {
		t.Fatal(err)
	}
	h.RestartStore()
	s = h.NewScheduler(nil)
	budget(1, false)
	deliver("old", 1)
	deliver("second", 2)
	policy("test", testgithub.JobCheck("build", "FAILURE", false, 31))
	drain(2)
	budget(1, false)
	failure("test", 32)
	drain(3)
	if h.spritesFake.forkCount() != 2 {
		t.Fatal("missing replacement Worker")
	}
	repair(2, "test")
	failure("test", 32)
	deliver("third", 3)
	deliver("late", 2)
	drain(4)
	repair(3, "test")
	failure("test", 32)
	deliver("fourth", 4)
	drain(5)
	notice := h.sidecarFake.dispatches[4]
	if notice.Mode != "NOTICE" {
		t.Fatal("fourth repair dispatched")
	}
	complete(w.execute(notice, ""))
	deliver("duplicate", 4)
	drain(5)
	budget(3, true)
	policy("test", testgithub.JobCheck("extra", "SUCCESS", false, 33))
	drain(5)
	budget(3, true)
	policy("test", testgithub.JobCheck("test", "SUCCESS", true, 32))
	drain(5)
	budget(0, false)

	// A passing rerun between queue and execution consumes no model call.
	failure("test", 32)
	drain(6)
	h.gh.Actions(w.head, 2, "success")
	skipped := w.execute(h.sidecarFake.dispatches[5], "")
	if skipped.Outcome != "SKIPPED" {
		t.Fatal(skipped)
	}
	complete(skipped)
	budget(0, false)
	drain(6)
	if w.calls != 3 || w.updates != 3 || w.comments != 1 {
		t.Fatalf("unexpected Worker counts %+v", w)
	}

	// A subsequent non-repair push supplies a fresh eligible head.
	human := h.QueueCodeTurn(task, "followup", h.Now())
	drain(7)
	w.head = head(5)
	complete(sidecar.TurnResult{TurnID: human, Mode: "CODE", PRNumber: 7, PushedSHA: w.head, Outcome: "PUSHED", Status: "COMPLETED"})
	failure("build", 31)
	drain(8)
	complete(w.execute(h.sidecarFake.dispatches[7], head(6)))
	budget(1, false)
	if w.calls != 4 || w.updates != 4 || w.comments != 1 {
		t.Fatalf("unexpected final counts %+v", w)
	}
	var repairs, heads int
	if err := db.QueryRow("SELECT count(*),count(DISTINCT dedup_key) FROM turns WHERE dedup_key LIKE 'ci:%'").Scan(&repairs, &heads); err != nil || repairs != 5 || heads != 5 {
		t.Fatal(repairs, heads, err)
	}
}
