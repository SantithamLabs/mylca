//go:build integration

package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/connectors"
	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/scheduler"
	"github.com/dkh/mylca/internal/store"
	"github.com/dkh/mylca/internal/testgithub"
	"modernc.org/sqlite"
)

const (
	project       = `{"id":12,"full_name":"org/current"}`
	otherProject  = `{"id":13,"full_name":"org/other"}`
	reviewRequest = `"action":"review_requested","sender":{"login":"maintainer","id":123},
		"pull_request":{"number":7,"user":{"login":"author"},"base":{"ref":"release"}},
		"requested_reviewer":{"login":"HELPER","id":99}`
	mention = `"action":"created","sender":{"login":"maintainer","id":123},"issue":{"number":7,"pull_request":{}},
		"comment":{"id":20,"user":{"login":"maintainer"},"body":"@helper please explain"}`
	inline = `"action":"created","sender":{"login":"maintainer","id":123},"pull_request":{"number":7},"comment":{"id":31,
		"pull_request_review_id":81,"in_reply_to_id":30,"body":"Please fix this."}`
	submittedReview = `"action":"submitted","sender":{"login":"maintainer","id":123},"pull_request":{"number":7},
		"review":{"id":81,"state":"CHANGES_REQUESTED"}`
)

func issueAssigned(number int) string {
	return fmt.Sprintf(`"action":"assigned","sender":{"login":"maintainer","id":123},
		"issue":{"number":%d},"assignee":{"login":"helper","id":99}`, number)
}

type routingApp struct {
	t       *testing.T
	state   *store.Store
	db      *sql.DB
	handler http.Handler
	owner   *scheduler.Scheduler
	wake    chan struct{}
	stop    func()
}

func openRoutingApp(t *testing.T, path string, api *testgithub.Gateway) *routingApp {
	t.Helper()
	state, err := store.Open(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		state.Close()
		t.Fatal(err)
	}
	cfg := api.Config
	cfg.GitHubWebhookSecret = testConfig().GitHubWebhookSecret
	wake := make(chan struct{}, 1)
	app := &routingApp{
		t: t, state: state, db: db, wake: wake,
		handler: newPublicHandler(cfg, state.RecordDelivery, wake, log.New(io.Discard, "", 0)),
		owner:   scheduler.NewWithGateway(state, cfg, connectors.Gateway{Transport: api}),
	}
	t.Cleanup(app.close)
	return app
}

// Use the actual wake loop and its retry timers under synctest's clock.
func (a *routingApp) start() {
	ctx, cancel := context.WithCancel(a.t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		a.owner.Run(ctx, a.wake, log.New(io.Discard, "", 0))
	}()
	a.stop = func() { cancel(); <-done }
	synctest.Wait()
}

func (a *routingApp) close() {
	if a.stop != nil {
		a.stop()
		a.stop = nil
	}
	if err := a.db.Close(); err != nil {
		a.t.Error(err)
	}
	if err := a.state.Close(); err != nil {
		a.t.Error(err)
	}
}

func (a *routingApp) post(repo, id, kind, fields string, want int) {
	a.t.Helper()
	body := fmt.Sprintf(`{"organization":{"id":42},"repository":%s,%s}`, repo, fields)
	req := httptest.NewRequest(http.MethodPost, "/webhooks/github", strings.NewReader(body))
	req.Header = webhookHeaders(id, kind, body)
	rec := httptest.NewRecorder()
	a.handler.ServeHTTP(rec, req)
	if rec.Code != want {
		a.t.Fatalf("%s: response %d, want %d", id, rec.Code, want)
	}
	if a.stop != nil {
		synctest.Wait()
	}
}

func (a *routingApp) count(want int, query string, args ...any) {
	a.t.Helper()
	var n int
	if err := a.db.QueryRow(query, args...).Scan(&n); err != nil || n != want {
		a.t.Fatalf("%s %v: got %d, %v, want %d", query, args, n, err, want)
	}
}

func (a *routingApp) exec(query string, args ...any) {
	a.t.Helper()
	if _, err := a.db.Exec(query, args...); err != nil {
		a.t.Fatal(err)
	}
}

// Read on a separate connection so only durable, undispatched work is visible.
func (a *routingApp) turn(repo int64, key, mode string, delay time.Duration) github.Event {
	a.t.Helper()
	var payload []byte
	var queued, received, ready string
	err := a.db.QueryRow(`SELECT t.payload_json, t.queued_at, i.received_at, t.ready_after
		FROM turns t JOIN tasks ON tasks.id=t.task_id
		JOIN inbox i ON i.delivery_id=json_extract(t.payload_json,'$.delivery_id')
		WHERE tasks.repo_id=? AND t.dedup_key=? AND t.mode=? AND t.status='QUEUED'
		AND i.processed_at IS NOT NULL AND t.dispatched_at IS NULL AND t.deadline_at IS NULL`,
		repo, key, mode).Scan(&payload, &queued, &received, &ready)
	if err != nil {
		a.t.Fatalf("repo %d %s %s: %v", repo, key, mode, err)
	}
	start := queued
	if delay != 0 {
		start = received
	}
	from, err := time.Parse(time.RFC3339Nano, start)
	if err != nil {
		a.t.Fatal(err)
	}
	at, err := time.Parse(time.RFC3339Nano, ready)
	if err != nil || !at.Equal(from.Add(delay)) {
		a.t.Fatalf("%s ready at %s, want %s", key, ready, from.Add(delay))
	}
	var event github.Event
	if err := json.Unmarshal(payload, &event); err != nil || event.RepoID != repo {
		a.t.Fatalf("%s: invalid payload %s, %v", key, payload, err)
	}
	return event
}

func TestRoutingRequiresActiveOrganizationMembership(t *testing.T) {
	api := testgithub.New(t)
	api.SetRoute("repositories/12", strings.Replace(testgithub.Upstream, "private", "public", 1))
	api.SetRoute("user/repos/1", `[{"id":12}]`)
	api.SetRoute("repos/helper/current", "missing")
	api.SetRoute("orgs/org/memberships/outsider", "missing")
	app := openRoutingApp(t, filepath.Join(t.TempDir(), "state.db"), api)
	if err := app.state.WithTx(t.Context(), func(tx *store.Tx) error {
		issue := github.Event{EventType: "issues", Action: "assigned", RepoID: 12, IssueNumber: 2,
			RepoFullName: "org/current", BaseRef: "trunk"}
		task, err := tx.CreateTask(t.Context(), issue, 44, "configured", time.Now())
		if err != nil {
			return err
		}
		return tx.LinkPR(t.Context(), task.ID, 7, time.Now())
	}); err != nil {
		t.Fatal(err)
	}
	app.exec("UPDATE tasks SET state='DORMANT', generation=2")
	drain := func() {
		t.Helper()
		if err := app.owner.Drain(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	for _, event := range []struct{ id, kind, fields string }{
		{"assign", "issues", issueAssigned(1)},
		{"reassign", "issues", issueAssigned(2)},
		{"review", "pull_request", strings.Replace(reviewRequest, `"number":7`, `"number":8`, 1)},
		{"review-feedback", "pull_request_review", submittedReview},
		{"inline-feedback", "pull_request_review_comment", inline},
		{"mention", "issue_comment", mention},
	} {
		app.post(project, event.id, event.kind, strings.ReplaceAll(event.fields, "maintainer", "outsider"), 202)
	}
	drain()
	app.count(6, "SELECT count(*) FROM inbox WHERE processed_at IS NOT NULL AND json_extract(routing_json,'$.phase')='blocked'")
	app.count(1, "SELECT count(*) FROM tasks WHERE state='DORMANT'")
	app.count(1, "SELECT count(*) FROM tasks")
	app.count(0, "SELECT count(*) FROM turns")
	if slices.Contains(api.Calls, "repos/org/current/forks") {
		t.Fatal("nonmember assignment requested a fork")
	}

	const membership = "orgs/org/memberships/maintainer"
	api.SetRoute(membership, strings.Replace(testgithub.Member, `"active"`, `"pending"`, 1))
	app.post(project, "pending", "issue_comment", mention, 202)
	drain()
	api.SetRoute(membership, testgithub.Member)
	app.post(project, "wrong-id", "issue_comment", strings.Replace(mention, `"id":123`, `"id":456`, 1), 202)
	app.post(project, "no-sender", "issue_comment", strings.Replace(mention, `"sender":{"login":"maintainer","id":123},`, "", 1), 202)
	drain()
	app.count(9, "SELECT count(*) FROM inbox WHERE processed_at IS NOT NULL AND json_extract(routing_json,'$.phase')='blocked'")
	app.count(0, "SELECT count(*) FROM turns")

	api.SetRoute(membership, "unavailable")
	app.post(project, "retry", "issue_comment", mention, 202)
	drain()
	app.count(1, "SELECT count(*) FROM inbox WHERE delivery_id='retry' AND processed_at IS NULL")
	app.count(0, "SELECT count(*) FROM turns")
	api.SetRoute(membership, testgithub.Member)
	// Make the scheduled retry due without sleeping.
	app.exec("UPDATE inbox SET retry_after=NULL WHERE delivery_id='retry'")
	drain()
	app.turn(12, "retry", "CODE", 0)
	app.count(1, "SELECT count(*) FROM turns")
}

func TestRoutingReplayAndPRClosure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		api := testgithub.New(t)
		api.SetRoute("repositories/13", strings.NewReplacer(`"id":12`, `"id":13`, "current", "other").Replace(testgithub.Upstream))
		app := openRoutingApp(t, filepath.Join(t.TempDir(), "state.db"), api)
		app.start()
		app.post(project, "assignment", "issues", issueAssigned(1), 202)
		app.post(project, "assignment", "issues", issueAssigned(1), 200)
		app.turn(12, "assignment", "CODE", 0)
		var taskID string
		if err := app.db.QueryRow("SELECT id FROM tasks WHERE repo_id=12 AND issue_number=1").Scan(&taskID); err != nil {
			t.Fatal(err)
		}
		// Simulate publication and later inactivity before the next mention.
		if err := app.state.WithTx(t.Context(), func(tx *store.Tx) error {
			return tx.LinkPR(t.Context(), taskID, 7, time.Now())
		}); err != nil {
			t.Fatal(err)
		}
		app.exec("UPDATE turns SET status='COMPLETED',finished_at=queued_at WHERE task_id=?", taskID)
		app.exec("UPDATE tasks SET state='DORMANT',generation=2 WHERE id=?", taskID)
		app.post(otherProject, "review", "pull_request", reviewRequest, 202)
		app.post(otherProject, "reply", "issue_comment", mention, 202)
		app.post(otherProject, "thread", "pull_request_review_comment", strings.Replace(inline, "Please", "@helper please", 1), 202)
		app.post(otherProject, "self", "issue_comment", strings.ReplaceAll(mention, "maintainer", "HELPER"), 200)
		app.post(otherProject, "other-reviewer", "pull_request", strings.Replace(reviewRequest, "HELPER", "someone", 1), 202)
		app.post(project, "other-assignee", "issues", strings.Replace(issueAssigned(1), "helper", "someone", 1), 202)
		app.count(0, "SELECT count(*) FROM inbox WHERE delivery_id='self'")
		app.count(2, "SELECT count(*) FROM inbox WHERE delivery_id IN ('other-reviewer','other-assignee') AND processed_at IS NOT NULL")
		app.turn(13, "review", "REVIEW", 0)
		app.turn(13, "reply", "REPLY", 0)
		thread := app.turn(13, "thread", "REPLY", 0)
		if thread.Comment == nil || thread.Comment.ThreadRootID != 30 || thread.Comment.ID != 31 {
			t.Fatalf("lost thread target: %+v", thread.Comment)
		}

		const renamed = `{"id":12,"full_name":"org/renamed"}`
		app.post(renamed, "mention", "issue_comment", mention, 202)
		app.post(renamed, "inline", "pull_request_review_comment", inline, 202)
		time.Sleep(time.Second)
		app.post(renamed, "submitted", "pull_request_review", submittedReview, 202)
		app.post(renamed, "inline", "pull_request_review_comment", inline, 200)
		app.turn(12, "mention", "CODE", 0)
		feedback := app.turn(12, "review:81", "CODE", config.DefaultReviewCoalesceWindow)
		if feedback.DeliveryID != "inline" || feedback.ReviewState != "changes_requested" || !slices.Equal(feedback.ReviewCommentIDs, []int64{31}) {
			t.Fatalf("missing merged review: %+v", feedback)
		}
		app.count(2, "SELECT count(*) FROM tasks")
		app.count(1, `SELECT count(*) FROM tasks WHERE id=? AND repo_id=12 AND repo_full_name='org/renamed'
			AND issue_number=1 AND pr_number=7 AND is_bot_authored_pr=1 AND fork_repo_id=44 AND branch_name='mylca/issue-1'
			AND state='DORMANT' AND generation=2 AND sprite_name IS NULL`, taskID)
		app.count(1, "SELECT count(*) FROM tasks WHERE repo_id=13 AND pr_number=7 AND repo_full_name='org/other' AND issue_number IS NULL")
		app.count(6, "SELECT count(*) FROM turns")
		app.count(1, "SELECT count(*) FROM turns WHERE mode='REVIEW'")

		app.post(renamed, "workflow", "workflow_run", `"action":"completed","workflow_run":{"id":70,"event":"pull_request"}`, 202)
		const closure = `"action":"closed","sender":{"login":"helper"},"pull_request":{"number":7}`
		app.post(renamed, "close", "pull_request", closure, 202)
		app.post(renamed, "close", "pull_request", closure, 200)
		app.post(renamed, "late", "issue_comment", strings.Replace(mention, `"id":20`, `"id":21`, 1), 202)
		app.count(2, "SELECT count(*) FROM tasks")
		app.count(1, "SELECT count(*) FROM tasks WHERE id=? AND state='DESTROYED' AND destroy_reason='PR_CLOSED'", taskID)
		app.count(2, "SELECT count(*) FROM turns WHERE task_id=? AND status='SUPERSEDED' AND error_message='PR_CLOSED'", taskID)
		app.count(1, "SELECT count(*) FROM turns WHERE task_id=? AND status='COMPLETED'", taskID)
		app.count(3, "SELECT count(*) FROM turns WHERE status='QUEUED' AND task_id<>?", taskID)
		app.count(6, "SELECT count(*) FROM turns")
		app.count(2, "SELECT count(*) FROM inbox WHERE delivery_id IN ('close','late') AND processed_at IS NOT NULL")
		app.count(1, "SELECT count(*) FROM inbox WHERE processed_at IS NULL AND delivery_id='workflow'")
		app.count(1, "SELECT count(*) FROM inbox WHERE processed_at IS NULL")
	})
}

func TestRoutingForkAcrossRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "state.db")
		api := testgithub.New(t)
		app := openRoutingApp(t, path, api)
		app.start()

		api.SetRoute("repositories/12", "missing")
		app.post(project, "no-access", "issues", issueAssigned(1), 202)
		api.SetRoute("repositories/12", testgithub.Upstream)
		api.SetRoute("repos/helper/current", strings.Replace(testgithub.Fork, `"id":12`, `"id":99`, 1))
		app.post(project, "wrong-parent", "issues", issueAssigned(1), 202)
		app.count(2, `SELECT count(*) FROM inbox WHERE processed_at IS NOT NULL AND json_extract(routing_json,'$.phase')='blocked'`)
		app.count(0, "SELECT count(*) FROM tasks")
		app.count(0, "SELECT count(*) FROM turns")

		api.SetRoute("repos/helper/current", "missing")
		app.post(project, "first", "issues", issueAssigned(1), 202)
		const pending = `SELECT count(*) FROM inbox WHERE processed_at IS NULL AND retry_after IS NOT NULL
			AND json_extract(routing_json,'$.phase')='accepted' AND json_extract(routing_json,'$.destination')='helper/current'`
		app.count(1, pending)
		app.close()
		before := len(api.Calls)
		app = openRoutingApp(t, path, api)
		app.start()
		if len(api.Calls) != before {
			t.Fatalf("retried before due on restart: %v", api.Calls[before:])
		}
		app.post(project, "second", "issues", issueAssigned(2), 202)
		app.post(project, "unrelated", "pull_request", reviewRequest, 202)
		app.count(2, pending)
		app.turn(12, "unrelated", "REVIEW", 0)

		// Let the owner wake itself, first with no fork and then with an unreadable commit.
		time.Sleep(time.Second)
		synctest.Wait()
		api.SetRoute("repos/helper/current", testgithub.Fork)
		api.SetRoute("repos/HELPER/current/git/commits/abc", "missing")
		time.Sleep(2 * time.Second)
		synctest.Wait()
		app.count(0, "SELECT count(*) FROM tasks WHERE issue_number IS NOT NULL")
		app.count(0, "SELECT count(*) FROM turns WHERE mode='CODE'")
		api.SetRoute("repos/HELPER/current/git/commits/abc", `{"sha":"abc"}`)
		time.Sleep(4 * time.Second)
		synctest.Wait()
		app.turn(12, "first", "CODE", 0)
		app.turn(12, "second", "CODE", 0)
		app.count(2, "SELECT count(*) FROM tasks WHERE fork_repo_id=44 AND issue_number IN (1,2)")
		app.count(3, "SELECT count(*) FROM turns")
		app.count(0, "SELECT count(*) FROM inbox WHERE processed_at IS NULL")
		checkSingleForkRequest(t, api)
	})
}

func checkSingleForkRequest(t *testing.T, api *testgithub.Gateway) {
	t.Helper()
	var requests int
	for _, call := range api.Calls {
		if call == "repos/org/current/forks" {
			requests++
		}
	}
	if requests != 1 {
		t.Fatalf("got %d fork requests, want one: %v", requests, api.Calls)
	}
}

func TestRoutingForkFailures(t *testing.T) {
	for _, tc := range []struct {
		name, phase string
		status      int
	}{
		{"lost response", "ambiguous", 0},
		{"policy denial", "blocked", 403},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				api := testgithub.New(t)
				api.PostStatus = tc.status
				api.SetRoute("repos/helper/current", "missing")
				app := openRoutingApp(t, filepath.Join(t.TempDir(), "state.db"), api)
				app.start()
				app.post(project, "request", "issues", issueAssigned(1), 202)
				app.count(1, `SELECT count(*) FROM inbox WHERE json_extract(routing_json,'$.phase')=?
					AND (processed_at IS NOT NULL)=?`, tc.phase, tc.status == 403)
				app.count(0, "SELECT count(*) FROM tasks")
				app.count(0, "SELECT count(*) FROM turns")
				api.SetRoute("repos/helper/current", testgithub.Fork)
				time.Sleep(time.Minute)
				synctest.Wait()
				if tc.status == 403 {
					app.count(0, "SELECT count(*) FROM turns")
				} else {
					app.turn(12, "request", "CODE", 0)
					app.count(1, "SELECT count(*) FROM turns")
				}
				checkSingleForkRequest(t, api)
			})
		})
	}
}

func TestRoutingPublicGrants(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		api := testgithub.New(t)
		public := strings.Replace(testgithub.Upstream, "private", "public", 1)
		fork := strings.Replace(testgithub.Fork, "private", "public", 1)
		api.SetRoute("repositories/12", public)
		api.SetRoute("repos/helper/current", fork)
		api.SetRoute("repositories/44", fork)
		app := openRoutingApp(t, filepath.Join(t.TempDir(), "state.db"), api)
		app.start()
		requestBoth := func(repo, stage string) {
			t.Helper()
			app.post(repo, stage+"-code", "issues", issueAssigned(1), 202)
			app.post(repo, stage+"-review", "pull_request", reviewRequest, 202)
		}
		api.SetRoute("user/repos/1", "[]")
		requestBoth(project, "readable")
		app.count(0, "SELECT count(*) FROM tasks")
		app.count(0, "SELECT count(*) FROM turns")

		api.SetRoute("user/repos/1", `[{"id":12}]`)
		requestBoth(project, "granted")
		app.turn(12, "granted-code", "CODE", 0)
		app.turn(12, "granted-review", "REVIEW", 0)

		api.SetRoute("user/repos/1", "[]")
		requestBoth(project, "revoked")
		api.SetRoute("user/repos/1", `[{"id":13}]`)
		api.SetRoute("repositories/13", strings.NewReplacer(`"id":12`, `"id":13`, `"id":42`, `"id":43`, "current", "other").Replace(public))
		requestBoth(otherProject, "foreign-owner")
		app.count(6, `SELECT count(*) FROM inbox WHERE processed_at IS NOT NULL AND json_extract(routing_json,'$.phase')='blocked'`)
		app.count(2, "SELECT count(*) FROM tasks")
		app.count(2, "SELECT count(*) FROM turns")
	})
}

func TestRoutingCrashRecovery(t *testing.T) {
	const crashExit = 77
	const childDB = "MYLCA_TEST_ROUTING_CRASH_DB"
	if path := os.Getenv(childDB); path != "" {
		// Stop inside the actual routing transaction, bypassing deferred rollback
		// and connection cleanup. Register the function only in this process.
		sqlite.MustRegisterScalarFunction("interrupt_routing", 0, func(*sqlite.FunctionContext, []driver.Value) (driver.Value, error) {
			os.Exit(crashExit)
			return nil, nil
		})
		app := openRoutingApp(t, path, testgithub.New(t))
		app.exec(`CREATE TRIGGER interrupt_turn AFTER INSERT ON turns WHEN NEW.dedup_key='interrupted'
			BEGIN SELECT interrupt_routing(); END`)
		if err := app.owner.Drain(t.Context()); err != nil {
			t.Fatal(err)
		}
		t.Fatal("routing returned without inserting the turn")
	}

	path := filepath.Join(t.TempDir(), "state.db")
	api := testgithub.New(t)
	app := openRoutingApp(t, path, api)
	app.post(project, "already", "pull_request", reviewRequest, 202)
	if err := app.owner.Drain(t.Context()); err != nil {
		t.Fatal(err)
	}
	var turnID, processed string
	if err := app.db.QueryRow(`SELECT t.id,i.processed_at FROM turns t JOIN inbox i ON i.delivery_id=t.dedup_key
		WHERE i.delivery_id='already'`).Scan(&turnID, &processed); err != nil {
		t.Fatal(err)
	}
	app.post(project, "interrupted", "issues", issueAssigned(1), 202)
	app.close()

	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), bin, "-test.run=^TestRoutingCrashRecovery$")
	cmd.Env = append(os.Environ(), childDB+"="+path)
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != crashExit {
		t.Fatalf("expected exit after INSERT, got %v: %s", err, out)
	}

	app = openRoutingApp(t, path, api)
	app.count(1, "SELECT count(*) FROM tasks")
	app.count(1, "SELECT count(*) FROM turns")
	app.count(1, "SELECT count(*) FROM inbox WHERE delivery_id='interrupted' AND processed_at IS NULL")
	app.exec("DROP TRIGGER interrupt_turn")
	for range 2 {
		if err := app.owner.Drain(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	app.turn(12, "interrupted", "CODE", 0)
	app.count(2, "SELECT count(*) FROM tasks")
	app.count(2, "SELECT count(*) FROM turns")
	app.count(0, "SELECT count(*) FROM inbox WHERE processed_at IS NULL")
	app.count(1, `SELECT count(*) FROM turns t JOIN inbox i ON i.delivery_id=t.dedup_key
		WHERE i.delivery_id='already' AND t.id=? AND i.processed_at=?`, turnID, processed)
}
