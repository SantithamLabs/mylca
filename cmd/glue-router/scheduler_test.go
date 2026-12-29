//go:build integration

package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/dkh/mylca/internal/connectors"
	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/scheduler"
	"github.com/dkh/mylca/internal/store"
	"github.com/dkh/mylca/internal/testgithub"
)

func commentScheduler(t *testing.T, state *store.Store) *scheduler.Scheduler {
	t.Helper()
	api := testgithub.New(t)
	api.Config.GitHubBotLogin = testConfig().GitHubBotLogin
	api.SetRoute("user", `{"login":"dev-helper","id":99}`)
	api.SetRoute("repositories/123", strings.Replace(testgithub.Upstream, `"id":12`, `"id":123`, 1))
	return scheduler.NewWithGateway(state, api.Config, connectors.Gateway{Transport: api})
}

func TestWebhookWakeDrainsPastDeferredWorkflow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "state.db")
		state, err := store.Open(t.Context(), path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { state.Close() })
		reader, err := sql.Open("sqlite", path)
		if err != nil {
			t.Fatal(err)
		}
		defer reader.Close()

		pr := github.Event{EventType: "pull_request", Action: "review_requested",
			RepoID: 123, RepoFullName: "org/project", PRNumber: 7, BaseRef: "main"}
		if err := state.WithTx(t.Context(), func(tx *store.Tx) error {
			_, err := tx.CreateTask(t.Context(), pr, 0, "test-model", time.Now())
			return err
		}); err != nil {
			t.Fatal(err)
		}

		cfg := testConfig()
		logger := log.New(io.Discard, "", 0)
		wake := make(chan struct{}, 1)
		handler := newPublicHandler(cfg, state.RecordDelivery, wake, logger)
		owner := commentScheduler(t, state)
		done := make(chan struct{})
		go func() {
			defer close(done)
			owner.Run(t.Context(), wake, logger)
		}()
		synctest.Wait()
		post := func(id, eventType, body string) {
			t.Helper()
			req := webhookRequest(id, body)
			req.Header = webhookHeaders(id, eventType, body)
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, req)
			if response.Code != http.StatusAccepted {
				t.Fatalf("%s: status %d", id, response.Code)
			}
		}
		post("workflow", "workflow_run", `{
			"organization":{"id":42},"repository":{"id":123,"full_name":"org/project"},
			"action":"completed","workflow_run":{"id":50,"event":"pull_request"}}`)
		post("ignored", "issues", strings.Replace(assignment, "dev-helper", "someone-else", 1))
		post("mention", "issue_comment", `{
			"organization":{"id":42},"repository":{"id":123,"full_name":"org/project"},
			"action":"created","sender":{"login":"maintainer","id":123},"issue":{"number":7,"pull_request":{"url":"https://example.test/pr/7"}},
			"comment":{"id":51,"body":"@dev-helper please explain"}}`)
		// A SQLite writer may be sleeping in its busy handler. Wait for the
		// owner to finish the last buffered wake before checking committed rows.
		close(wake)
		<-done
		var pending, turn string
		if err := reader.QueryRow("SELECT delivery_id FROM inbox WHERE processed_at IS NULL").Scan(&pending); err != nil || pending != "workflow" {
			t.Fatalf("pending delivery = %q, %v", pending, err)
		}
		var processed int
		if err := reader.QueryRow("SELECT count(*) FROM inbox WHERE processed_at IS NOT NULL").Scan(&processed); err != nil || processed != 2 {
			t.Fatalf("processed = %d, %v", processed, err)
		}
		if err := reader.QueryRow("SELECT dedup_key FROM turns WHERE mode = 'REPLY' AND status = 'QUEUED'").Scan(&turn); err != nil || turn != "mention" {
			t.Fatalf("queued reply = %q, %v", turn, err)
		}
	})
}

func TestWebhookPRComments(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "state.db")
	state, err := store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	target := github.Event{RepoID: 123, RepoFullName: "org/project", BaseRef: "main"}
	err = state.WithTx(ctx, func(tx *store.Tx) error {
		issue := target
		issue.EventType, issue.Action, issue.IssueNumber = "issues", "assigned", 5
		bot, err := tx.CreateTask(ctx, issue, 456, "chosen", time.Now())
		if err != nil {
			return err
		}
		if err := tx.LinkPR(ctx, bot.ID, 7, time.Now()); err != nil {
			return err
		}
		pr := target
		pr.EventType, pr.Action, pr.PRNumber = "pull_request", "review_requested", 8
		_, err = tx.CreateTask(ctx, pr, 0, "chosen", time.Now())
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("UPDATE tasks SET state='DORMANT', generation=2"); err != nil {
		t.Fatal(err)
	}

	cfg := testConfig()
	handler := newPublicHandler(cfg, state.RecordDelivery, make(chan struct{}, 1), log.Default())
	owner := commentScheduler(t, state)
	post := func(id, eventType, fields string, want int) {
		t.Helper()
		body := fmt.Sprintf(`{"organization":{"id":42},"repository":{"id":123,"full_name":"org/project"},
			"sender":{"login":"maintainer","id":123},"action":"created",%s}`, fields)
		req := webhookRequest(id, body)
		req.Header = webhookHeaders(id, eventType, body)
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, req)
		if res.Code != want {
			t.Fatalf("%s: status %d, want %d", id, res.Code, want)
		}
	}
	const general = "issue_comment"
	const inline = "pull_request_review_comment"
	const botMention = `"issue":{"number":7,"pull_request":{}},"comment":{"id":20,
		"user":{"login":"author","id":321},"body":"@DEV-HELPER /model requested"}`
	const reply = `"pull_request":{"number":8},"comment":{"id":22,"in_reply_to_id":10,"body":"@dev-helper explain"}`
	post("code", general, botMention, 202)
	post("reply", general, `"issue":{"number":8,"pull_request":{}},"comment":{"id":21,"body":"@dev-helper review"}`, 202)
	post("first", inline, reply, 202)
	post("second", inline, `"pull_request":{"number":8},"comment":{"id":23,"in_reply_to_id":10,"body":"@dev-helper clarify"}`, 202)
	post("issue", general, `"issue":{"number":5},"comment":{"id":24,"body":"@dev-helper"}`, 202)
	post("unknown", general, `"issue":{"number":9,"pull_request":{}},"comment":{"id":25,"body":"@dev-helper"}`, 202)
	post("no-mention", general, `"issue":{"number":7,"pull_request":{}},"comment":{"id":26,"body":"/model other"}`, 202)
	post("top-level", inline, `"pull_request":{"number":8},"comment":{"id":27,"body":"@dev-helper"}`, 202)
	post("no-inline-mention", inline, `"pull_request":{"number":8},"comment":{"id":28,"in_reply_to_id":10,"body":"thanks"}`, 202)
	post("unknown-thread", inline, `"pull_request":{"number":9},"comment":{"id":29,"in_reply_to_id":10,"body":"@dev-helper"}`, 202)
	post("feedback", inline, `"pull_request":{"number":7},"comment":{"id":30,"in_reply_to_id":11,"body":"@dev-helper fix"}`, 202)
	if err := owner.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	post("code", general, botMention, 200)
	post("first", inline, reply, 200)
	if err := owner.Drain(ctx); err != nil {
		t.Fatal(err)
	}

	checkCount := func(want int, query string) {
		t.Helper()
		var got int
		if err := db.QueryRow(query).Scan(&got); err != nil || got != want {
			t.Fatalf("%s = %d, %v, want %d", query, got, err, want)
		}
	}
	checkCount(2, "SELECT count(*) FROM tasks")
	checkCount(2, "SELECT count(*) FROM tasks WHERE model_alias='chosen' AND state='DORMANT' AND generation=2 AND sprite_name IS NULL")
	checkCount(11, "SELECT count(*) FROM inbox WHERE processed_at IS NOT NULL")
	checkCount(5, "SELECT count(*) FROM turns")
	for _, want := range []struct {
		key, delivery, mode string
		pr                  int
		comment, root       int64
	}{
		{"code", "code", "CODE", 7, 20, 0},
		{"reply", "reply", "REPLY", 8, 21, 0},
		{"first", "first", "REPLY", 8, 22, 10},
		{"second", "second", "REPLY", 8, 23, 10},
		{"comment:30", "feedback", "CODE", 7, 30, 11},
	} {
		var payload []byte
		err := db.QueryRow(`SELECT payload_json FROM turns JOIN tasks ON tasks.id=turns.task_id
			WHERE dedup_key=? AND mode=? AND pr_number=? AND status='QUEUED' AND ready_after=queued_at`,
			want.key, want.mode, want.pr).Scan(&payload)
		if err != nil {
			t.Fatalf("%s: %v", want.key, err)
		}
		var event github.Event
		if err := json.Unmarshal(payload, &event); err != nil {
			t.Fatal(err)
		}
		c := event.Comment
		if event.DeliveryID != want.delivery || event.PRNumber != want.pr || c == nil || c.ID != want.comment || c.ThreadRootID != want.root {
			t.Fatalf("%s: unexpected comment target %s", want.key, payload)
		}
		if want.key == "code" && (event.ForkRepoID != 456 || c.RequestedModel != "requested" ||
			c.Author == nil || c.Author.Login != "author" || c.Author.ID != 321) {
			t.Fatalf("unexpected coding request %s", payload)
		}
	}
}
