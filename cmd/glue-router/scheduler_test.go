package main

import (
	"database/sql"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/scheduler"
	"github.com/dkh/mylca/internal/store"
)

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
		owner := scheduler.New(state, cfg.GitHubBotLogin)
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
			"action":"created","issue":{"number":7,"pull_request":{"url":"https://example.test/pr/7"}},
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
