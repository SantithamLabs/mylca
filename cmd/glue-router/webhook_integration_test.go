//go:build integration

package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/store"
)

type webhookServer struct {
	server *httptest.Server
	db     *sql.DB
	wake   <-chan struct{}
	stop   func()
}

func startWebhookServer(t testing.TB, path string) *webhookServer {
	t.Helper()
	state, err := store.Open(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}

	// Observe committed state through a separate connection, as the scheduler would.
	db, err := sql.Open("sqlite", path)
	if err != nil {
		state.Close()
		t.Fatal(err)
	}
	wake := make(chan struct{}, 1)
	server := httptest.NewServer(newPublicHandler(testConfig(), state.RecordDelivery, wake, log.Default()))
	server.Client().Timeout = 10 * time.Second
	stop := sync.OnceFunc(func() {
		server.Close()
		if err := db.Close(); err != nil {
			t.Error(err)
		}
		if err := state.Close(); err != nil {
			t.Error(err)
		}
	})
	t.Cleanup(stop)
	return &webhookServer{server: server, db: db, wake: wake, stop: stop}
}

func (s *webhookServer) post(headers http.Header, body string) (int, error) {
	req, err := http.NewRequest(http.MethodPost, s.server.URL+"/webhooks/github", strings.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header = headers.Clone()
	resp, err := s.server.Client().Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	_, err = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, err
}

func (s *webhookServer) requireStatus(t testing.TB, headers http.Header, body string, want int) {
	t.Helper()
	status, err := s.post(headers, body)
	if err != nil || status != want {
		t.Fatalf("delivery %q: status = %d, err = %v, want %d", headers.Get("X-GitHub-Delivery"), status, err, want)
	}
}

func (s *webhookServer) requirePending(t *testing.T, rows, wakes int) {
	t.Helper()
	var total, processed int
	if err := s.db.QueryRowContext(t.Context(), "SELECT count(*), count(processed_at) FROM inbox").Scan(&total, &processed); err != nil {
		t.Fatal(err)
	}
	if total != rows || processed != 0 || len(s.wake) != wakes {
		t.Fatalf("inbox rows = %d (%d processed), wakes = %d, want %d pending rows and %d wakes", total, processed, len(s.wake), rows, wakes)
	}
}

func TestWebhookCommitBeforeWakeAndResponse(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.db")
	state, err := store.Open(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()
	reader, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()

	wake := make(chan struct{}, 1)
	response := httptest.NewRecorder()
	response.Code = 0
	record := func(ctx context.Context, event github.Event, received time.Time) (bool, error) {
		if response.Code != 0 || len(wake) != 0 {
			t.Fatal("response or scheduler wake before commit")
		}
		return state.RecordDelivery(ctx, event, received)
	}
	handler := newPublicHandler(testConfig(), record, wake, log.Default())
	handler.ServeHTTP(response, webhookRequest("delivery-1", assignment))
	if response.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", response.Code)
	}
	select {
	case <-wake:
		var number int
		err := reader.QueryRowContext(t.Context(), `SELECT json_extract(payload_json, '$.issue_number')
			FROM inbox WHERE delivery_id = 'delivery-1' AND processed_at IS NULL`).Scan(&number)
		if err != nil || number != 7 {
			t.Fatalf("pending issue at wake = %d, err = %v", number, err)
		}
	default:
		t.Fatal("missing scheduler wake")
	}

	response = httptest.NewRecorder()
	response.Code = 0
	handler.ServeHTTP(response, webhookRequest("delivery-1", assignment))
	if response.Code != http.StatusOK || len(wake) != 0 {
		t.Errorf("duplicate status = %d, wakes = %d, want 200 and no wake", response.Code, len(wake))
	}
}

func TestWebhookConcurrentRedeliveryAndMissedWake(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.db")
	headers := webhookHeaders("concurrent-assignment", "issues", assignment)
	s := startWebhookServer(t, path)
	const copies = 12
	var statuses [copies]int
	var group sync.WaitGroup
	start := make(chan struct{})
	for i := range copies {
		group.Go(func() {
			<-start
			status, err := s.post(headers, assignment)
			if err != nil {
				t.Errorf("copy %d: %v", i, err)
			}
			statuses[i] = status
		})
	}
	close(start)
	group.Wait()

	accepted := 0
	for _, status := range statuses {
		switch status {
		case http.StatusAccepted:
			accepted++
		case http.StatusOK:
		default:
			t.Fatalf("unexpected response in %v", statuses)
		}
	}
	if accepted != 1 {
		t.Fatalf("want one 202 and %d duplicates, got %v", copies-1, statuses)
	}
	s.requirePending(t, 1, 1)

	// Lose the buffered wake before the scheduler can receive it.
	s.stop()
	s = startWebhookServer(t, path)
	s.requirePending(t, 1, 0)
	var payload string
	err := s.db.QueryRowContext(t.Context(), `SELECT payload_json FROM inbox
		WHERE delivery_id = 'concurrent-assignment' AND processed_at IS NULL AND retry_after IS NULL`).Scan(&payload)
	if err != nil {
		t.Fatal(err)
	}
	var event github.Event
	if err := json.Unmarshal([]byte(payload), &event); err != nil {
		t.Fatal(err)
	}
	if event.DeliveryID != "concurrent-assignment" || event.EventType != "issues" || event.Action != "assigned" ||
		event.RepoID != 123 || event.RepoFullName != "org/project" || event.IssueNumber != 7 ||
		event.Assignee == nil || event.Assignee.Login != "dev-helper" || strings.Contains(payload, "private issue text") {
		t.Fatal("recovered assignment did not match the normalized fixture")
	}
	s.requireStatus(t, headers, assignment, http.StatusOK)
	s.requirePending(t, 1, 0)
}

func TestWebhookFilteringAndStorageRetry(t *testing.T) {
	s := startWebhookServer(t, filepath.Join(t.TempDir(), "state.db"))
	s.requireStatus(t, webhookHeaders("tampered", "issues", assignment), assignment+"\n", http.StatusUnauthorized)
	outside := strings.Replace(assignment, `"id":42`, `"id":43`, 1)
	s.requireStatus(t, webhookHeaders("outside", "issues", outside), outside, http.StatusOK)
	s.requirePending(t, 0, 0)

	// Repository access is a scheduler decision. Intake has no bot credentials.
	body := strings.Replace(assignment, `"id":123`, `"id":123,"permissions":{"pull":false,"push":false}`, 1)
	headers := webhookHeaders("retry", "issues", body)
	if _, err := s.db.ExecContext(t.Context(), `CREATE TRIGGER fail_write BEFORE INSERT ON inbox
		BEGIN SELECT RAISE(ABORT, 'simulated storage failure'); END`); err != nil {
		t.Fatal(err)
	}
	s.requireStatus(t, headers, body, http.StatusServiceUnavailable)
	s.requirePending(t, 0, 0)
	if _, err := s.db.ExecContext(t.Context(), "DROP TRIGGER fail_write"); err != nil {
		t.Fatal(err)
	}
	s.requireStatus(t, headers, body, http.StatusAccepted)
	s.requirePending(t, 1, 1)
}

func TestWebhookClosureSurvivesRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.db")
	s := startWebhookServer(t, path)
	const seed = `
		INSERT INTO tasks (id, repo_id, repo_full_name, pr_number, pr_base_ref, model_alias, state,
			generation, sprite_name, created_at, updated_at, last_active_at)
		VALUES ('task', 123, 'org/project', 11, 'main', 'test', 'ACTIVE', 3, 'wk-123-11-g3', ?1, ?1, ?1);
		INSERT INTO turns (id, task_id, dedup_key, trigger_type, mode, payload_json, status, queued_at, ready_after)
		VALUES ('queued', 'task', 'new', 'issue_comment', 'REPLY', '{}', 'QUEUED', ?1, ?1),
		       ('running', 'task', 'old', 'pull_request', 'REVIEW', '{}', 'RUNNING', ?1, ?1);`
	if _, err := s.db.ExecContext(t.Context(), seed, "2026-12-01T00:00:00.000000000Z"); err != nil {
		t.Fatal(err)
	}
	const closure = `{"action":"closed","organization":{"id":42},"sender":{"login":"dev-helper"},
		"repository":{"id":123,"full_name":"org/project"},"pull_request":{"number":11,"merged":true}}`
	s.requireStatus(t, webhookHeaders("closure", "pull_request", closure), closure, http.StatusAccepted)
	s.requirePending(t, 1, 1)
	requireClosedPR(t, s.db)

	s.stop()
	s = startWebhookServer(t, path)
	s.requirePending(t, 1, 0)
	requireClosedPR(t, s.db)
}

func requireClosedPR(t *testing.T, db *sql.DB) {
	t.Helper()
	var count int
	err := db.QueryRowContext(t.Context(), `SELECT count(*) FROM tasks
		JOIN turns AS queued ON queued.task_id = tasks.id AND queued.id = 'queued'
		JOIN turns AS running ON running.task_id = tasks.id AND running.id = 'running'
		WHERE tasks.id = 'task' AND tasks.state = 'DESTROYED' AND tasks.destroy_reason = 'PR_CLOSED'
		  AND tasks.generation = 3 AND tasks.sprite_name = 'wk-123-11-g3'
		  AND queued.status = 'SUPERSEDED' AND queued.finished_at IS NOT NULL
		  AND running.status = 'RUNNING' AND running.finished_at IS NULL AND running.error_message = 'PR_CLOSED'`).Scan(&count)
	if err != nil || count != 1 {
		t.Fatalf("expected closed task with cleanup identity, superseded queue and pending cancellation, got %d matches, err = %v", count, err)
	}
}

func BenchmarkWebhookWarm(b *testing.B) {
	s := startWebhookServer(b, filepath.Join(b.TempDir(), "state.db"))
	headers := webhookHeaders("warmup", "issues", assignment)
	s.requireStatus(b, headers, assignment, http.StatusAccepted)
	// Leave the wake pending to exercise acknowledgement with a sleeping scheduler.

	var slowest time.Duration
	var overTarget int
	for i := 0; b.Loop(); i++ {
		headers.Set("X-GitHub-Delivery", strconv.Itoa(i))
		start := time.Now()
		status, err := s.post(headers, assignment)
		elapsed := time.Since(start)
		if err != nil || status != http.StatusAccepted {
			b.Fatalf("status = %d, err = %v, want 202", status, err)
		}
		slowest = max(slowest, elapsed)
		if elapsed >= 100*time.Millisecond {
			overTarget++
		}
	}
	b.ReportMetric(float64(slowest)/float64(time.Millisecond), "max-ms")
	b.ReportMetric(float64(overTarget), "at-or-over-100ms")
}
