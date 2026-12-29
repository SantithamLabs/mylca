//go:build integration

package scheduler

import (
	"context"
	"database/sql"
	"io"
	"log"
	"path/filepath"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/store"
)

func openScheduler(t *testing.T, path string) (*Scheduler, *sql.DB) {
	t.Helper()
	state, err := store.Open(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { state.Close() })
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return New(state, config.Config{GitHubBotLogin: "helper"}), db
}

func assignment(id string, number int) github.Event {
	return github.Event{
		DeliveryID: id, EventType: "issues", Action: "assigned",
		RepoID: 12, RepoFullName: "org/repo", IssueNumber: number, BaseRef: "main",
		Assignee: &github.User{Login: "helper"}, Sender: member(),
	}
}

func member() *github.User {
	return &github.User{Login: "maintainer", ID: 123, Type: "User"}
}

func record(t *testing.T, s *Scheduler, event github.Event) {
	t.Helper()
	if ok, err := s.state.RecordDelivery(t.Context(), event, time.Now()); !ok || err != nil {
		t.Fatalf("record %s = %v, %v", event.DeliveryID, ok, err)
	}
}

func count(t *testing.T, db *sql.DB, want int, query string) {
	t.Helper()
	var got int
	if err := db.QueryRow(query).Scan(&got); err != nil || got != want {
		t.Fatalf("%s = %d, %v, want %d", query, got, err, want)
	}
}

func execute(t *testing.T, db *sql.DB, query string) {
	t.Helper()
	if _, err := db.Exec(query); err != nil {
		t.Fatal(err)
	}
}

func verified() decision {
	return decision{action: enqueue, mode: "CODE", forkRepoID: 44, defaultModel: "test-model"}
}

func runOwner(t *testing.T, s *Scheduler) chan struct{} {
	t.Helper()
	wake := make(chan struct{}, 1)
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	go s.Run(ctx, wake, log.New(io.Discard, "", 0))
	synctest.Wait()
	return wake
}

func TestStartupMissedWakeAndSerializedDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "state.db")
		s, _ := openScheduler(t, path)
		record(t, s, assignment("z-first", 1))
		if err := s.state.Close(); err != nil {
			t.Fatal(err)
		}
		s, db := openScheduler(t, path)
		block := make(chan struct{})
		var seen []string
		s.prepare = func(ctx context.Context, d store.Delivery, task store.Task) (decision, error) {
			seen = append(seen, d.Event.DeliveryID)
			if d.Event.DeliveryID == "z-first" {
				<-block
			}
			return verified(), nil
		}
		wake := runOwner(t, s)
		// While the first GitHub check is blocked, accept more deliveries and
		// submit both a wake and an overlapping sweep.
		record(t, s, assignment("a-second", 2))
		wake <- struct{}{}
		go func() {
			if err := s.Drain(t.Context()); err != nil {
				t.Error(err)
			}
		}()
		record(t, s, assignment("third", 3))
		synctest.Wait()
		if !slices.Equal(seen, []string{"z-first"}) {
			t.Fatalf("overlapping routing: %v", seen)
		}
		close(block)
		synctest.Wait()
		record(t, s, assignment("fourth", 4))
		wake <- struct{}{}
		synctest.Wait()
		if !slices.Equal(seen, []string{"z-first", "a-second", "third", "fourth"}) {
			t.Fatalf("routing order: %v", seen)
		}
		count(t, db, 4, "SELECT count(*) FROM inbox WHERE processed_at IS NOT NULL")
		count(t, db, 4, "SELECT count(*) FROM turns")
	})
}

func TestCommitFailureRetriesOnWake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, db := openScheduler(t, filepath.Join(t.TempDir(), "state.db"))
		// The task and turn inserts both succeed. Only COMMIT checks this FK.
		execute(t, db, `CREATE TABLE fault (id TEXT REFERENCES tasks(id) DEFERRABLE INITIALLY DEFERRED);
			CREATE TRIGGER fail_commit AFTER INSERT ON turns BEGIN
				INSERT INTO fault VALUES ('missing');
			END`)
		record(t, s, assignment("retry", 1))
		record(t, s, assignment("ignored", 2))
		s.prepare = func(ctx context.Context, d store.Delivery, task store.Task) (decision, error) {
			if d.Event.DeliveryID == "ignored" {
				return decision{action: ignore}, nil
			}
			return verified(), nil
		}
		wake := runOwner(t, s)
		count(t, db, 0, "SELECT count(*) FROM tasks")
		count(t, db, 0, "SELECT count(*) FROM turns")
		count(t, db, 1, "SELECT count(*) FROM inbox WHERE delivery_id = 'retry' AND processed_at IS NULL")
		count(t, db, 1, "SELECT count(*) FROM inbox WHERE processed_at IS NOT NULL")
		execute(t, db, "DROP TRIGGER fail_commit")
		wake <- struct{}{}
		synctest.Wait()
		count(t, db, 1, "SELECT count(*) FROM tasks")
		count(t, db, 1, "SELECT count(*) FROM turns")
		count(t, db, 2, "SELECT count(*) FROM inbox WHERE processed_at IS NOT NULL")
	})
}

func TestForkRetryRespectsRestartWakeAndSweep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "state.db")
		s, _ := openScheduler(t, path)
		record(t, s, assignment("pending", 1))
		record(t, s, assignment("ready", 2))
		const phase = `{"phase":"requested","destination":"helper/repo"}`
		calls := 0
		prepare := func(ctx context.Context, d store.Delivery, task store.Task) (decision, error) {
			if d.Event.DeliveryID == "ready" {
				return verified(), nil
			}
			calls++
			if calls == 1 {
				return decision{action: retryDelivery, routingJSON: phase}, nil
			}
			if d.RoutingJSON != phase || time.Now().Before(d.RetryAfter) {
				t.Errorf("premature or lost fork retry: %+v", d)
			}
			return verified(), nil
		}
		s.prepare = prepare
		if err := s.Drain(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := s.state.Close(); err != nil {
			t.Fatal(err)
		}
		s, db := openScheduler(t, path)
		s.prepare = prepare
		wake := runOwner(t, s)
		wake <- struct{}{}
		synctest.Wait()
		if err := s.Drain(t.Context()); err != nil {
			t.Fatal(err)
		}
		if calls != 1 {
			t.Fatalf("early attempts = %d", calls)
		}
		count(t, db, 1, "SELECT count(*) FROM turns WHERE dedup_key = 'ready'")
		time.Sleep(time.Second)
		synctest.Wait()
		count(t, db, 2, "SELECT count(*) FROM turns")
		count(t, db, 2, "SELECT count(*) FROM inbox WHERE processed_at IS NOT NULL AND retry_after IS NULL")
	})
}

func TestBoundedForkBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, db := openScheduler(t, filepath.Join(t.TempDir(), "state.db"))
		record(t, s, assignment("waiting", 1))
		start := time.Now()
		var attempts []time.Duration
		s.prepare = func(context.Context, store.Delivery, store.Task) (decision, error) {
			attempts = append(attempts, time.Since(start))
			return decision{action: retryDelivery}, nil
		}
		wake := runOwner(t, s)
		time.Sleep(time.Hour)
		synctest.Wait()
		if !slices.Equal(attempts, []time.Duration{0, time.Second, 3 * time.Second, 7 * time.Second, 15 * time.Second}) {
			t.Fatalf("fork checks at %v", attempts)
		}
		count(t, db, 1, "SELECT count(*) FROM inbox WHERE processed_at IS NULL AND retry_after IS NOT NULL")
		count(t, db, 0, "SELECT count(*) FROM tasks")
		wake <- struct{}{}
		synctest.Wait()
		if len(attempts) != 6 {
			t.Fatalf("wake did not resume pending fork: %v", attempts)
		}
	})
}

func TestClosureDuringRouting(t *testing.T) {
	s, db := openScheduler(t, filepath.Join(t.TempDir(), "state.db"))
	pr := github.Event{DeliveryID: "review", EventType: "pull_request", Action: "review_requested",
		RepoID: 12, RepoFullName: "org/repo", PRNumber: 7, BaseRef: "main"}
	err := s.state.WithTx(t.Context(), func(tx *store.Tx) error {
		_, err := tx.CreateTask(t.Context(), pr, 0, "test-model", time.Now())
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	execute(t, db, "UPDATE tasks SET state = 'ACTIVE', sprite_name = 'wk-12-7-g1', generation = 1")
	comment := pr
	comment.DeliveryID, comment.EventType, comment.Action = "comment", "issue_comment", "created"
	comment.Comment = &github.Comment{ID: 100, MentionsBot: true}
	record(t, s, comment)
	prepare := s.prepare
	s.prepare = func(ctx context.Context, d store.Delivery, task store.Task) (decision, error) {
		if d.Event.DeliveryID != "comment" || task.State != "ACTIVE" {
			t.Fatalf("unexpected preparation for %q, state %q", d.Event.DeliveryID, task.State)
		}
		plan, err := prepare(ctx, d, task)
		// No wake. The same drain must discover this new row and must never
		// call prepare for the closure.
		pr.DeliveryID, pr.Action = "closed", "closed"
		record(t, s, pr)
		return plan, err
	}
	if err := s.Drain(t.Context()); err == nil {
		t.Fatal("accepted a stale routing decision")
	}
	count(t, db, 1, "SELECT count(*) FROM inbox WHERE delivery_id = 'closed' AND processed_at IS NOT NULL")
	count(t, db, 1, "SELECT count(*) FROM inbox WHERE delivery_id = 'comment' AND processed_at IS NULL")
	s.prepare = prepare
	if err := s.Drain(t.Context()); err != nil {
		t.Fatal(err)
	}
	count(t, db, 2, "SELECT count(*) FROM inbox WHERE processed_at IS NOT NULL")
	count(t, db, 1, "SELECT count(*) FROM tasks WHERE state = 'DESTROYED' AND sprite_name = 'wk-12-7-g1'")
	count(t, db, 0, "SELECT count(*) FROM turns")
}

func TestRecheckDeliveryAndTaskBeforeRouting(t *testing.T) {
	for name, change := range map[string]string{
		"already processed": "UPDATE inbox SET processed_at = 'earlier'",
		"retry rescheduled": "UPDATE inbox SET retry_after = '2099-12-01T00:00:00.000000000Z'",
		"changed fork":      "UPDATE tasks SET fork_repo_id = 99",
		"changed state":     "UPDATE tasks SET state = 'DORMANT'",
		"linked PR":         "UPDATE tasks SET pr_number = 40",
		"replaced task":     "UPDATE tasks SET id = 'replacement'",
	} {
		t.Run(name, func(t *testing.T) {
			s, db := openScheduler(t, filepath.Join(t.TempDir(), "state.db"))
			event := assignment("pending", 1)
			if err := s.state.WithTx(t.Context(), func(tx *store.Tx) error {
				_, err := tx.CreateTask(t.Context(), event, 44, "test-model", time.Now())
				return err
			}); err != nil {
				t.Fatal(err)
			}
			record(t, s, event)
			s.prepare = func(context.Context, store.Delivery, store.Task) (decision, error) {
				execute(t, db, change)
				return verified(), nil
			}
			if err := s.Drain(t.Context()); err == nil {
				t.Fatal("accepted stale decision")
			}
			count(t, db, 0, "SELECT count(*) FROM turns")
			count(t, db, 1, "SELECT count(*) FROM inbox WHERE processed_at IS NULL OR processed_at = 'earlier'")
		})
	}
}
