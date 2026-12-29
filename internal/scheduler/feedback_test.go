//go:build integration

package scheduler

import (
	"database/sql"
	"encoding/json"
	"path/filepath"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/dkh/mylca/internal/connectors"
	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/store"
	"github.com/dkh/mylca/internal/testgithub"
)

func seedBotPR(t *testing.T, s *Scheduler) {
	t.Helper()
	ctx := t.Context()
	if err := s.state.WithTx(ctx, func(tx *store.Tx) error {
		task, err := tx.CreateTask(ctx, assignment("assignment", 1), 44, "chosen", time.Now())
		if err != nil {
			return err
		}
		return tx.LinkPR(ctx, task.ID, 7, time.Now())
	}); err != nil {
		t.Fatal(err)
	}
}

func submitted(id string, reviewID int64, state string) github.Event {
	return github.Event{DeliveryID: id, RepoID: 12, RepoFullName: "org/repo", PRNumber: 7,
		EventType: "pull_request_review", Action: "submitted", Sender: member(), ReviewID: reviewID, ReviewState: state}
}

func inlineFeedback(id string, reviewID, commentID int64) github.Event {
	return github.Event{DeliveryID: id, RepoID: 12, RepoFullName: "org/repo", PRNumber: 7,
		EventType: "pull_request_review_comment", Action: "created", ReviewID: reviewID,
		Sender: member(), Comment: &github.Comment{ID: commentID}}
}

type feedbackTurn struct {
	id, queued, ready, payload string
}

func readFeedback(t *testing.T, db *sql.DB, key string) feedbackTurn {
	t.Helper()
	var got feedbackTurn
	err := db.QueryRow(`SELECT id, queued_at, ready_after, payload_json FROM turns
		WHERE mode='CODE' AND dedup_key=?`, key).Scan(&got.id, &got.queued, &got.ready, &got.payload)
	if err != nil {
		t.Fatalf("read %s: %v", key, err)
	}
	return got
}

func TestReviewFeedbackAcrossRestart(t *testing.T) {
	for _, test := range []struct {
		name, state      string
		inlineFirst      bool
		override, window time.Duration
	}{
		{"submitted first", "changes_requested", false, 0, 5 * time.Second},
		{"inline first", "commented", true, 500 * time.Millisecond, 500 * time.Millisecond},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "state.db")
				s, db := openScheduler(t, path)
				api := testgithub.New(t)
				api.Config.ReviewCoalesceWindow = test.override
				gateway := connectors.Gateway{Transport: api}
				s = NewWithGateway(s.state, api.Config, gateway)
				seedBotPR(t, s)
				first, second := submitted("review", 81, test.state), inlineFeedback("inline", 81, 100)
				if test.inlineFirst {
					first, second = second, first
				}
				received := time.Now()
				record(t, s, first)
				time.Sleep(test.window / 4) // A delayed drain must not restart the clock.
				drain(t, s)
				before := readFeedback(t, db, "review:81")
				ready, err := time.Parse(time.RFC3339Nano, before.ready)
				if err != nil || !ready.Equal(received.Add(test.window)) {
					t.Fatalf("ready_after = %q, want %v", before.ready, received.Add(test.window))
				}
				if err := s.state.Close(); err != nil {
					t.Fatal(err)
				}
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
				time.Sleep(test.window / 4)
				s, db = openScheduler(t, path)
				api.Config.ReviewCoalesceWindow = time.Minute
				s = NewWithGateway(s.state, api.Config, gateway)
				record(t, s, second)
				record(t, s, inlineFeedback("more", 81, 101))
				record(t, s, inlineFeedback("duplicate", 81, 100))
				drain(t, s)
				after := readFeedback(t, db, "review:81")
				if before.id != after.id || before.ready != after.ready || before.queued != after.queued {
					t.Fatal("feedback replaced or delayed the original turn")
				}
				var event github.Event
				if err := json.Unmarshal([]byte(after.payload), &event); err != nil {
					t.Fatal(err)
				}
				if event.DeliveryID != first.DeliveryID || event.ReviewID != 81 || event.ReviewState != test.state ||
					event.PRNumber != 7 || event.ForkRepoID != 44 || !slices.Equal(event.ReviewCommentIDs, []int64{100, 101}) {
					t.Fatalf("merged feedback = %s", after.payload)
				}
				count(t, db, 1, "SELECT count(*) FROM turns")
				count(t, db, 4, "SELECT count(*) FROM inbox WHERE processed_at IS NOT NULL")

				time.Sleep(test.window)
				for _, status := range []string{"RUNNING", "COMPLETED"} {
					if _, err := db.Exec("UPDATE turns SET status=?, dispatched_at=? WHERE id=?", status, after.ready, after.id); err != nil {
						t.Fatal(err)
					}
					record(t, s, inlineFeedback("late-"+status, 81, 102))
					drain(t, s)
					if got := readFeedback(t, db, "review:81"); got != after {
						t.Fatalf("late feedback modified a %s turn", status)
					}
				}
				count(t, db, 1, "SELECT count(*) FROM turns")
				count(t, db, 6, "SELECT count(*) FROM inbox WHERE processed_at IS NOT NULL")
			})
		})
	}
}

func TestSeparateReviewAndStandaloneFeedback(t *testing.T) {
	s, f := newFixture(t, filepath.Join(t.TempDir(), "state.db"))
	db := f.db
	seedBotPR(t, s)
	execute(t, db, "UPDATE tasks SET state='DORMANT'")
	if err := s.state.WithTx(t.Context(), func(tx *store.Tx) error {
		pr := review("human")
		pr.PRNumber = 8
		_, err := tx.CreateTask(t.Context(), pr, 0, "chosen", time.Now())
		return err
	}); err != nil {
		t.Fatal(err)
	}
	human := submitted("human-review", 90, "commented")
	human.PRNumber = 8
	unknown := submitted("untracked", 91, "changes_requested")
	unknown.PRNumber = 9
	for _, event := range []github.Event{
		human, unknown, submitted("approval", 92, "approved"),
		submitted("review-a", 10, "commented"), inlineFeedback("review-b", 11, 99),
		inlineFeedback("standalone-a", 0, 10), inlineFeedback("standalone-b", 0, 11),
		inlineFeedback("repeat", 0, 10),
	} {
		record(t, s, event)
	}
	drain(t, s)
	count(t, db, 8, "SELECT count(*) FROM inbox WHERE processed_at IS NOT NULL")
	count(t, db, 2, "SELECT count(*) FROM tasks")
	count(t, db, 4, "SELECT count(*) FROM turns")
	count(t, db, 4, `SELECT count(*) FROM turns JOIN tasks ON tasks.id=turns.task_id
		WHERE mode='CODE' AND status='QUEUED' AND state='DORMANT' AND pr_number=7
		AND dedup_key IN ('review:10','review:11','comment:10','comment:11')`)
	count(t, db, 2, "SELECT count(*) FROM turns WHERE dedup_key LIKE 'comment:%' AND queued_at=ready_after")
}
