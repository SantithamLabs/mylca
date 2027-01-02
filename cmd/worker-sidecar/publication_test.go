//go:build integration

package main

import (
	"encoding/json"
	"testing"

	"github.com/dkh/mylca/internal/connectors"
	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/testgithub"
)

func TestReconcilePublication(t *testing.T) {
	g := testgithub.New(t)
	api, err := github.Connect(t.Context(), connectors.Gateway{Transport: g}, g.Config)
	if err != nil {
		t.Fatal(err)
	}
	a := &github.WorkerAccess{API: api}
	root := t.TempDir()
	turn := dispatch{TurnID: "one", Mode: "REPLY", Event: github.Event{RepoID: 12, PRNumber: 2, Comment: &github.Comment{ThreadRootID: 3}}}
	p := turnProgress{Target: &github.TurnContext{Upstream: github.Repository{ID: 12, Visibility: "private"}}}
	journal := publication{Publication: github.Publication{TurnID: "one", Outcome: "REPLIED"}, Sent: true}
	if err := (githubPublisher{root}).save(journal); err != nil {
		t.Fatal(err)
	}
	const path = "repos/org/current/pulls/2/comments"
	check := func(want PublishStatus) {
		t.Helper()
		rec, err := (githubPublisher{root}).Reconcile(t.Context(), turn, a, p)
		if rec.Status != want {
			t.Fatalf("%v %v", rec, err)
		}
		if want == PublishConfirmed {
			var r turnResult
			if json.Unmarshal(rec.Outcome, &r) != nil || r.CommentID != 5 {
				t.Fatal(string(rec.Outcome))
			}
		}
	}
	g.SetRoute(path, `[{"id":4,"in_reply_to_id":3,"user":{"login":"helper","id":99},"body":"<!-- mylca-turn:other -->"}]`)
	check(PublishUncertain)
	g.SetRoute(path, "unavailable")
	check(PublishUncertain)
	g.SetRoute(path, `[{"id":5,"in_reply_to_id":3,"user":{"login":"helper","id":99},"body":"<!-- mylca-turn:one -->"}]`)
	check(PublishConfirmed)
	g.SetRoute(path, `[]`)
	if err := (githubPublisher{root}).save(journal); err != nil {
		t.Fatal(err)
	}
	check(PublishUncertain)
	check(PublishMissing)
}
