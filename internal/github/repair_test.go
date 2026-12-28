package github

import (
	"errors"
	"strings"
	"testing"

	"github.com/dkh/mylca/internal/connectors"
	"github.com/dkh/mylca/internal/testgithub"
)

func TestCleanLog(t *testing.T) {
	if got := cleanLog("first\r\nlast\n"); got != "first\nlast" {
		t.Fatal(got)
	}
	raw := "discard\n-----BEGIN RSA PRIVATE KEY-----\nsensitive\n-----END RSA PRIVATE KEY-----\n" +
		"TOKEN=sensitive\nAuthorization: Bearer sensitive\nghp_sensitive1234567890\nhttps://blob.example/file?sig=sensitive\n" +
		strings.Repeat("ok\n", 243) + "last\n"
	got := cleanLog(raw)
	if strings.Contains(got, "sensitive") || strings.Contains(got, "discard") || !strings.HasSuffix(got, "last") || strings.Count(got, "\n") != 249 {
		t.Fatalf("unsafe or incorrect log tail: %q", got)
	}
}

func TestRepairRecheck(t *testing.T) {
	g := testgithub.New(t)
	api, err := Connect(t.Context(), connectors.Gateway{Transport: g}, g.Config)
	if err != nil {
		t.Fatal(err)
	}
	e := Event{PRNumber: 7, WorkflowRun: &WorkflowRun{HeadSHA: "head", HeadRepoID: 44, HeadBranch: "mylca/issue-1"},
		CIFailures: []CIFailure{{Check: Check{Name: "build", AppID: 15368}, RunID: 20, JobID: 31, Attempt: 1}}}
	live := TurnContext{Upstream: Repository{ID: 12, Owner: "org", Name: "current"}, Fork: Repository{ID: 44}, Base: "trunk", Branch: "mylca/issue-1", HeadSHA: "head"}
	g.SetRoute("repos/org/current/rules/branches/trunk", testgithub.BuildRule)
	g.SetRoute("graphql", testgithub.Checks("head", "", testgithub.JobCheck("build", "FAILURE", true, 31)))
	g.Actions("head", 2, "success")
	skip := func() {
		if got, err := api.Repair(t.Context(), e, live); !errors.Is(err, ErrSkipRepair) || got != nil {
			t.Fatal(got, err)
		}
	}
	skip()
	g.SetRoute("repos/org/current/actions/runs/20", "unavailable")
	skip()
	g.Actions("head", 2, "failure")
	live.HeadSHA = "moved"
	skip()
	live.HeadSHA = "head"
	for _, body := range []string{"unavailable", "step failed\npassword=sensitive"} {
		g.SetRoute("repos/org/current/actions/jobs/31/steps/2/logs", body)
		got, err := api.Repair(t.Context(), e, live)
		if err != nil || len(got.Jobs) != 1 || !strings.Contains(got.Jobs[0], "attempt 2") || strings.Contains(got.FailedSteps, "sensitive") || strings.Contains(got.FailedSteps, "unavailable") != (body == "unavailable") {
			t.Fatal(got, err)
		}
	}
	g.SetRoute("graphql", testgithub.Checks("head", "", testgithub.JobCheck("build", "FAILURE", false, 31)))
	skip()
}
