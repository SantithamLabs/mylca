package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"strings"
	"testing"

	"github.com/dkh/mylca/internal/store"
)

const (
	statusRouter     = "my-router"
	statusExecutable = "/usr/local/bin/glue-router"
	statusDB         = "/var/lib/orchestrator/state.db"
)

type statusFixture struct {
	t          *testing.T
	env        map[string]string
	executable string
	dump       []byte
	execErr    error
	calls      int
}

func (f *statusFixture) requireRole(_ context.Context, sprite, role string) error {
	if sprite != statusRouter || role != "orchestrator" {
		f.t.Fatalf("unexpected role check on %s: %s", sprite, role)
	}
	return nil
}

func (f *statusFixture) service(_ context.Context, sprite, name, program string) (service, error) {
	if sprite != statusRouter || name != "webhook" || program != routerProgram {
		f.t.Fatalf("unexpected service target %s/%s for %s", sprite, name, program)
	}
	return service{executable: f.executable, env: f.env}, nil
}

func (f *statusFixture) exec(_ context.Context, sprite string, _ io.Reader, args ...string) ([]byte, error) {
	if sprite != statusRouter {
		f.t.Fatalf("unexpected sprite %s", sprite)
	}
	f.calls++
	want := []string{f.executable, "dbdump", "--db", f.env["STATE_DB_PATH"], "--limit", "5"}
	if f.env["STATE_DB_PATH"] == "" {
		want[3] = statusDB
	}
	if strings.Join(args, " ") != strings.Join(want, " ") {
		f.t.Fatalf("unexpected dbdump command: %v", args)
	}
	if f.execErr != nil {
		return nil, f.execErr
	}
	return f.dump, nil
}

func statusDump(t *testing.T, r store.Report) []byte {
	t.Helper()
	data, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func sampleDump(t *testing.T) []byte {
	t.Helper()
	return statusDump(t, store.Report{
		TasksTotal:          10,
		TasksByState:        map[string]int64{"ACTIVE": 8, "DORMANT": 2},
		TasksByKind:         map[string]int64{"issue": 7, "review": 3},
		TurnsTotal:          30,
		TurnsByStatus:       map[string]int64{"COMPLETED": 20, "FAILED": 2, "RUNNING": 1, "QUEUED": 3, "SUPERSEDED": 4},
		TurnsByMode:         map[string]int64{"CODE": 18, "REVIEW": 6, "REPLY": 6},
		TurnsByTrigger:      map[string]int64{"issues.assigned": 9, "issue_comment.created": 21},
		DeliveriesTotal:     42,
		DeliveriesProcessed: 40,
		DeliveriesPending:   2,
		LongestTasks:        []store.TaskRank{{TaskID: "a", Repo: "my-org/repo", Issue: 12, State: "ACTIVE", Turns: 14}},
		RecentTurns: []store.RecentTurn{{ID: "turn-1", TaskID: "a", Mode: "CODE", Trigger: "issues.assigned",
			Status: "COMPLETED", Repo: "my-org/repo", Issue: 12, QueuedAt: "2026-12-30T20:00:00.000000000Z"}},
	})
}

func newStatusFixture(t *testing.T) (*statusFixture, statusOptions) {
	f := &statusFixture{t: t, env: map[string]string{"STATE_DB_PATH": statusDB}, executable: statusExecutable, dump: sampleDump(t)}
	return f, statusOptions{orchestrator: statusRouter, routerService: "webhook", limit: 5}
}

func TestStatusCollectsRouterDump(t *testing.T) {
	f, o := newStatusFixture(t)
	r, err := collectStatus(t.Context(), f, o)
	if err != nil {
		t.Fatal(err)
	}
	if f.calls != 1 {
		t.Fatalf("expected one router dump, got %d", f.calls)
	}
	if r.Orchestrator != statusRouter || r.Database != statusDB || r.GeneratedAt == "" {
		t.Fatalf("missing deployment context: %+v", r)
	}
	if r.TasksTotal != 10 || r.TurnsTotal != 30 || r.DeliveriesPending != 2 {
		t.Fatalf("wrong totals: %+v", r)
	}
	if r.TasksByState["ACTIVE"] != 8 || r.TurnsByStatus["RUNNING"] != 1 || len(r.LongestTasks) != 1 || len(r.RecentTurns) != 1 {
		t.Fatalf("wrong breakdown: %+v", r)
	}
}

func TestStatusDefaultsDatabasePath(t *testing.T) {
	f, o := newStatusFixture(t)
	f.env = map[string]string{}
	if _, err := collectStatus(t.Context(), f, o); err != nil {
		t.Fatal(err)
	}
}

func TestStatusTextForHumans(t *testing.T) {
	f, o := newStatusFixture(t)
	r, err := collectStatus(t.Context(), f, o)
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	writeStatusText(&out, r)
	for _, want := range []string{
		"Tasks (10)", "state: ACTIVE 8, DORMANT 2", "kind: issue 7, review 3",
		"Turns (30)", "status: completed 20, failed 2, in progress 1, queued 3, superseded 4",
		"Deliveries (42): processed 40, pending 2",
		"my-org/repo  #12  14 turns",
		"2026-12-30T20:00:00.000000000Z  CODE     issues.assigned",
	} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("missing %q in output:\n%s", want, out.String())
		}
	}
}

func TestStatusJSONRoundTrip(t *testing.T) {
	f, o := newStatusFixture(t)
	r, err := collectStatus(t.Context(), f, o)
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	encoder := json.NewEncoder(&out)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(r); err != nil {
		t.Fatal(err)
	}
	var decoded report
	if err := json.Unmarshal(out.Bytes(), &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.TasksTotal != 10 || decoded.TurnsByStatus["RUNNING"] != 1 || decoded.RecentTurns[0].ID != "turn-1" {
		t.Fatalf("JSON round trip lost data: %+v", decoded)
	}
	if decoded.Orchestrator != statusRouter || decoded.Database != statusDB {
		t.Fatalf("JSON lost deployment context: %+v", decoded)
	}
}

func TestStatusEmptyDatabase(t *testing.T) {
	f, o := newStatusFixture(t)
	f.dump = statusDump(t, store.Report{})
	r, err := collectStatus(t.Context(), f, o)
	if err != nil {
		t.Fatal(err)
	}
	if r.TasksTotal != 0 || r.TurnsTotal != 0 || len(r.RecentTurns) != 0 || len(r.LongestTasks) != 0 {
		t.Fatalf("expected an empty report, got %+v", r)
	}
	var out bytes.Buffer
	writeStatusText(&out, r)
	if !strings.Contains(out.String(), "Tasks (0)") || !strings.Contains(out.String(), "Recent turns (0)\n  none") {
		t.Fatalf("unexpected empty output:\n%s", out.String())
	}
}

func TestStatusSurfacesRouterFailure(t *testing.T) {
	f, o := newStatusFixture(t)
	f.execErr = errors.New("exit status 1")
	if _, err := collectStatus(t.Context(), f, o); err == nil || !strings.Contains(err.Error(), "dbdump") {
		t.Fatalf("expected a dbdump diagnostic, got %v", err)
	}
	f.execErr = nil
	f.dump = []byte("not json")
	if _, err := collectStatus(t.Context(), f, o); err == nil || !strings.Contains(err.Error(), "decode") {
		t.Fatalf("expected a decode diagnostic, got %v", err)
	}
}

func TestStatusCLI(t *testing.T) {
	t.Setenv("MYLCA_ORG", "")
	for _, args := range [][]string{
		{},
		{"--org", "-bad"},
		{"--org", "other", "--limit", "0"},
		{"--org", "other", "--timeout", "0s"},
		{"--org", "other", "extra"},
	} {
		if _, err := parseStatus(args, io.Discard); err == nil {
			t.Fatalf("accepted invalid arguments: %v", args)
		}
	}
	if _, err := parseStatus([]string{"--help"}, io.Discard); !errors.Is(err, flag.ErrHelp) {
		t.Fatal(err)
	}
	o, err := parseStatus([]string{"--org", "other", "--json", "--limit", "3"}, io.Discard)
	if err != nil || !o.json || o.limit != 3 || o.orchestrator != "orchestrator" {
		t.Fatalf("unexpected parsed options: %+v, %v", o, err)
	}

	t.Setenv("FLY_API_TOKEN", " ")
	t.Setenv("FLY_ACCESS_TOKEN", "not-the-required-variable")
	var diagnostic bytes.Buffer
	if err := runStatus(t.Context(), []string{"--org", "other"}, io.Discard, &diagnostic); err == nil || !strings.Contains(diagnostic.String(), "export FLY_API_TOKEN=") {
		t.Fatalf("missing token did not fail with setup instructions: %v, %s", err, &diagnostic)
	}
}
