// status.go implements `mylca status`, which asks the orchestrator's router to
// dump its SQLite state and reports recent events plus totals for the deployment.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"path"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/installer"
	"github.com/dkh/mylca/internal/store"
)

// statusAPI is the slice of the Sprites SDK the status report needs. It keeps
// the report testable without a live control plane.
type statusAPI interface {
	exec(ctx context.Context, sprite string, input io.Reader, args ...string) ([]byte, error)
	requireRole(ctx context.Context, sprite, role string) error
	service(ctx context.Context, sprite, name, program string) (service, error)
}

type statusOptions struct {
	org, orchestrator, routerService string
	limit                            int
	json                             bool
	timeout                          time.Duration
}

const statusUsage = `Usage: mylca status [options]

  --org               Fly organization slug (required)
  --orchestrator      orchestrator Sprite name (default "orchestrator")
  --router-service    orchestrator router service name (default "webhook")
  --limit             number of recent turns to print (default 10)
  --json              emit JSON instead of text
  --timeout           overall read timeout (default 2m)

Reads the router's SQLite database by running "glue-router dbdump" on the
orchestrator over the Sprites API. Authentication: FLY_API_TOKEN.
`

func parseStatus(args []string, out io.Writer) (statusOptions, error) {
	var o statusOptions
	fs := flag.NewFlagSet("mylca status", flag.ContinueOnError)
	fs.SetOutput(out)
	fs.Usage = func() { fmt.Fprint(out, statusUsage) }
	fs.StringVar(&o.org, "org", "", "Fly organization slug (required)")
	fs.StringVar(&o.orchestrator, "orchestrator", "orchestrator", "orchestrator Sprite name")
	fs.StringVar(&o.routerService, "router-service", "webhook", "orchestrator router service name")
	fs.IntVar(&o.limit, "limit", 10, "number of recent turns to print")
	fs.BoolVar(&o.json, "json", false, "emit JSON instead of text")
	fs.DurationVar(&o.timeout, "timeout", 2*time.Minute, "overall read timeout")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	if o.org == "" {
		return o, errors.New("--org is required")
	}
	for _, name := range []string{o.org, o.orchestrator, o.routerService} {
		if !slug.MatchString(name) {
			return o, fmt.Errorf("invalid Fly name %q", name)
		}
	}
	if fs.NArg() != 0 || o.limit < 1 || o.timeout <= 0 {
		return o, errors.New("expected named options, a positive limit and timeout")
	}
	return o, nil
}

func runStatus(ctx context.Context, args []string, out, stderr io.Writer) error {
	o, err := parseStatus(args, stderr)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, o.timeout)
	defer cancel()
	credential := (installer.CredentialDetector{}).Detect()
	if credential.Token == "" {
		fmt.Fprintf(stderr, "Set FLY_API_TOKEN to a Sprites management token for %s. For example, using Fly's CLI to create the token:\n  export FLY_API_TOKEN=\"$(fly tokens create sprites --org %s --name mylca)\"\n", o.org, o.org)
		return errors.New("FLY_API_TOKEN is required")
	}
	client, err := installer.NewFlyClient(installer.FlyClientOptions{
		Token: credential.Token, DisableSpritesTokenMinting: true, HTTPClient: &http.Client{},
	})
	if err != nil {
		return err
	}
	report, err := collectStatus(ctx, flyTarget{sdkSprites{client.SpritesForOrg(o.org)}}, o)
	if err != nil {
		return err
	}
	if o.json {
		encoder := json.NewEncoder(out)
		encoder.SetEscapeHTML(false)
		encoder.SetIndent("", "  ")
		return encoder.Encode(report)
	}
	writeStatusText(out, report)
	return nil
}

// report is the machine-readable output of `mylca status --json`: the data the
// router dumped, plus which deployment and database it came from.
type report struct {
	store.Report
	Orchestrator string `json:"orchestrator"`
	Database     string `json:"database"`
	GeneratedAt  string `json:"generated_at"`
}

func collectStatus(ctx context.Context, api statusAPI, o statusOptions) (report, error) {
	if err := api.requireRole(ctx, o.orchestrator, "orchestrator"); err != nil {
		return report{}, err
	}
	router, err := api.service(ctx, o.orchestrator, o.routerService, routerProgram)
	if err != nil {
		return report{}, err
	}
	db := router.env["STATE_DB_PATH"]
	if db == "" {
		db = config.DefaultStateDBPath
	}
	if !path.IsAbs(db) {
		return report{}, errors.New("router STATE_DB_PATH is not absolute")
	}

	out, err := api.exec(ctx, o.orchestrator, nil,
		router.executable, "dbdump", "--db", db, "--limit", strconv.Itoa(o.limit))
	if err != nil {
		return report{}, fmt.Errorf("run %s dbdump on %s (the deployed router must include the dbdump subcommand): %w", router.executable, o.orchestrator, err)
	}
	var dump store.Report
	if err := json.Unmarshal(out, &dump); err != nil {
		return report{}, fmt.Errorf("decode %s dbdump output: %w", router.executable, err)
	}
	return report{
		Report:       dump,
		Orchestrator: o.orchestrator,
		Database:     db,
		GeneratedAt:  time.Now().UTC().Format(time.RFC3339),
	}, nil
}

var turnStatusOrder = []string{"COMPLETED", "FAILED", "RUNNING", "QUEUED", "SUPERSEDED"}

var turnStatusLabels = map[string]string{
	"COMPLETED":  "completed",
	"FAILED":     "failed",
	"RUNNING":    "in progress",
	"QUEUED":     "queued",
	"SUPERSEDED": "superseded",
}

func writeStatusText(w io.Writer, r report) {
	fmt.Fprintf(w, "mylca status: %s\n", r.Orchestrator)
	fmt.Fprintf(w, "database:     %s\n", r.Database)
	fmt.Fprintf(w, "generated:    %s\n", r.GeneratedAt)

	fmt.Fprintf(w, "\nTasks (%d)\n", r.TasksTotal)
	writeCounts(w, "state", r.TasksByState, nil, nil)
	writeCounts(w, "kind", r.TasksByKind, nil, nil)

	fmt.Fprintf(w, "\nTurns (%d)\n", r.TurnsTotal)
	writeCounts(w, "status", r.TurnsByStatus, turnStatusOrder, turnStatusLabels)
	writeCounts(w, "mode", r.TurnsByMode, nil, nil)
	writeCounts(w, "trigger", r.TurnsByTrigger, nil, nil)

	fmt.Fprintf(w, "\nDeliveries (%d): processed %d, pending %d\n",
		r.DeliveriesTotal, r.DeliveriesProcessed, r.DeliveriesPending)

	fmt.Fprintln(w, "\nLongest tasks by turns")
	if len(r.LongestTasks) == 0 {
		fmt.Fprintln(w, "  none")
	}
	for _, task := range r.LongestTasks {
		fmt.Fprintf(w, "  %s  %s  %d turns\n", task.Repo, taskTarget(task.Issue, task.PR), task.Turns)
	}

	fmt.Fprintf(w, "\nRecent turns (%d)\n", len(r.RecentTurns))
	if len(r.RecentTurns) == 0 {
		fmt.Fprintln(w, "  none")
	}
	for _, turn := range r.RecentTurns {
		fmt.Fprintf(w, "  %s  %-8s %-24s %-10s %s%s\n",
			turn.QueuedAt, turn.Mode, turn.Trigger, turn.Status,
			turn.Repo+taskTarget(turn.Issue, turn.PR), errorSuffix(turn.Error))
	}
}

func writeCounts(w io.Writer, label string, counts map[string]int64, order []string, labels map[string]string) {
	if len(counts) == 0 {
		return
	}
	parts := make([]string, 0, len(counts))
	for _, key := range orderedKeys(counts, order) {
		name := key
		if labels != nil {
			if label, ok := labels[key]; ok {
				name = label
			}
		}
		parts = append(parts, fmt.Sprintf("%s %d", name, counts[key]))
	}
	fmt.Fprintf(w, "  %s: %s\n", label, strings.Join(parts, ", "))
}

func orderedKeys(counts map[string]int64, order []string) []string {
	keys := make([]string, 0, len(counts))
	seen := make(map[string]bool, len(counts))
	for _, key := range order {
		if _, ok := counts[key]; ok {
			keys = append(keys, key)
			seen[key] = true
		}
	}
	rest := make([]string, 0, len(counts))
	for key := range counts {
		if !seen[key] {
			rest = append(rest, key)
		}
	}
	sort.Strings(rest)
	return append(keys, rest...)
}

func taskTarget(issue, pr int64) string {
	switch {
	case issue > 0:
		return fmt.Sprintf("#%d", issue)
	case pr > 0:
		return fmt.Sprintf("#%d", pr)
	default:
		return ""
	}
}

func errorSuffix(message string) string {
	if message == "" {
		return ""
	}
	return "  error: " + message
}
