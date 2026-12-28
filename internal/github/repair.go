package github

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
)

type RepairContext struct {
	Jobs        []string
	FailedSteps string
}

var (
	ansi             = regexp.MustCompile("\x1b\\[[0-9;]*[a-zA-Z]")
	credential       = regexp.MustCompile(`(?i)(?:\b(?:bearer|basic)\s+\S+|(?:gh[pousr]_|github_pat_|sk-|AIza|xox[baprs]-|AKIA|ASIA)[a-z0-9_+/-]{8,}|eyJ[\w-]+\.[\w-]+\.[\w-]+|(?:https?|ssh)://[^\s/]+@[^\s]+|https?://\S+\?\S+)`)
	assignmentSecret = regexp.MustCompile(`(?i)(?:password|passwd|secret|token|api[_-]?key|access[_-]?key|authorization|private[_-]?key)["']?\s*[:=].*`)
)

// Redact before discarding leading lines. A PEM block can straddle the tail.
func cleanLog(data string) string {
	data = strings.TrimSuffix(data, "\n")
	skip := strings.Count(data, "\n") + 1 - 250
	lines := make([]string, 0, 250)
	private := false
	for line := range strings.SplitSeq(data, "\n") {
		skip--
		line = strings.TrimSuffix(line, "\r")
		line = ansi.ReplaceAllString(line, "")
		if strings.Contains(line, "-----BEGIN ") && strings.Contains(line, "PRIVATE KEY-----") {
			private = true
		}
		if private {
			if skip < 0 {
				lines = append(lines, "[REDACTED]")
			}
			if strings.Contains(line, "-----END ") && strings.Contains(line, "PRIVATE KEY-----") {
				private = false
			}
			continue
		}
		if skip >= 0 {
			continue
		}
		line = assignmentSecret.ReplaceAllString(line, "[REDACTED]")
		line = credential.ReplaceAllString(line, "[REDACTED]")
		if len(line) > 2048 {
			line = line[:2048] + "…"
		}
		lines = append(lines, line)
	}
	return strings.Join(lines, "\n")
}

var ErrSkipRepair = errors.New("CI failure is stale, resolved or unverifiable")

// Repair re-resolves policy and job attempts using live PR data. Never reuse
// the queued failure's URLs, step numbers, or conclusion.
func (api *API) Repair(ctx context.Context, e Event, t TurnContext) (*RepairContext, error) {
	w := e.WorkflowRun
	if w == nil || w.HeadSHA == "" || w.HeadSHA != t.HeadSHA || w.HeadRepoID != t.Fork.ID || w.HeadBranch != t.Branch || e.PRNumber <= 0 {
		return nil, ErrSkipRepair
	}
	target := CITarget{RepoID: t.Upstream.ID, ForkID: t.Fork.ID, PR: e.PRNumber, Branch: t.Branch, Head: t.HeadSHA}
	report, err := api.RequiredChecks(ctx, target)
	if err != nil || report.Base != t.Base {
		return nil, ErrSkipRepair
	}
	jobs, err := api.ActionableFailures(ctx, target, report)
	if err != nil {
		return nil, ErrSkipRepair
	}
	var repair RepairContext
	for _, job := range jobs {
		relevant := false
		for _, queued := range e.CIFailures {
			if queued.Check.Name == job.Check.Name && queued.Check.AppID == job.Check.AppID && queued.RunID == job.RunID {
				relevant = true
				break
			}
		}
		if !relevant {
			continue
		}
		repair.Jobs = append(repair.Jobs, fmt.Sprintf("%s (run %d, attempt %d, job %d)", cleanLog(job.Check.Name), job.RunID, job.Attempt, job.JobID))
		for _, step := range job.Steps {
			endpoint := fmt.Sprintf("%srepos/%s/actions/jobs/%d/steps/%d/logs", api.client.BaseURL(), t.Upstream.FullName(), job.JobID, step)
			data, err := api.gateway.ActionsLog(ctx, endpoint)
			if err != nil || len(data) == 0 {
				continue
			}
			repair.FailedSteps = cleanLog(strings.TrimPrefix(repair.FailedSteps+"\n"+cleanLog(string(data)), "\n"))
		}
	}
	if len(repair.Jobs) == 0 {
		return nil, ErrSkipRepair
	}
	if repair.FailedSteps == "" {
		repair.FailedSteps = "Failed step logs unavailable."
	}
	return &repair, nil
}
