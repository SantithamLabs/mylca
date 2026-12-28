package github

import (
	"context"
	"errors"
	"net/url"
	"strconv"
	"strings"
	"time"

	gh "github.com/google/go-github/v94/github"
)

type CIFailure struct {
	Check      Check     `json:"check"`
	RunID      int64     `json:"run_id"`
	JobID      int64     `json:"job_id"`
	Attempt    int       `json:"attempt"`
	ObservedAt time.Time `json:"observed_at"`
	Steps      []int64   `json:"-"`
}

// Parse only IDs. Requests are rebuilt against the verified upstream through
// the Connector, never sent to a check's reported details URL.
func (c Check) actionIDs(up Repository) (int64, int64) {
	u, err := url.Parse(c.DetailsURL)
	if err != nil || u.Scheme != "https" || u.Host != "github.com" || u.User != nil || c.AppID != 15368 {
		return 0, 0
	}
	p := strings.Split(strings.Trim(u.Path, "/"), "/")
	if len(p) != 7 || !strings.EqualFold(p[0]+"/"+p[1], up.FullName()) || p[2] != "actions" || p[3] != "runs" || p[5] != "job" {
		return 0, 0
	}
	run, err := strconv.ParseInt(p[4], 10, 64)
	if err != nil {
		return 0, 0
	}
	job, err := strconv.ParseInt(p[6], 10, 64)
	if err != nil {
		return 0, 0
	}
	return run, job
}

func (api *API) failedJobs(ctx context.Context, up Repository, t CITarget, id int64) (map[int64]*gh.WorkflowJob, error) {
	run, _, err := api.client.Actions.GetWorkflowRunByID(ctx, up.Owner, up.Name, id)
	if err != nil || run.GetID() != id || run.GetRunAttempt() < 1 {
		return nil, errors.New("cannot verify Actions run")
	}
	if run.GetRepository().GetID() != t.RepoID || run.GetHeadRepository().GetID() != t.ForkID || run.GetHeadBranch() != t.Branch ||
		run.GetHeadSHA() != t.Head || run.GetEvent() != "pull_request" || run.GetStatus() != "completed" {
		return nil, nil
	}
	if len(run.PullRequests) > 0 {
		found := false
		for _, pr := range run.PullRequests {
			found = found || pr.GetNumber() == t.PR
		}
		if !found {
			return nil, nil
		}
	}
	jobs, err := pages(func(o *gh.ListOptions) ([]*gh.WorkflowJob, *gh.Response, error) {
		list, resp, err := api.client.Actions.ListWorkflowJobsAttempt(ctx, up.Owner, up.Name, id, int64(run.GetRunAttempt()), o)
		if err != nil || list == nil {
			return nil, resp, errors.New("cannot verify Actions jobs")
		}
		return list.Jobs, resp, nil
	})
	if err != nil {
		return nil, err
	}
	failed := map[int64]*gh.WorkflowJob{}
	for _, job := range jobs {
		if job.GetRunID() == id && job.GetRunAttempt() == int64(run.GetRunAttempt()) && job.GetHeadSHA() == t.Head && job.GetStatus() == "completed" && (job.GetConclusion() == "failure" || job.GetConclusion() == "timed_out") {
			failed[job.GetID()] = job
		}
	}
	return failed, nil
}

// ActionableFailures intersects GitHub's required failures with the latest
// completed attempt of each implicated PR workflow.
func (api *API) ActionableFailures(ctx context.Context, t CITarget, r CIReport) ([]CIFailure, error) {
	runs := map[int64]map[int64]*gh.WorkflowJob{}
	var failures []CIFailure
	for _, check := range r.Failed {
		run, id := check.actionIDs(r.Upstream)
		if run <= 0 || id <= 0 {
			continue
		}
		jobs, ok := runs[run]
		if !ok {
			var err error
			jobs, err = api.failedJobs(ctx, r.Upstream, t, run)
			if err != nil {
				return nil, err
			}
			runs[run] = jobs
		}
		job := jobs[id]
		if job == nil || job.GetName() != check.Name {
			continue
		}
		f := CIFailure{Check: check, RunID: run, JobID: id, Attempt: int(job.GetRunAttempt())}
		for _, step := range job.Steps {
			if step.GetNumber() > 0 && (step.GetConclusion() == "failure" || step.GetConclusion() == "timed_out") {
				f.Steps = append(f.Steps, step.GetNumber())
			}
		}
		failures = append(failures, f)
	}
	return failures, nil
}
