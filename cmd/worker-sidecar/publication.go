package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"path/filepath"
	"strings"
	"time"

	"github.com/dkh/mylca/internal/credentialtext"
	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/gitwork"
)

const publicationFile = "publication.json"

var errUnsafeSummary = errors.New("agent summary contains credential-like content")

type githubPublisher struct{ root string }

// The agent proposes an outcome and text only. Read the commit from the
// detached checkout and derive all identifiers from trusted Worker state.
type proposal struct {
	Checks  []checkResult `json:"checks,omitempty"`
	Outcome string        `json:"outcome"`
	Summary string        `json:"summary"`
	Reason  string        `json:"reason,omitempty"`
}

type publication struct {
	NoticeUpstream *github.Repository `json:",omitempty"`
	SelectedModel  string
	github.Publication
	Reason                               string
	Oversized, Pushed, Sent, MissingOnce bool
}

func (p githubPublisher) path(id string) string {
	return filepath.Join(p.root, turnsDirName, id, publicationFile)
}
func (p githubPublisher) save(plan publication) error {
	b, err := json.Marshal(plan)
	if err != nil {
		return err
	}
	return writeFileAtomic(p.path(plan.TurnID), b)
}

func (p githubPublisher) plan(ctx context.Context, turn dispatch, progress turnProgress, repo *gitwork.Session) (publication, error) {
	var plan publication
	raw, ok, err := readOptionalFile(p.path(turn.TurnID))
	if err != nil {
		return plan, err
	}
	if ok {
		if json.Unmarshal(raw, &plan) != nil || plan.TurnID != turn.TurnID {
			return plan, github.Denied("invalid publication record")
		}
		if plan.Sent {
			return plan, errors.New("publication needs reconciliation")
		}
		return plan, nil
	}
	var a proposal
	dec := json.NewDecoder(bytes.NewReader(progress.AgentOutput))
	dec.DisallowUnknownFields()
	if dec.Decode(&a) != nil || dec.Decode(new(any)) != io.EOF || strings.TrimSpace(a.Summary) == "" || len(a.Summary) > 60000 || strings.Contains(a.Summary, "<!-- mylca-turn:") {
		return plan, github.Denied("invalid agent output")
	}
	if credentialtext.Contains(a.Summary) {
		return plan, errUnsafeSummary
	}
	repair := len(turn.Event.CIFailures) > 0
	if repair && (a.Outcome == "NO_CHANGES" || a.Outcome == "PUSHED" && len(a.Checks) == 0) {
		a.Outcome = "BLOCKED"
		a.Reason = "CI repair produced no tested commit"
		a.Summary = a.Reason + ". " + a.Summary
	}
	plan.SelectedModel = progress.SelectedModel
	plan.Publication = github.Publication{TurnID: turn.TurnID, Outcome: a.Outcome, Summary: a.Summary}
	switch turn.Mode + "/" + a.Outcome {
	case "CODE/PUSHED":
		plan.Commit, err = repo.Candidate(ctx, progress.InputHeadSHA)
		if repair && errors.Is(err, gitwork.ErrStale) {
			plan.Outcome = "BLOCKED"
			plan.Reason = "CI repair produced no publishable commit"
			plan.Summary = plan.Reason
			break
		}
		if err != nil {
			return plan, err
		}
	case "CODE/BLOCKED":
		if validateCompactText("reason", a.Reason, true) != nil {
			return plan, github.Denied("missing blocked reason")
		}
		plan.Reason = a.Reason
	case "REVIEW/COMMENT", "REVIEW/REQUEST_CHANGES":
		plan.Commit = progress.InputHeadSHA
	case "REPLY/REPLIED", "CODE/NO_CHANGES":
	default:
		return plan, github.Denied("invalid publication outcome")
	}
	return plan, p.save(plan)
}

func (plan publication) result(turn dispatch, id int64) (json.RawMessage, error) {
	res := turnResult{CIRepairRan: len(turn.Event.CIFailures) > 0, SelectedModel: plan.SelectedModel, TurnID: turn.TurnID, Mode: turn.Mode, Status: resultStatusCompleted, Outcome: plan.Outcome, PRNumber: turn.Event.PRNumber, Reason: plan.Reason}
	switch plan.Outcome {
	case "COMMENT", "REQUEST_CHANGES":
		res.ReviewID = id
	case "PUSHED":
		res.PRNumber = int(id)
		res.PushedSHA = plan.Commit
	default:
		res.CommentID = id
	}
	return json.Marshal(res)
}

func (p githubPublisher) Publish(ctx context.Context, turn dispatch, a *github.WorkerAccess, progress turnProgress) (json.RawMessage, error) {
	raw, err := p.publish(ctx, turn, a, progress)
	if errors.Is(err, errUnsafeSummary) {
		return failedExecution(turn, resultStatusFailed, errUnsafeSummary.Error(), progress)
	}
	var denied github.Denied
	if errors.As(err, &denied) || errors.Is(err, gitwork.ErrStale) {
		return failedExecution(turn, resultStatusFailed, "invalid output or GitHub target changed", progress)
	}
	return raw, err
}

func (p githubPublisher) publish(ctx context.Context, turn dispatch, a *github.WorkerAccess, progress turnProgress) (json.RawMessage, error) {
	if turn.Mode == "NOTICE" {
		return p.notice(ctx, turn, a.API)
	}
	if progress.Target == nil || !commitSHAPattern.MatchString(progress.InputHeadSHA) {
		return nil, github.Denied("missing input")
	}
	repo, err := gitwork.New(ctx, p.root, a.GitBaseURL)
	if err != nil {
		return nil, err
	}
	defer repo.Close()
	plan, err := p.plan(ctx, turn, progress, repo)
	if err != nil {
		return nil, err
	}
	e := turn.Event
	recheck := func() (github.TurnContext, error) { return a.API.Recheck(ctx, turn.Mode, e, *progress.Target) }
	t, err := recheck()
	if err != nil {
		return nil, err
	}
	pin := progress.Pin
	if plan.Outcome == "PUSHED" {
		if err = p.push(ctx, repo, t, e, pin, &plan); err != nil {
			return nil, err
		}
		// A push and its PR write are separate authorization decisions.
		t, err = recheck()
		if err != nil {
			return nil, err
		}
		if plan.Pushed {
			head, err := repo.ForkHead(ctx, t, e)
			if err != nil {
				return nil, err
			}
			if head != plan.Commit {
				return nil, gitwork.ErrStale
			}
			if e.PRNumber != 0 {
				pin.InputHeadSHA = plan.Commit
			}
		}
	}
	if err = repo.Check(ctx, t, e, pin); err != nil {
		return nil, err
	}
	plan.Sent = true
	if err = p.save(plan); err != nil {
		return nil, err
	}
	id, err := a.API.Write(ctx, t, e, plan.Publication)
	if err != nil {
		return nil, err
	}
	return plan.confirmed(ctx, turn, a.API, t, id)
}

func (plan publication) confirmed(ctx context.Context, turn dispatch, api *github.API, target github.TurnContext, id int64) (json.RawMessage, error) {
	if plan.Outcome == "PUSHED" {
		requestCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if err := api.RequestIssueAuthorReview(requestCtx, target, turn.Event, plan.Publication, id); err != nil {
			log.Printf("PR #%d published; could not request issue-author review: %v", id, err)
		}
	}
	return plan.result(turn, id)
}

func (p githubPublisher) push(ctx context.Context, repo *gitwork.Session, t github.TurnContext, e github.Event, pin gitwork.Pin, plan *publication) error {
	head, err := repo.ForkHead(ctx, t, e)
	if err != nil {
		return err
	}
	expected := ""
	if e.PRNumber > 0 {
		expected = pin.InputHeadSHA
	}
	if head != plan.Commit {
		if plan.Pushed || head != expected {
			return gitwork.ErrStale
		}
		if !plan.Oversized {
			err = repo.Push(ctx, t, e, pin, plan.Commit)
			if err != nil && !errors.Is(err, gitwork.ErrOversized) {
				return err
			}
			if errors.Is(err, gitwork.ErrOversized) {
				plan.Oversized = true
				if err = p.save(*plan); err != nil {
					return err
				}
			}
		}
		if plan.Oversized {
			head, err = repo.ForkHead(ctx, t, e)
			if err != nil {
				return err
			}
			if head == expected {
				plan.Outcome = "BLOCKED"
				plan.Reason = gitwork.ErrOversized.Error()
				plan.Summary = plan.Reason
				plan.Commit = ""
				return p.save(*plan)
			}
			if head != plan.Commit {
				return gitwork.ErrStale
			}
		}
	}
	plan.Pushed = true
	return p.save(*plan)
}

// The dispatch and input pin are durable before the journal is created.
// With no API attempt yet, publish resumes at the fork ref comparison.
func (p githubPublisher) Reconcile(ctx context.Context, turn dispatch, a *github.WorkerAccess, progress turnProgress) (PublishReconciliation, error) {
	missing := PublishReconciliation{Status: PublishMissing}
	var pending PublishReconciliation
	raw, exists, err := readOptionalFile(p.path(turn.TurnID))
	if err != nil {
		return pending, err
	}
	if !exists {
		return missing, nil
	}
	var plan publication
	if json.Unmarshal(raw, &plan) != nil || plan.TurnID != turn.TurnID {
		return pending, errors.New("invalid publication journal")
	}
	if turn.Mode == "NOTICE" && plan.NoticeUpstream != nil {
		progress.Target = &github.TurnContext{Upstream: *plan.NoticeUpstream}
	}
	if progress.Target == nil {
		return pending, errors.New("invalid publication journal")
	}
	if !plan.Sent {
		return missing, nil
	}
	id, err := a.API.Find(ctx, *progress.Target, turn.Event, plan.Publication)
	if err != nil {
		return pending, err
	}
	if id > 0 {
		outcome, err := plan.confirmed(ctx, turn, a.API, *progress.Target, id)
		return PublishReconciliation{Status: PublishConfirmed, Outcome: outcome}, err
	}
	// Allow for delayed visibility. Require two complete, separated reads
	// before retrying, then repeat all eligibility and ref checks in Publish.
	if !plan.MissingOnce {
		plan.MissingOnce = true
		return pending, p.save(plan)
	}
	plan.Sent = false
	plan.MissingOnce = false
	return missing, p.save(plan)
}

// notice needs only OAuth. Persist the verified repository before the write
// so a lost response can be reconciled even after the PR closes.
func (p githubPublisher) notice(ctx context.Context, turn dispatch, api *github.API) (json.RawMessage, error) {
	t, err := api.LoadTurn(ctx, "NOTICE", turn.Event)
	var denied github.Denied
	if errors.As(err, &denied) {
		return json.Marshal(turnResult{TurnID: turn.TurnID, Mode: "NOTICE", Status: resultStatusCompleted, Outcome: "SKIPPED", PRNumber: turn.Event.PRNumber})
	}
	if err != nil {
		return nil, err
	}
	plan := publication{NoticeUpstream: &t.Upstream, Sent: true, Publication: github.Publication{
		TurnID: turn.TurnID, Outcome: "NOTIFIED", Summary: "I paused automatic CI repairs because this PR reached its attempt limit. Give me a new instruction or let all required checks pass to resume automatic repairs.",
	}}
	if err := p.save(plan); err != nil {
		return nil, err
	}
	id, err := api.Write(ctx, t, turn.Event, plan.Publication)
	if err != nil {
		return nil, err
	}
	return plan.result(turn, id)
}
