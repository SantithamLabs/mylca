package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"text/template"
	"time"

	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/gitwork"
)

func toolchain(project string) (string, error) {
	for _, env := range []struct{ file, command string }{
		{"devenv.nix", "devenv shell -- <cmd>"}, {"flake.nix", "nix develop --command <cmd>"},
	} {
		info, err := os.Stat(filepath.Join(project, env.file))
		if os.IsNotExist(err) {
			continue
		}
		if err != nil || !info.Mode().IsRegular() {
			return "", errors.New("invalid repository environment")
		}
		return env.command, nil
	}
	return "", nil
}

type promptData struct {
	Project, Commit, Deadline, Toolchain string
	IssueNumber, PRNumber                int
	Repair                               bool
	ReviewDiff                           string
	Comment                              github.Feedback
	GitHubContext                        string
}

func buildPrompt(root, dir string, turn dispatch, p turnProgress) (string, error) {
	if p.Target == nil || !gitwork.ValidObjectID(p.InputHeadSHA) {
		return "", errors.New("missing pinned context")
	}
	project := filepath.Join(root, "project")
	env, err := toolchain(project)
	if err != nil {
		return "", err
	}
	e := turn.Event
	data := promptData{
		Project: project, Commit: p.InputHeadSHA, Deadline: turn.DeadlineAt.UTC().Format(time.RFC3339),
		Toolchain: env, IssueNumber: e.IssueNumber, PRNumber: e.PRNumber,
	}
	var modeFile string
	switch turn.Mode {
	case "CODE":
		modeFile = "code.md"
		if len(e.CIFailures) > 0 {
			if e.WorkflowRun == nil || e.WorkflowRun.HeadSHA != p.InputHeadSHA || p.Target.Repair == nil || len(p.Target.Repair.Jobs) == 0 {
				return "", errors.New("missing verified repair context")
			}
			data.Repair = true
		}
	case "REVIEW":
		if e.PRNumber <= 0 || p.Target.HeadSHA != p.InputHeadSHA {
			return "", errors.New("missing review target")
		}
		modeFile = "review.md"
		data.ReviewDiff = p.ReviewDiff
	case "REPLY":
		if e.PRNumber <= 0 || e.Comment == nil || !e.Comment.MentionsBot || p.Target.HeadSHA != p.InputHeadSHA {
			return "", errors.New("missing reply target")
		}
		modeFile = "reply.md"
		comments := p.Target.Conversation
		if e.Comment.ThreadRootID > 0 {
			comments = p.Target.Inline
		}
		found := false
		for _, item := range comments {
			if item.ID == e.Comment.ID && item.Root == e.Comment.ThreadRootID {
				data.Comment = item
				found = true
				break
			}
		}
		if !found {
			return "", errors.New("missing triggering comment")
		}
	default:
		return "", errors.New("unsupported agent mode")
	}
	context, err := json.Marshal(p.Target)
	if err != nil {
		return "", err
	}
	data.GitHubContext = string(context)

	// Only deployment files are templates. Diffs, comments and other GitHub
	// content are data and are never parsed as template instructions.
	var sections []string
	for _, name := range []string{"shared.md", modeFile, "output.md"} {
		source, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return "", err
		}
		tmpl, err := template.New(name).Parse(string(source))
		if err != nil {
			return "", err
		}
		var b strings.Builder
		if err := tmpl.Execute(&b, data); err != nil {
			return "", err
		}
		if strings.TrimSpace(b.String()) == "" {
			return "", fmt.Errorf("empty prompt section %s", name)
		}
		sections = append(sections, strings.TrimSuffix(b.String(), "\n"))
	}
	return strings.Join(sections, "\n\n") + "\n", nil
}

type checkResult struct {
	Command string `json:"command"`
	Passed  *bool  `json:"passed"`
}

// A malformed final answer ends the run as a failed result. Never ask the
// agent to repeat an already completed prompt to repair the envelope.
func agentOutput(mode, text string) json.RawMessage {
	invalid := json.RawMessage(`{}`)
	var answer proposal
	d := json.NewDecoder(bytes.NewBufferString(text))
	d.DisallowUnknownFields()
	if d.Decode(&answer) != nil || d.Decode(new(any)) != io.EOF || strings.TrimSpace(answer.Summary) == "" {
		return invalid
	}
	switch mode + "/" + answer.Outcome {
	case "REVIEW/COMMENT", "REVIEW/REQUEST_CHANGES", "REPLY/REPLIED":
		if answer.Reason != "" || answer.Checks != nil {
			return invalid
		}
	case "CODE/PUSHED", "CODE/NO_CHANGES", "CODE/BLOCKED":
		for _, check := range answer.Checks {
			if check.Passed == nil || strings.TrimSpace(check.Command) == "" {
				return invalid
			}
			if !*check.Passed && answer.Outcome == "PUSHED" {
				answer.Outcome = "BLOCKED"
				answer.Reason = "a reported check failed"
				answer.Summary = answer.Reason + ". " + answer.Summary
			}
		}
	default:
		return invalid
	}
	raw, err := json.Marshal(answer)
	if err != nil {
		return invalid
	}
	return raw
}
