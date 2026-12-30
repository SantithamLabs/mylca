package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"

	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/gitwork"
)

var errBusy = errors.New("project still in use")

// A project belongs to one turn even across restarts. Keep the owner outside
// the disposable checkout and retain it through acknowledgement.
type workspaceManager struct {
	root      string
	processes ProcessManager
}

func (w workspaceManager) stopped(ctx context.Context, id string) bool {
	if w.processes == nil {
		return false
	}
	exited, err := w.processes.VerifyToolsExited(ctx, id)
	return err == nil && exited
}

func (w workspaceManager) reusable(ctx context.Context, current string) error {
	data, exists, err := readOptionalFile(filepath.Join(w.root, ".project-turn"))
	if err != nil {
		return err
	}
	if !exists {
		if _, err := os.Lstat(filepath.Join(w.root, "project")); os.IsNotExist(err) {
			return nil
		}
		return errBusy
	}
	id := string(data)
	// ACCEPTED is durable evidence that no prompt for this turn was submitted.
	if id == current {
		return nil
	}
	if !validTurnID(id) || !w.stopped(ctx, id) {
		return errBusy
	}
	for _, name := range []string{resultFileName, ackFileName} {
		b, ok, err := readOptionalFile(filepath.Join(w.root, turnsDirName, id, name))
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		var record struct {
			TurnID string `json:"turn_id"`
		}
		if json.Unmarshal(b, &record) == nil && record.TurnID == id {
			return nil
		}
	}
	return errBusy
}

func (w workspaceManager) prepare(ctx context.Context, turn dispatch, a *github.WorkerAccess, p *turnProgress) error {
	if err := w.reusable(ctx, turn.TurnID); err != nil {
		return err
	}
	authorName, authorEmail, err := a.API.BotCommitIdentity()
	if err != nil {
		return err
	}
	target, err := a.API.LoadTurn(ctx, turn.Mode, turn.Event)
	if err != nil && len(turn.Event.CIFailures) > 0 {
		return github.ErrSkipRepair
	}
	if err != nil {
		return err
	}
	if len(turn.Event.CIFailures) > 0 {
		target.Repair, err = a.API.Repair(ctx, turn.Event, target)
		if err != nil {
			return err
		}
	}
	repo, err := gitwork.New(ctx, w.root, a.GitBaseURL)
	if err != nil {
		return err
	}
	defer repo.Close()
	pin, err := repo.Fetch(ctx, target, turn.Event, turn.Mode == "REVIEW")
	if err != nil {
		return err
	}
	if err = writeFileAtomic(filepath.Join(w.root, ".project-turn"), []byte(turn.TurnID)); err != nil {
		return err
	}
	diff, err := repo.Install(ctx, pin, authorName, authorEmail)
	if err != nil {
		return err
	}
	p.Target = &target
	p.Pin = pin
	p.ReviewDiff = diff
	return nil
}

// Agent output must be durable before discarding a read-only turn.
func (w workspaceManager) finish(ctx context.Context, turn dispatch) error {
	if w.processes == nil {
		return errBusy
	}
	if err := w.processes.TerminateTools(ctx, turn.TurnID); err != nil {
		return err
	}
	if !w.stopped(ctx, turn.TurnID) {
		return errBusy
	}
	if turn.Mode == "REVIEW" || turn.Mode == "REPLY" {
		owner, err := os.ReadFile(filepath.Join(w.root, ".project-turn"))
		if err != nil || string(owner) != turn.TurnID {
			return errBusy
		}
		return os.RemoveAll(filepath.Join(w.root, "project"))
	}
	return nil
}
