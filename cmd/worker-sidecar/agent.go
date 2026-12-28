package main

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/connectors"
	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/openhands"
)

type workerAgent struct {
	server    *openhands.Server
	catalog   config.Catalog
	gateway   connectors.Gateway
	root      string
	promptDir string
}

func (a *workerAgent) bind(ctx context.Context, alias string) (string, error) {
	gen, err := a.server.Ensure(ctx)
	if err != nil {
		return "", err
	}
	llm, err := openhands.Resolve(ctx, a.catalog, a.gateway, alias)
	if err != nil {
		return "", err
	}
	return a.server.Client.Bind(ctx, gen, llm)
}

// Prepare before recording PROMPT_SUBMITTING. A failed model switch is a
// definite pre-prompt failure, distinct from an ambiguous message delivery.
func (a *workerAgent) Prepare(ctx context.Context, turn dispatch, access *github.WorkerAccess, p *turnProgress) error {
	if p.Target == nil || access == nil {
		return errors.New("missing Worker context")
	}
	prompt, err := buildPrompt(a.root, a.promptDir, turn, *p)
	if err != nil {
		return err
	}
	alias := access.API.SelectModel(ctx, a.catalog, turn.Model, *p.Target, turn.Event)
	id, err := a.bind(ctx, alias)
	if err != nil {
		return err
	}
	p.ConversationID = id
	p.SelectedModel = alias
	p.Prompt = prompt
	return nil
}

func (a *workerAgent) SubmitPrompt(ctx context.Context, turn dispatch, p turnProgress) (PromptInspection, error) {
	prompt := p.Prompt
	if prompt == "" {
		// Older in-flight turns did not snapshot their prompt.
		var err error
		prompt, err = buildPrompt(a.root, a.promptDir, turn, p)
		if err != nil {
			return PromptInspection{}, err
		}
	}
	// This may be a retry after a sidecar or Agent Server restart. Reapply
	// the confirmed alias before sending to the original conversation.
	id, err := a.bind(ctx, p.SelectedModel)
	if err != nil || id != p.ConversationID {
		return PromptInspection{}, errors.New("conversation binding failed")
	}
	if err = a.server.Client.Submit(ctx, id, turn.TurnID, prompt); err != nil {
		return PromptInspection{}, err
	}
	return PromptInspection{Status: PromptRunning, ConversationID: id, RunID: turn.TurnID}, nil
}

func (a *workerAgent) InspectPrompt(ctx context.Context, turn dispatch, p turnProgress) (PromptInspection, error) {
	if _, err := a.server.Ensure(ctx); err != nil {
		return PromptInspection{}, err
	}
	state, err := a.server.Client.Inspect(ctx, p.ConversationID, turn.TurnID)
	if err != nil {
		return PromptInspection{}, err
	}
	result := PromptInspection{ConversationID: p.ConversationID, RunID: turn.TurnID, Status: PromptAbsent}
	if state.Found {
		result.Status = PromptRunning
		if state.NeedsRun {
			id, err := a.bind(ctx, p.SelectedModel)
			if err != nil || id != p.ConversationID {
				return PromptInspection{}, errors.New("cannot rebind interrupted run")
			}
			if err = a.server.Client.Resume(ctx, id); err != nil {
				return PromptInspection{}, err
			}
		}
		if state.Done {
			result.Status = PromptCompleted
			result.Output = agentOutput(turn.Mode, state.Output)
		}
	}
	return result, nil
}

func (a *workerAgent) WaitRun(ctx context.Context, turn dispatch, p turnProgress) (json.RawMessage, error) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
			inspection, err := a.InspectPrompt(ctx, turn, p)
			if err != nil {
				return nil, err
			}
			if inspection.Status == PromptCompleted {
				return inspection.Output, nil
			}
		}
	}
}
