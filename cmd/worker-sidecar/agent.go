package main

import (
	"context"
	"errors"

	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/connectors"
	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/openhands"
)

type workerAgent struct {
	server  *openhands.Server
	catalog config.Catalog
	gateway connectors.Gateway
	root    string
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
	alias := access.API.SelectModel(ctx, a.catalog, turn.Model, *p.Target, turn.Event)
	id, err := a.bind(ctx, alias)
	if err != nil {
		return err
	}
	p.ConversationID = id
	p.SelectedModel = alias
	return nil
}
