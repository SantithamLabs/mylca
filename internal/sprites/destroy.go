package sprites

import (
	"context"
	"errors"
	"fmt"
	"os/exec"

	"github.com/dkh/mylca/internal/sidecar"
	spritesdk "github.com/superfly/sprites-go/v2"
)

// DestroyWorker uses the orchestrator's local destroy grant, not the API token.
// A failed command is only considered complete if the control plane confirms absence.
func (p *Provisioner) DestroyWorker(ctx context.Context, name string) error {
	return p.destroyWorker(ctx, name, func(ctx context.Context, name string, args ...string) error {
		return exec.CommandContext(ctx, name, args...).Run()
	})
}

func (p *Provisioner) destroyWorker(ctx context.Context, name string, run func(context.Context, string, ...string) error) error {
	if !sidecar.ValidSpriteName(name) {
		return fmt.Errorf("%w: invalid worker sprite name", ErrUnexpectedIdentity)
	}
	ctx, cancel := context.WithTimeout(ctx, DefaultControlTimeout)
	defer cancel()
	err := run(ctx, "sprite-env", "sprite", "destroy", name)
	if err == nil {
		return nil
	}
	_, lookupErr := p.workerReader.Sprites.Get(ctx, name)
	if errors.Is(lookupErr, spritesdk.ErrNotFound) {
		return nil
	}
	return errors.Join(err, lookupErr)
}
