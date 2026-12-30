package sprites

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/dkh/mylca/internal/sidecar"
)

func TestDestroyWorkerUsesGrantAndConfirmsAbsence(t *testing.T) {
	const name = "wk-12-7-g1"
	cp := newFakeControlPlane(t)
	cp.sprites[name] = fakeSpriteRecord{Name: name}
	p, err := NewProvisioner(Options{
		APIToken: cp.expectedToken, WorkerReadToken: "worker-read-token", CheckpointID: "ckpt", ControlPlaneTransport: cp,
		Sidecar: sidecar.NewClient(nil, sidecar.DefaultTimeout),
	})
	if err != nil {
		t.Fatal(err)
	}
	failed := errors.New("destroy command failed")
	run := func(_ context.Context, cmd string, args ...string) error {
		if cmd != "sprite-env" || !slices.Equal(args, []string{"sprite", "destroy", name}) {
			t.Fatalf("unexpected destroy command: %s %v", cmd, args)
		}
		return failed
	}
	if err := p.destroyWorker(t.Context(), name, run); !errors.Is(err, failed) {
		t.Fatalf("existing Worker: %v", err)
	}
	delete(cp.sprites, name)
	if err := p.destroyWorker(t.Context(), name, run); err != nil {
		t.Fatalf("already absent Worker: %v", err)
	}
	if !slices.Equal(cp.calls, []string{"GET /v1/sprites/" + name, "GET /v1/sprites/" + name}) {
		t.Fatalf("lookups = %v", cp.calls)
	}
}
