package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"time"
)

const (
	routerProgram = "glue-router"
	workerProgram = "worker-sidecar"
	templateKey   = "WORKER_TEMPLATE_NAME"
	checkpointKey = "WORKER_TEMPLATE_CHECKPOINT_ID"
)

type updater struct {
	o        options
	fly      flyTarget
	out      io.Writer
	buildDir string
	binaries map[string]string
}

func (u *updater) binaryFor(ctx context.Context, sprite, program string) (string, error) {
	arch, err := u.fly.arch(ctx, sprite)
	if err != nil {
		return "", err
	}
	key := program + "/" + arch
	if file := u.binaries[key]; file != "" {
		return file, nil
	}
	file, err := buildBinary(ctx, u.o, program, arch, u.buildDir, u.out)
	if err == nil {
		if u.binaries == nil {
			u.binaries = make(map[string]string)
		}
		u.binaries[key] = file
	}
	return file, err
}

func (u *updater) update(ctx context.Context, mode string) error {
	if err := u.fly.requireRole(ctx, u.o.router, "orchestrator"); err != nil {
		return err
	}
	router, err := u.fly.service(ctx, u.o.router, u.o.routerService, routerProgram)
	if err != nil {
		return err
	}
	if router.desired != "running" {
		return errors.New("router service is not configured to run")
	}
	if mode == "orchestrator" {
		file, err := u.binaryFor(ctx, u.o.router, routerProgram)
		if err != nil {
			return err
		}
		if err := u.replace(ctx, u.o.router, u.o.routerService, router, file, false); err != nil {
			return err
		}
		fmt.Fprintf(u.out, "Updated %s/%s; health probe passed\n", u.o.router, u.o.routerService)
		return nil
	}
	switch mode {
	case "orchestrator-config":
		return u.updateTuning(ctx, router)
	case "worker-config":
		return u.updateWorkerConfig(ctx, router)
	case "credentials":
		return u.rotateCredentials(ctx, router)
	default:
		return u.updateWorkers(ctx, router)
	}
}

func (u *updater) replace(ctx context.Context, sprite, name string, svc service, file string, worker bool) error {
	if svc.desired != "running" {
		return fmt.Errorf("%s/%s is not configured to run", sprite, name)
	}
	if err := u.fly.install(ctx, sprite, svc.executable, file); err != nil {
		return fmt.Errorf("install %s on %s: %w", svc.executable, sprite, err)
	}
	if err := u.restartAndProbe(ctx, sprite, name, svc, worker); err != nil {
		rollback, cancel := context.WithTimeout(context.WithoutCancel(ctx), 90*time.Second)
		defer cancel()
		if restoreErr := u.fly.restore(rollback, sprite, svc.executable); restoreErr != nil {
			return errors.Join(err, fmt.Errorf("restore previous executable on %s: %w", sprite, restoreErr))
		}
		if restartErr := u.restartAndProbe(rollback, sprite, name, svc, worker); restartErr != nil {
			return errors.Join(err, fmt.Errorf("restart previous executable on %s: %w", sprite, restartErr))
		}
		return fmt.Errorf("update failed on %s; previous executable restored: %w", sprite, err)
	}
	return nil
}

func (u *updater) restartAndProbe(ctx context.Context, sprite, name string, svc service, worker bool) error {
	if !worker {
		if err := u.fly.serviceAction(ctx, sprite, "restart", name); err != nil {
			return err
		}
		return u.fly.probe(ctx, sprite, svc.port, "/healthz", "204", healthProbeSeconds)
	}
	// A sidecar restart alone can reattach to an Agent Server from the old build.
	if err := u.fly.coldStop(ctx, sprite); err != nil {
		return err
	}
	if err := u.fly.start(ctx, sprite); err != nil {
		return err
	}
	// The sidecar can wait up to 60 seconds for the Agent Server before
	// opening its own listener. Allow extra time for service startup.
	if err := u.fly.probe(ctx, sprite, svc.port, "/readyz", "204", 75); err != nil {
		return err
	}
	return u.fly.probe(ctx, sprite, 8000, "/ready", "200", healthProbeSeconds)
}

const auditTemplate = `set -eu
w=$1
for p in "$w/project" "$w/.project-turn"; do
  if [ -e "$p" ] || [ -L "$p" ]; then
    echo 'template contains a task checkout or owner' >&2; exit 1
  fi
done
for d in "$w/.turns" "$w/.context/conversations"; do
  if [ -d "$d" ] && [ -n "$(ls -A -- "$d")" ]; then
    echo 'template contains turn or conversation data' >&2; exit 1
  fi
done
for key in GITHUB_TOKEN GH_TOKEN GITHUB_PAT FLY_API_TOKEN SPRITES_API_TOKEN SPRITES_WORKER_READ_TOKEN OPENAI_API_KEY GEMINI_API_KEY OPENROUTER_API_KEY OR_API_KEY; do
  if [ -n "${!key:-}" ]; then echo "credential variable set on template: $key" >&2; exit 1; fi
done
[ ! -e /root/.git-credentials ] && [ ! -e /home/sprite/.git-credentials ]`

func (u *updater) workerTemplate(ctx context.Context, router service) (string, error) {
	template := router.env[templateKey]
	if !slug.MatchString(template) || template == u.o.router {
		return "", errors.New("router is missing a valid Worker template name")
	}
	if u.o.template != "" && template != u.o.template {
		return "", fmt.Errorf("router uses template %q, not --template %q", template, u.o.template)
	}
	if err := u.fly.requireRole(ctx, template, "worker"); err != nil {
		return "", err
	}
	return template, nil
}

func (u *updater) templateService(ctx context.Context, router service) (string, service, error) {
	template, err := u.workerTemplate(ctx, router)
	if err != nil {
		return "", service{}, err
	}
	if !slug.MatchString(router.env[checkpointKey]) {
		return "", service{}, errors.New("router is missing a valid Worker template checkpoint")
	}
	worker, err := u.fly.service(ctx, template, u.o.workerService, workerProgram)
	return template, worker, err
}

func (u *updater) updateWorkers(ctx context.Context, router service) error {
	err := u.updateTemplate(ctx, router, "Worker sidecar update", func(ctx context.Context, sprite string, worker service) error {
		file, err := u.binaryFor(ctx, sprite, workerProgram)
		if err != nil {
			return err
		}
		return u.replace(ctx, sprite, u.o.workerService, worker, file, true)
	})
	if err == nil && u.o.upgradeExisting {
		return u.upgradeExisting(ctx, router)
	}
	return err
}

func (u *updater) updateTemplate(ctx context.Context, router service, comment string, apply func(context.Context, string, service) error) (err error) {
	template, worker, err := u.templateService(ctx, router)
	if err != nil {
		return err
	}
	workspace := worker.env["WORKSPACE_DIR"]
	if workspace == "" {
		workspace = "/workspace"
	}
	if !path.IsAbs(workspace) || path.Clean(workspace) == "/" || worker.desired != "running" {
		return errors.New("invalid Worker workspace path or sidecar is not configured to run")
	}
	var id string
	err = func() (err error) {
		defer func() {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 60*time.Second)
			defer cancel()
			err = errors.Join(err, u.fly.coldStop(cleanup, template))
		}()
		audit := func() error {
			_, err := u.fly.exec(ctx, template, nil, "/bin/bash", "-c", auditTemplate, "mylca", workspace)
			return flyError(ctx, "audit Worker template", err)
		}
		if err := audit(); err != nil {
			return err
		}
		if err := apply(ctx, template, worker); err != nil {
			return err
		}
		if err := audit(); err != nil {
			return err
		}
		id, err = u.fly.checkpoint(ctx, template, "mylca: "+comment)
		return err
	}()
	if err != nil {
		return err
	}
	previous := router.env[checkpointKey]
	if id == previous {
		return errors.New("Fly did not create a new Worker checkpoint")
	}
	if err := u.changeRouterConfig(ctx, router, map[string]string{checkpointKey: id}); err != nil {
		return fmt.Errorf("activate prepared checkpoint %s on %s: %w", id, template, err)
	}
	fmt.Fprintf(u.out, "Activated %s checkpoint %s for the router and sweeper (was %s)\n", template, id, previous)
	return nil
}
