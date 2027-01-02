package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"maps"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/sprites"
)

func addTuningFlags(fs *flag.FlagSet, values map[string]string) {
	for _, f := range []struct{ flag, env, help string }{
		{"max-concurrent-workers", "MAX_CONCURRENT_WORKERS", "maximum simultaneous Worker turns"},
		{"fly-monthly-budget-cents", "FLY_MONTHLY_BUDGET_CENTS", "monthly Fly usage threshold in USD cents"},
		{"turn-timeout", "TURN_TIMEOUT", "deadline for new turns (Go duration, e.g. 20m)"},
		{"default-model", "DEFAULT_MODEL", "Worker catalog alias for new tasks"},
		{"max-ci-fix-attempts", "MAX_CI_FIX_ATTEMPTS", "consecutive automatic CI repairs before pausing"},
		{"inactive-worker-ttl", "INACTIVE_WORKER_TTL", "retention for idle Workers (Go duration)"},
		{"review-coalesce-window", "REVIEW_COALESCE_WINDOW", "buffer for grouping review feedback (Go duration)"},
	} {
		fs.Func(f.flag, f.help, func(value string) error {
			values[f.env] = value
			return nil
		})
	}
}

func (u *updater) updateTuning(ctx context.Context, router service) error {
	if _, err := config.LoadFromMap(patchedEnv(router.env, u.o.tuning)); err != nil {
		return fmt.Errorf("invalid router settings: %w", err)
	}
	if model, ok := u.o.tuning["DEFAULT_MODEL"]; ok && model != router.env["DEFAULT_MODEL"] {
		template, worker, err := u.templateService(ctx, router)
		if err != nil {
			return err
		}
		file, err := workerConfigPath(worker, "MYLCA_MODELS", "deploy/models.yaml")
		if err != nil {
			return err
		}
		data, err := u.fly.readConfig(ctx, template, file)
		if err != nil {
			return fmt.Errorf("read Worker model catalog: %w", err)
		}
		catalog, err := config.ParseCatalog(bytes.NewReader(data))
		if err != nil {
			return fmt.Errorf("invalid Worker model catalog: %w", err)
		}
		if _, ok := catalog.Models[strings.TrimSpace(model)]; !ok {
			return fmt.Errorf("default model %q is not in the Worker template catalog; update it first with worker-config", model)
		}
	}
	if err := u.changeRouterConfig(ctx, router, u.o.tuning); err != nil {
		return err
	}
	fmt.Fprintf(u.out, "Updated router and sweeper settings: %s\n", strings.Join(slices.Sorted(maps.Keys(u.o.tuning)), ", "))
	return nil
}

func (u *updater) rotateCredentials(ctx context.Context, router service) (err error) {
	template, err := u.workerTemplate(ctx, router)
	if err != nil {
		return err
	}
	prior, err := u.loadRouterConfig(ctx, router)
	if err != nil {
		return err
	}
	oldSweep, err := decodeSweep(prior.sweep)
	if err != nil {
		return err
	}
	oldIDs, err := u.deployedTokenIDs(ctx, prior.router.env, oldSweep)
	if err != nil {
		return err
	}

	specs := sprites.OrchestratorTokenSpecs(u.o.router, template)
	patch := make(map[string]string, len(specs))
	var ids [len(specs)]string
	activated := false
	defer func() {
		if !activated {
			// Configuration rollback, if needed, has already run.
			if cleanupErr := u.revokeTokens(ctx, ids[:]); cleanupErr != nil {
				err = errors.Join(err, cleanupErr)
			}
		}
	}()
	for i, spec := range specs {
		token, err := u.fly.mintToken(ctx, spec.Env, spec.Params)
		if err != nil {
			return err
		}
		ids[i] = token.ID
		if token.ID == "" {
			return fmt.Errorf("Fly returned no revocation ID for %s; the new token could not be tracked", spec.Env)
		}
		if token.Token == "" {
			return fmt.Errorf("Fly returned an empty value for %s", spec.Env)
		}
		patch[spec.Env] = token.Token
	}
	current, err := u.loadRouterConfig(ctx, prior.router)
	if err != nil {
		return err
	}
	if !bytes.Equal(current.sweep, prior.sweep) {
		return errors.New("sweeper configuration changed during credential rotation")
	}
	if err := u.applyRouterConfig(ctx, current, patch); err != nil {
		return err
	}
	activated = true
	if err := u.revokeTokens(ctx, oldIDs); err != nil {
		return fmt.Errorf("replacement credentials are active; manual revocation required for superseded tokens: %w", err)
	}
	fmt.Fprintf(u.out, "Rotated scoped Sprites credentials for the router and daily sweeper; revoked %d superseded tokens.\n", len(oldIDs))
	return nil
}

func (u *updater) deployedTokenIDs(ctx context.Context, router, sweep map[string]string) ([]string, error) {
	var seen, ids []string
	for _, key := range []string{sprites.ControlTokenEnv, sprites.WorkerReadTokenEnv} {
		for _, value := range [...]string{router[key], sweep[key]} {
			token := strings.TrimSpace(value)
			if token == "" || slices.Contains(seen, token) {
				continue
			}
			seen = append(seen, token)
			if isMaskedEnvValue(token) {
				return nil, fmt.Errorf("cannot identify deployed %s: token is masked", key)
			}
			id, err := u.fly.childTokenID(ctx, token)
			if err != nil {
				return nil, fmt.Errorf("identify deployed %s: %w", key, err)
			}
			if id != "" && !slices.Contains(ids, id) {
				ids = append(ids, id)
			}
		}
	}
	return ids, nil
}

func (u *updater) revokeTokens(ctx context.Context, ids []string) error {
	var err error
	for _, id := range ids {
		if id == "" {
			continue
		}
		// Finish cleanup after cancellation and attempt each ID independently.
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		revokeErr := u.fly.revokeToken(cleanup, id)
		cancel()
		if revokeErr != nil {
			err = errors.Join(err, revokeErr)
		}
	}
	return err
}

func patchedEnv(base, patch map[string]string) map[string]string {
	result := make(map[string]string, len(base)+len(patch))
	maps.Copy(result, base)
	maps.Copy(result, patch)
	return result
}

func decodeSweep(raw []byte) (map[string]string, error) {
	if raw == nil {
		return nil, nil
	}
	var env map[string]string
	if json.Unmarshal(raw, &env) != nil || env == nil {
		return nil, errors.New("invalid existing sweeper configuration")
	}
	return env, nil
}

// Preserve sweeper-specific settings while aligning the patched keys and Worker
// template settings. Never write the webhook secret to the sweeper file.
func nextSweep(raw []byte, router, patch map[string]string) ([]byte, error) {
	env, err := decodeSweep(raw)
	if err != nil {
		return nil, err
	}
	if env == nil {
		env = maps.Clone(router)
	}
	maps.Copy(env, patch)
	for _, key := range []string{templateKey, checkpointKey} {
		if value, ok := router[key]; ok {
			env[key] = value
		}
	}
	delete(env, "GITHUB_WEBHOOK_SECRET")
	if _, err := config.LoadFromMap(patchedEnv(env, map[string]string{"GITHUB_WEBHOOK_SECRET": router["GITHUB_WEBHOOK_SECRET"]})); err != nil {
		return nil, fmt.Errorf("invalid sweeper settings: %w", err)
	}
	return json.Marshal(env)
}

type routerConfigSnapshot struct {
	router service
	sweep  []byte
}

func isMaskedEnvValue(value string) bool {
	return value == "<redacted>" || value == "[redacted]" || value != "" && strings.Trim(value, "*") == ""
}

func (u *updater) loadRouterConfig(ctx context.Context, original service) (routerConfigSnapshot, error) {
	current, err := u.fly.service(ctx, u.o.router, u.o.routerService, routerProgram)
	if err != nil {
		return routerConfigSnapshot{}, err
	}
	if current.desired != "running" || !maps.Equal(current.env, original.env) {
		return routerConfigSnapshot{}, errors.New("router configuration changed during update")
	}
	for _, value := range current.env {
		if isMaskedEnvValue(value) {
			return routerConfigSnapshot{}, errors.New("Fly returned a masked router environment; refusing to replace it")
		}
	}
	sweep, err := u.fly.readConfig(ctx, u.o.router, config.DefaultSweepConfigPath)
	if errors.Is(err, fs.ErrNotExist) {
		sweep = nil
	} else if err != nil {
		return routerConfigSnapshot{}, err
	} else if len(sweep) == 0 {
		return routerConfigSnapshot{}, errors.New("invalid empty sweeper configuration")
	}
	return routerConfigSnapshot{router: current, sweep: sweep}, nil
}

func (u *updater) changeRouterConfig(ctx context.Context, original service, patch map[string]string) error {
	current, err := u.loadRouterConfig(ctx, original)
	if err != nil {
		return err
	}
	return u.applyRouterConfig(ctx, current, patch)
}

func (u *updater) applyRouterConfig(ctx context.Context, snapshot routerConfigSnapshot, patch map[string]string) error {
	current, oldSweep := snapshot.router, snapshot.sweep
	updated := patchedEnv(current.env, patch)
	if _, err := config.LoadFromMap(updated); err != nil {
		return fmt.Errorf("invalid router settings: %w", err)
	}
	sprite, file := u.o.router, config.DefaultSweepConfigPath
	newSweep, err := nextSweep(oldSweep, updated, patch)
	if err != nil {
		return err
	}
	rollback := func(cause error, serviceAttempted bool) error {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 90*time.Second)
		defer cancel()
		var restoreFile error
		if oldSweep == nil {
			restoreFile = u.fly.removeConfig(ctx, sprite, file)
		} else {
			restoreFile = u.fly.writeConfig(ctx, sprite, file, oldSweep, false, "0600")
		}
		var restoreService error
		if serviceAttempted {
			restoreService = u.applyRouterEnv(ctx, current, current.env, patch)
		}
		if restoreErr := errors.Join(restoreFile, restoreService); restoreErr != nil {
			return errors.Join(cause, fmt.Errorf("restore prior router and sweeper configuration: %w", restoreErr))
		}
		return fmt.Errorf("configuration update failed; restored prior router and sweeper settings: %w", cause)
	}
	if err := u.fly.writeConfig(ctx, sprite, file, newSweep, false, "0600"); err != nil {
		return rollback(err, false)
	}
	got, err := u.fly.readConfig(ctx, sprite, file)
	if err != nil {
		return rollback(err, false)
	}
	if !bytes.Equal(got, newSweep) {
		return rollback(errors.New("sweeper configuration did not match on readback"), false)
	}
	if !maps.Equal(current.env, updated) {
		if err := u.applyRouterEnv(ctx, current, updated, patch); err != nil {
			return rollback(err, true)
		}
	}
	return nil
}

func (u *updater) applyRouterEnv(ctx context.Context, original service, env, keys map[string]string) error {
	sprite, name := u.o.router, u.o.routerService
	if err := u.fly.setEnv(ctx, sprite, name, original, env); err != nil {
		return err
	}
	if err := u.fly.probe(ctx, sprite, original.port, "/healthz", "204", healthProbeSeconds); err != nil {
		return err
	}
	updated, err := u.fly.service(ctx, sprite, name, routerProgram)
	if err != nil {
		return err
	}
	if !maps.Equal(updated.env, env) || updated.exposure != original.exposure {
		return errors.New("router service did not retain the expected environment and exposure")
	}
	// Verify the running process without sending environment values in exec
	// arguments or printing them. Hash the same NUL-terminated entries as /proc.
	const checkProcess = `program=$1; shift
i=0
while [ "$i" -lt 15 ]; do
  for pid in $(pgrep -x -- "$program"); do
    p=/proc/$pid
    [ -r "$p/environ" ] || continue
    if grep -zFxq -- '--sweep-once' "$p/cmdline" 2>/dev/null; then continue; fi
    ok=1
    for entry do
      case "$entry" in
        *=*) key=${entry%%=*}
             got=$(grep -z -- "^$key=" "$p/environ" 2>/dev/null | sha256sum)
             [ "${got%% *}" = "${entry#*=}" ] || ok=0;;
        *) grep -zq -- "^$entry=" "$p/environ" 2>/dev/null && ok=0;;
      esac
    done
    [ "$ok" -ne 1 ] || exit 0
  done
  i=$((i + 1)); sleep 1
done
exit 1`
	args := []string{"/bin/sh", "-c", checkProcess, "mylca", path.Base(original.executable)}
	for _, key := range slices.Sorted(maps.Keys(keys)) {
		arg := key
		if value, ok := env[key]; ok {
			arg = fmt.Sprintf("%s=%x", key, sha256.Sum256([]byte(key+"="+value+"\x00")))
		}
		args = append(args, arg)
	}
	_, err = u.fly.exec(ctx, sprite, nil, args...)
	return flyError(ctx, "verify running router configuration", err)
}
