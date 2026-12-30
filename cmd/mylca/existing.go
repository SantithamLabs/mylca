package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path"
	"slices"
	"time"
)

const workerInventory = `SELECT json_object('name', t.sprite_name, 'busy',
  t.state != 'ACTIVE' OR EXISTS (SELECT 1 FROM turns WHERE task_id = t.id AND status = 'RUNNING')
    OR EXISTS (SELECT 1 FROM pending_acks WHERE sprite_name = t.sprite_name))
FROM tasks t WHERE t.sprite_name IS NOT NULL AND t.state != 'DESTROYED' ORDER BY t.sprite_name;`

type liveWorker struct {
	Name string
	Busy int
}

func (u *updater) workers(ctx context.Context, router service) ([]liveWorker, error) {
	db := router.env["STATE_DB_PATH"]
	if db == "" {
		db = "/var/lib/orchestrator/state.db"
	}
	if !path.IsAbs(db) {
		return nil, errors.New("router STATE_DB_PATH is not absolute")
	}
	out, err := u.fly.exec(ctx, u.o.router, nil, "sqlite3", "-readonly", "-cmd", ".timeout 5000", db, workerInventory)
	if err != nil {
		return nil, fmt.Errorf("read Worker inventory (requires sqlite3 on the router): %w", err)
	}
	decoder := json.NewDecoder(bytes.NewReader(out))
	var workers []liveWorker
	for {
		var w liveWorker
		err := decoder.Decode(&w)
		if err == io.EOF {
			break
		}
		if err != nil || !slug.MatchString(w.Name) || w.Name == u.o.router || w.Name == router.env[templateKey] {
			return nil, errors.New("invalid Worker inventory from router")
		}
		workers = append(workers, w)
	}
	return workers, nil
}

func (u *updater) upgradeExisting(ctx context.Context, router service) (err error) {
	workers, err := u.workers(ctx, router)
	if err != nil {
		return err
	}
	if len(workers) == 0 {
		fmt.Fprintln(u.out, "No existing Workers to upgrade")
		return nil
	}
	if !slices.ContainsFunc(workers, func(w liveWorker) bool { return w.Busy == 0 }) {
		for _, w := range workers {
			fmt.Fprintf(u.out, "Skipped %s: busy\n", w.Name)
		}
		return nil
	}
	sweepers, err := u.fly.sweepers(ctx, u.o.router)
	if err != nil {
		return err
	}
	fmt.Fprintln(u.out, "Pausing router and scheduled sweeps for existing Worker maintenance")
	var paused []string
	stopping := false
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
		defer cancel()
		if stopping {
			if e := u.fly.serviceAction(cleanup, u.o.router, "start", u.o.routerService); e != nil {
				err = errors.Join(err, fmt.Errorf("resume router: %w", e))
			} else {
				err = errors.Join(err, u.fly.probe(cleanup, u.o.router, router.port, "/healthz", "204", healthProbeSeconds))
			}
		}
		for _, name := range paused {
			e := u.fly.setSweeper(cleanup, u.o.router, name, true)
			if e != nil {
				err = errors.Join(err, fmt.Errorf("resume sweeper %s: %w", name, e))
			}
		}
	}()
	for _, name := range sweepers {
		paused = append(paused, name)
		if err := u.fly.setSweeper(ctx, u.o.router, name, false); err != nil {
			return err
		}
	}
	stopping = true
	if err := u.fly.serviceAction(ctx, u.o.router, "stop", u.o.routerService); err != nil {
		return err
	}
	const routerStopped = `i=0
while :; do
  rc=0; pgrep -x -- "$1" >/dev/null || rc=$?
  case "$rc" in 1) exit 0;; 0) ;; *) exit "$rc";; esac
  i=$((i + 1)); if [ "$i" -ge 20 ]; then echo 'router or sweeper is still running' >&2; exit 1; fi
  sleep 1
done`
	if _, err := u.fly.exec(ctx, u.o.router, nil, "/bin/sh", "-c", routerStopped, "mylca", path.Base(router.executable)); err != nil {
		return err
	}
	// Read again after dispatch is quiescent: turns admitted during the first
	// inventory read may still be running, even though the router has stopped.
	workers, err = u.workers(ctx, router)
	if err != nil {
		return err
	}
	for _, w := range workers {
		if w.Busy != 0 {
			fmt.Fprintf(u.out, "Skipped %s: busy\n", w.Name)
			continue
		}
		if e := u.upgradeWorker(ctx, w.Name); e != nil {
			err = errors.Join(err, fmt.Errorf("upgrade %s: %w", w.Name, e))
			if ctx.Err() != nil {
				break
			}
			continue
		}
		fmt.Fprintf(u.out, "Updated %s/%s; health probes passed\n", w.Name, u.o.workerService)
	}
	return err
}

func (u *updater) upgradeWorker(ctx context.Context, sprite string) error {
	if err := u.fly.requireRole(ctx, sprite, "worker"); err != nil {
		return err
	}
	worker, err := u.fly.service(ctx, sprite, u.o.workerService, workerProgram)
	if err != nil {
		return err
	}
	file, err := u.binaryFor(ctx, sprite, workerProgram)
	if err != nil {
		return err
	}
	return u.replace(ctx, sprite, u.o.workerService, worker, file, true)
}
