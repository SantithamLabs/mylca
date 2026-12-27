# mylca

`glue-router` is the Go service for GitHub webhooks and Worker scheduling. See the [project specification](docs/SPEC.md) for the architecture.

## Run the router locally

The router reads its configuration from the process environment. The example uses a sample organization ID and a disposable value for local testing. For a deployment, set `GITHUB_ORG_ID` to the numeric ID of your GitHub organization and inject `GITHUB_WEBHOOK_SECRET` from your secret store.

```sh
devenv shell -- go test ./...
STATE_DB_PATH="$(mktemp -d)/state.db" \
  GITHUB_ORG_ID=12345678 GITHUB_WEBHOOK_SECRET=local-dev-only \
  devenv shell -- go run ./cmd/glue-router
```

`curl -i http://localhost:8080/healthz` returns `204` when the router is listening. Startup validates configuration locally. E01-05 adds `POST /webhooks/github`.

The router initializes its SQLite database before listening. The default path is `/var/lib/orchestrator/state.db`. Set `STATE_DB_PATH` to a file in an existing writable directory to override it, and reuse the same path across restarts to keep the state.

## Timing and limit overrides

Omit an override to use its default. Integer settings take positive base-10 values. Duration settings use Go duration syntax such as `500ms`, `3m` or `720h`. `LEASE_RENEW_EVERY` must be shorter than `LEASE_TTL`.

| Environment variable | Default | Purpose |
| --- | --- | --- |
| `IDLE_TIMEOUT_MS` | `30000` | Sprite auto-suspend delay in milliseconds |
| `LEASE_TTL` | `10m` | Keep-awake lease lifetime |
| `LEASE_RENEW_EVERY` | `3m` | Keep-awake lease renewal interval |
| `MAX_CONCURRENT_WORKERS` | `2` | Simultaneous Worker turns |
| `FLY_MONTHLY_BUDGET_CENTS` | `1800` | Fly usage threshold in USD cents |
| `TURN_TIMEOUT` | `20m` | Deadline from first dispatch |
| `REVIEW_COALESCE_WINDOW` | `5s` | Delay for batching review feedback |
| `MAX_CI_FIX_ATTEMPTS` | `3` | Consecutive CI repair turns per PR |
| `INACTIVE_WORKER_TTL` | `720h` | Worker inactivity threshold (30 days) |
