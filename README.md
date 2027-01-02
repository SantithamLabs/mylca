# mylca

`glue-router` is the Go service for GitHub webhooks and Worker scheduling. See the [project specification](docs/SPEC.md) for the architecture.

## Run the router locally

Webhook intake requires three environment variables.

| Variable | Value |
| --- | --- |
| `GITHUB_BOT_LOGIN` | GitHub username of this deployment's bot account, without the leading `@`. Sender and mention matching is case-insensitive. |
| `GITHUB_ORG_ID` | Numeric ID of your GitHub organization. |
| `GITHUB_WEBHOOK_SECRET` | Organization webhook secret, supplied by your secret store. |

This local example uses a disposable secret and recognizes mentions of `@dev-helper`.

```sh
devenv shell -- go test ./...
STATE_DB_PATH="$(mktemp -d)/state.db" \
  GITHUB_BOT_LOGIN=dev-helper GITHUB_ORG_ID=12345678 GITHUB_WEBHOOK_SECRET=local-dev-only \
  devenv shell -- go run ./cmd/glue-router
```

`curl -i http://localhost:8080/healthz` returns `204` when the router is listening. Configure the organization webhook to send signed JSON deliveries to `POST /webhooks/github` on port 8080.

The router returns `202` after committing a new delivery, `200` for duplicates or ignored events, and `401` for invalid signatures. A `503` indicates a storage failure. Redeliver the event after resolving the failure.

The router initializes its SQLite database before listening. The default path is `/var/lib/orchestrator/state.db`. Set `STATE_DB_PATH` to a file in an existing writable directory to override it, and reuse the same path across restarts to keep the state.

## Enable assignment and review routing

Start with [GitHub organization setup and repository onboarding](docs/github-onboarding.md). The runbook covers fork CI policy, first assignment, access removal, credential rotation and provider quotas.

Set `GITHUB_API_CONNECTOR_ID` to the non-secret ID of the bot's GitHub OAuth connection on the orchestrator Sprite. Grant access to the [API routes in the spec](docs/SPEC.md#41-github-connectors-and-network). The scheduler discovers the connection through the [Sprites gateway](https://docs.fly.io/sprites/sprites-2/connectors) and checks the bot login before routing. Missing or unavailable connections leave affected deliveries pending. Webhook intake and PR closure handling continue independently. Keep GitHub tokens outside the router.

Grant the bot Read access to each opted-in public or private repository in the configured organization. For public repositories the scheduler also checks the bot's explicit grants. New tasks use the `DEFAULT_MODEL` alias, which defaults to `gemini-flash-lite`. Set it to match the Worker deployment.

## Inbox scheduling

One scheduler drains the inbox in SQLite insertion order on startup and after webhook wakes. A sweep can call `Scheduler.Drain` on the same owner. Each delivery commits its task and turn changes together with `processed_at`. Failed and deferred deliveries remain pending while the scheduler continues with later rows.

An explicit review request for the bot on a human PR queues `REVIEW` using only upstream access. An issue assignment queues `CODE` once the bot is still assigned and its fork and default branch commit are verified. For a missing fork the scheduler records the destination before creation, shares the request across assignments and leaves [Actions disabled on the new fork](https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows#workflows-in-forked-repositories).

To choose the model before work starts, put `/model <alias>` on the first nonblank line of the issue description, then assign the issue to the bot. No bot mention is needed. The Worker checks the live description and honors a known alias only if it can verify the issue author has Write, Maintain, or Admin access. If GitHub denies the bot access to repository permissions, the Worker can still verify an active organization owner. An unverified request leaves the task’s model unchanged. Issue comments and description edits by themselves do not start work.

Inspect `inbox.routing_json` for the destination, request phase and reason for a delay or rejection. The scheduler stores `retry_after` and backs off from one to eight seconds within a 15-second window per wake. A later wake or sweep resumes due checks. After correcting a policy denial or name collision, send a fresh assignment.

On a tracked PR, mention the bot in the conversation to queue `CODE` on a bot PR or `REPLY` on a human PR. Include `/model <alias>` to forward a model request for Worker authorization. On human PRs, inline mentions queue `REPLY` only in an existing review thread. Comments never create tasks or authorize formal reviews.

On bot PRs, a commented or changes-requested review and its inline comments share one `CODE` turn without requiring a mention. The first delivery starts `REVIEW_COALESCE_WINDOW` (5 seconds by default). Later feedback can add comment IDs while the turn is queued, without delaying it. An approval alone queues nothing. Inline comments without a review ID each queue an immediate turn.

## Verify automatic CI repair

For a bot PR, the scheduler checks the confirmed head after publication, on matching upstream `pull_request` workflow completions and during `--sweep-once`. Allow both roles to use the GitHub OAuth Connector for `POST /graphql`, branch rules and Actions run and job reads. The Worker also reads failed step logs. Unverifiable requirements leave the delivery pending with a reason in `inbox.routing_json`.

A failed required Actions job can queue one repair per head. The Worker checks for reruns before invoking the agent and includes up to 250 redacted log lines. At `MAX_CI_FIX_ATTEMPTS` the Worker posts one pause comment without invoking the agent. New human instructions or a complete passing set of required checks reset the budget.

Run the local scenario with simulated Actions, billing and Worker responses using

```sh
go test -tags=integration -v ./internal/scheduler -run '^TestE2ECIRepairAcrossReplacement$'
```

The scenario covers a completion before PR linkage, duplicate and late events, changed requirements, a router restart, a replacement Worker, the pause limit and a passing rerun. Run `go test -tags=integration ./...` for the complete local suite, including Git publication and recovery after a lost comment response.

## Verify webhook recovery and latency

Run `go test ./...` for unit tests. They do not use file or network I/O; in-memory SQLite and in-process HTTP fakes are allowed. Add the `integration` build tag to also run tests that use disk, local subprocesses or network fixtures, and to enable the warm benchmark. The local suite requires no live credentials.

```sh
devenv shell -- go test -tags=integration ./...
devenv shell -- go test -tags=integration -run '^$' -bench '^BenchmarkWebhookWarm$' -benchtime=100x -count=3 ./cmd/glue-router
```

The suite sends 12 concurrent copies of one assignment and expects one `202`, eleven `200` responses and one pending row. It restarts the router before consuming the wake, reads the normalized assignment and replays the delivery. It also checks signature and organization filtering, redelivery after a SQLite write failure, and PR invalidation and Worker cleanup identity at acknowledgement and after restart.

The routing tests send signed webhooks through the handler and scheduler and inspect committed SQLite state before Worker dispatch. They cover repository grants, fork retries across a restart, review coalescing and PR closure. One test exits a child process after a turn insert and before commit, then reopens the database and verifies that draining the inbox queues the turn exactly once without another webhook.

The benchmark warms the connection with one accepted assignment, then times 100 sequential requests with distinct delivery IDs per run. Each must return `202` after the SQLite commit. Compare `max-ms` with the 100 ms warm target and check that `at-or-over-100ms` is zero. On an Apple M4 Pro running macOS, three local runs averaged 0.112–0.143 ms per request. The slowest of 300 requests took 0.329 ms.

### Deployed cold wake (E10)

1. Confirm the orchestrator Sprite is asleep. In an opted-in test repository, assign a fresh issue to the configured bot to trigger a signed delivery.
2. In the organization webhook's recent deliveries, record the delivery ID, response status and elapsed time. Confirm the Sprite woke and GitHub received `202` within 10 seconds. Keep secrets and payloads out of the timing record.
3. Trigger a fresh assignment while the router is awake and compare its acknowledgement time with the 100 ms warm target. Redeliver an accepted delivery and verify `200` with a single inbox row for that ID.

## Verify Worker sidecar lifecycle

The `worker-sidecar` test suite uses the `integration` build tag for tests that use temporary on-disk workspaces, a controlled clock and local HTTP substitutes for the orchestrator callback, Sprites gateway, `sprite-env keep-awake`, GitHub and OpenHands—no live credentials or Sprite are required.

```sh
devenv shell -- go test -tags=integration -race -v ./cmd/worker-sidecar
```

Reproduce each lifecycle failure scenario directly:

- **Lost acceptance response and retry across restart** (original deadline preserved, one prompt, one publication, duplicate POSTs progress `202` -> `200` -> `410`):
  ```sh
  go test -tags=integration -race -v -run '^TestLifecycleLostResponseRetryAcrossRestartAndProgression$' ./cmd/worker-sidecar
  ```
- **Restart near deadline with stuck tool and unresponsive Agent Server** (HTTP `/interrupt`, fallback server shutdown, blocked workspace reuse while exit is uncertain, resuming the saved conversation only after recovery):
  ```sh
  go test -tags=integration -race -v -run '^TestLifecycleRestartNearDeadlineFallbackShutdownAndConversationResume$' ./cmd/worker-sidecar
  ```
- **Interrupted result publication, failed notifications, grace expiry and restart** (orphaned `.tmp-*` cleanup, 1 initial + 3 backoff callback retries all failing, lease release at 2m grace expiry, result retrieval after restart without rerunning):
  ```sh
  go test -tags=integration -race -v -run '^TestLifecycleInterruptedPublicationFailedNotificationsGraceExpiryAndRestart$' ./cmd/worker-sidecar
  ```
- **Subsequent turn with delayed acknowledgement for a prior turn** (Turn 2 starts once Turn 1's output is durable; late `DELETE` for Turn 1 leaves Turn 2's files and keep-awake lease intact):
  ```sh
  go test -tags=integration -race -v -run '^TestLifecycleSubsequentTurnAndDelayedAckIsolation$' ./cmd/worker-sidecar
  ```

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

## Verify Worker Git and GitHub publication

Run `go test -tags=integration ./...` with Git and its `git-http-backend` installed. For just the Worker publication scenarios, run the following command.

```sh
go test -tags=integration -v -run '^TestWorker(Git|Revoked|Rejected)' ./cmd/worker-sidecar
```

The tests use divergent local repositories, a Smart HTTP gateway and a simulated GitHub OAuth connection. They drop successful write responses, reload the saved turn and check the resulting refs, PR, review and comment IDs. No GitHub account or Sprite is required.

Worker turns require `GITHUB_ORG_ID`, `GITHUB_BOT_LOGIN`, `GITHUB_API_CONNECTOR_ID` and `GITHUB_GIT_CONNECTOR_ID`. Set only the Connector IDs in the guest. Keep credentials in the gateway.

Workers support both SHA-1 and SHA-256 Git repositories. New commits use the authenticated bot's GitHub `noreply` address for authorship. Existing commits and `Co-authored-by` trailers are not rewritten.

The E07 agent adapter receives the pinned checkout at `/workspace/project`, current GitHub context and review diff. It must commit coding changes on detached HEAD and report JSON with a nonempty `summary` and an `outcome` of `PUSHED`, `NO_CHANGES`, `BLOCKED`, `COMMENT`, `REQUEST_CHANGES` or `REPLIED` as appropriate. Include a short `reason` for `BLOCKED`. Here `PUSHED` requests publication. The sidecar verifies the commit, pushes and confirms the PR before reporting success. The adapter must provide tool exit verification before publication or checkout reuse.

## Edit Worker prompts

Edit the Markdown files in [deploy/prompts](deploy/prompts). The Worker combines [shared.md](deploy/prompts/shared.md), one task file, and [output.md](deploy/prompts/output.md) for each new turn.

| Task file | What it controls |
| --- | --- |
| [code.md](deploy/prompts/code.md) | Issue implementation and follow-up changes on bot PRs |
| [review.md](deploy/prompts/review.md) | Formal PR reviews and the merge-base diff |
| [reply.md](deploy/prompts/reply.md) | Replies in the PR conversation or an inline thread |

The files use Go text templates. Keep placeholders such as `{{.Commit}}`, `{{.ReviewDiff}}` and `{{.GitHubContext}}` where you want the Worker to insert live data. Keep the JSON fields and outcome names compatible with the sidecar's validation.

Deploy these files alongside the model catalog. The default directory is `deploy/prompts` relative to the Worker's launch directory. Set `MYLCA_PROMPTS` to use another directory outside the project checkout. Edits on the Worker apply to the next turn without a rebuild or restart. Retries reuse the original prompt.

## Worker Agent Server development

Devenv supplies Python 3.13 and uv. The project locks Agent Server, SDK and tools together in `uv.lock`. To install the local runtime and check conversation persistence on loopback, run

```sh
devenv shell -- uv sync --frozen
devenv shell -- env MYLCA_TEST_AGENT_SERVER=1 go test -tags=integration -v ./internal/openhands
```

Without `MYLCA_TEST_AGENT_SERVER=1`, the `devenv shell -- go test -tags=integration ./...` suite uses local fixtures and requires no provider credentials or Python package downloads. The Worker launches the pinned executable from `MYLCA_AGENT_SERVER` (set by devenv) or `agent-server` on the template's PATH. The server binds to loopback on port 8000. Its conversation files and logs live under `/workspace/.context`.

Run `devenv test` for the complete suite. It syncs the frozen environment and runs Go tests with the race detector, integration tag and real Agent Server checks. Local streaming fixtures exercise both OpenAI-compatible and Gemini requests, terminal tool calls, model switching and restart. The tests do not require live provider connections.

The Worker reads `deploy/models.yaml` relative to its launch directory. Set `MYLCA_MODELS` to an absolute catalog path when launching elsewhere. Each selected provider must have one allowed Connector. A PR conversation mention can include `/model <alias>` if its author has current write access.

Set `reasoning_effort` on each model alias in the catalog, or use **Reasoning Effort** in the installer. Values are `none`, `low`, `medium`, `high`, and `xhigh`; omitting it defaults to `medium`. The Worker passes the setting to OpenHands; the model and provider determine which levels take effect. Switching models with `/model <alias>` also uses the new alias’s effort setting.

## Run the local Fly.io graphical installer

To provision `mylca` on Fly.io Sprites 2 through a guided local web UI, run the installer from the default development shell. If you need to sign in with `flyctl` to create a token, run `devenv --profile operator shell -- flyctl auth login` first. Skip that step if you already have a token to paste into the UI.

```sh
devenv shell -- go run ./cmd/mylca install
```

Run from the repository root. Leave the binary fields blank to build both Go commands for each Sprite's Linux architecture, or supply readable local Linux binaries. The template installs the pinned tools, warms a baseline `devenv` shell and starts the loopback Agent Server through the sidecar before checkpointing.

The installer pre-fills `FLY_BILLING_URL` from the Fly organization slug. Override it if you use a custom HTTPS billing endpoint. If the endpoint requires authentication, provide a separate read-only `FLY_BILLING_TOKEN`. The installer checks the current period's gross `usage_cents` before credits. Without a working billing endpoint, new turns stay queued.

Verification uses the orchestrator's scoped credentials to fork and inspect a disposable Worker, then checks Connector isolation, private routes, loopback Agent Server access, sandboxed Nix builds, HTTPS and host egress policy. The orchestrator destroys the disposable Worker even after a failed check. If its destroy grant fails, remove the named Worker manually before retrying.

### OpenRouter models

In **Model Catalog**, click **Add OpenRouter Model** and enter the full OpenRouter model ID (for example, `openai/gpt-4.1-mini`). When you leave **Upstream Model**, an empty **Alias** fills with the part after the slash, such as `gpt-4.1-mini`. You can enter your own alias instead. Choose a model that supports tool calling. Set the default alias to your new alias if desired. Remove the Gemini and OpenAI rows if you want an OpenRouter-only deployment; the installer only requests keys for providers in the catalog.

Enter your OpenRouter API key in the write-only field. The installer provisions Fly's OpenRouter Connector for Workers; the key is not put in the Worker catalog or environment. For manual deployments, grant Workers access to one OpenRouter Connector and use `connector_provider: openrouter` and `upstream_model: openai/gpt-4.1-mini` in `deploy/models.yaml`.

### GitHub readiness

Preflight checks the bot's classic PAT (exactly `repo` and `workflow`), canonical organization login and numeric ID, and organization-wide base permissions, private forking and fork PR policies. It repeats these checks before provisioning. A failed check or unconfirmed identity blocks installation. **Unverifiable** means review the setting in GitHub; it is not a pass. The installer does not audit individual repositories or bot forks.

For privileged checks, supply a separate operator token with read access to the organization's administration, Actions policies and webhooks. The installer makes only GitHub GET requests with this credential; it is not saved in run state or sent to Fly. Leave it blank to review privileged settings manually. Never give the bot administrator permissions.

Use the [onboarding checklist](docs/github-onboarding.md#before-granting-access-to-a-repository) before granting the bot Read access to a repository. Review [credentials and spending](docs/github-onboarding.md#credentials-and-spending) before the first token expires.

After installation, [connect the signed GitHub organization webhook](docs/github-webhook.md) using the handoff URL. Refresh GitHub checks to inspect the saved settings, then verify delivery and deduplication separately.

### Local Fly authentication

The installer checks `FLY_API_TOKEN` on startup and never reads `~/.fly/config.yml` or creates a token during discovery. To create a short-lived organization token, run this before launching the installer, replacing `ORG` with your organization slug:

```sh
export FLY_API_TOKEN="$(fly tokens create org --org ORG --expiry 1h)"
```

Keep the `FlyV1 ` prefix when pasting a token into the UI. The installer binds strictly to `127.0.0.1` (default port `8090`), prints the local URL and opens your browser automatically. Pass `--port 0` to pick an available port or `--no-open` to suppress launching the browser. It validates configuration against `internal/config`, runs a read-only preflight check, streams redacted provisioning progress over Server-Sent Events and smoke-tests the deployment with a disposable Worker before printing the GitHub organization webhook handoff summary.

## Update an existing Fly.io installation

Set `MYLCA_ORG` to use the same Fly organization for `mylca status` and any `mylca update` target. An explicit `--org` overrides it for that invocation.

Set `FLY_API_TOKEN` to a token with management access to the target Sprites. The updater talks directly to the Sprites SDK; it does not read `~/.fly/config.yml` or invoke the Fly CLI. If you need to create a token, you can use `fly tokens create sprites` once:

```sh
export FLY_API_TOKEN="$(fly tokens create sprites --org YOUR_FLY_ORG --name mylca)"
go run ./cmd/mylca update orchestrator --org YOUR_FLY_ORG
go run ./cmd/mylca update worker --org YOUR_FLY_ORG
```

Both commands build for the target Sprite's architecture. Pass `--source` for a different checkout or `--binary` for a prebuilt Linux executable. Use `--orchestrator`, `--router-service`, and `--worker-service` for nondefault names; the Worker template is read from the router, and `--template` can assert the expected name. See each subcommand's `--help` for flags.

`orchestrator` replaces the router executable and restarts its service without replacing the database or service configuration. Back up state separately before deploying a binary with a schema migration; executable rollback does not restore the database.

`worker` updates the existing template's sidecar, cold-boots it, checks both services, and activates the new checkpoint in both the router and the daily sweeper. It leaves models, prompts, tools, Connectors and existing Workers unchanged. With `--upgrade-existing`, it also updates idle Workers tracked in that orchestrator's database. That option requires `sqlite3` on the router and pauses webhook intake and scheduled sweeps for the upgrade. Don't run manual sweeps or another updater at the same time. Busy Workers are skipped; rerun when they are idle. Review GitHub webhook deliveries for failures during the maintenance window.

To change configuration without rebuilding either binary:

```sh
go run ./cmd/mylca update worker-config --org YOUR_FLY_ORG --models deploy/models.yaml --prompts deploy/prompts
go run ./cmd/mylca update orchestrator-config --org YOUR_FLY_ORG --turn-timeout 30m --max-concurrent-workers 3
```

`worker-config` takes either input or both and activates a new checkpoint for future Workers. Existing Workers keep their prompts and models. Keep the current default alias and aliases used by live tasks in the replacement catalog. To change the default, first add the new alias with `worker-config`, then select it with `orchestrator-config --default-model ALIAS`.

`orchestrator-config` changes only the supplied tuning flags and keeps the sweeper in sync. The updater restores the prior router and sweeper settings if activation fails. If a previous rollout left an old Worker checkpoint in the sweeper file, either configuration rollout brings it back in sync with the router.

### Rotate the orchestrator's Sprites credentials

```sh
export FLY_API_TOKEN="$(fly tokens create sprites --org YOUR_FLY_ORG --name mylca-rotation)"
go run ./cmd/mylca update credentials --org YOUR_FLY_ORG
```

Use a separate management token that can mint and revoke children; do not add narrowing flags such as `--expiry` when creating it. Rotation mints two scoped credentials valid for up to 30 days, updates the webhook service and daily sweeper, and restarts the router. Once both configurations are verified, it revokes the superseded child tokens from both configurations. Fly's revocations may take a short time to reach all API servers.

If activation fails, the updater attempts to restore the prior configuration and revoke the unused replacements. If revocation fails after activation, the replacements stay active and the error lists the old token IDs to revoke manually. The command refuses to revoke a deployed root token because that could disable other credentials; migrate such deployments to scoped child tokens before using this command.

Rotation requires the configured Worker template name, but does not require an existing Worker checkpoint or create a new one. It does not modify the database or rebuild binaries. Use `--orchestrator` and `--router-service` for nondefault names; `--template` can assert the configured Worker template.

## Inspect an existing installation

`mylca status` prints the most recent turns plus totals for a deployment: tasks by state and kind, turns by status, mode and trigger, delivery totals, and the three tasks with the most turns. `--json` prints the same report as JSON for scripts; `--limit` sets how many recent turns to show, and `--orchestrator`/`--router-service` select nondefault names.

```sh
export FLY_API_TOKEN="$(fly tokens create sprites --org YOUR_FLY_ORG --name mylca)"
go run ./cmd/mylca status --org YOUR_FLY_ORG
```

It reads the database by running `glue-router dbdump` on the orchestrator over the Sprites API. The router opens its own database read-only and prints a JSON snapshot, so the report reflects live state in the `-wal` without copying files or needing any extra tool on the Sprite. `dbdump` was added to the router, so an orchestrator deployed before this change must be updated with `mylca update orchestrator` before `status` works.
