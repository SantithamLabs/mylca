# Technical Specification: `mylca` — Zero-Idle GitHub Coding Agent

## 1. Overview & Core Invariants

**`mylca`** (*My Little Coding Agent*) is a GitHub collaborator agent backed by **OpenHands Agent Server** (`openhands-agent-server`) and **Fly.io Sprites 2** microVMs. Target repositories primarily manage their toolchains, services, and test runners with **`devenv` and Nix**. A lightweight Go service (**`glue-router`**) runs inside a sleeping **Orchestrator Sprite**, while each active issue or pull request runs inside its own persistent, sleeping **Worker Sprite** forked from a Nix-enabled template checkpoint. V1 serves the operator’s side projects in one GitHub organization. The orchestrator handles webhooks, scheduling and Sprite lifecycle. Workers fetch from and publish to GitHub as the bot through Fly Connectors.

### Core Invariants

1. **Human-Collaborator GitHub Semantics:** Grant the configured bot account explicit `Read` access on participating public and private repositories in the configured GitHub organization. The bot pushes branches only to verified forks of matching visibility that it owns (`{bot_login}/{repo}`), cannot push directly to upstream branches or merge PRs, submits formal PR reviews only when explicitly requested as a reviewer, and implements and tests assigned issues.
2. **Scale-to-Zero Compute:** Both the Orchestrator Sprite and all Worker Sprites run with `auto_idle: true` (`idle_timeout_ms: 30000`) and manage bounded local `keep-awake` leases only while actively processing work. Idle Sprites incur only cold storage charges.
3. **Bot-Scoped GitHub Access:** Both roles use the GitHub OAuth Connector for all GitHub API calls. Only Workers use the Custom API Connector for Git over HTTPS. Neither Sprite ever receives a GitHub access token. GitHub enforces Read access upstream by default. Repositories can opt into Triage for automatic review requests without permitting upstream pushes or merges. Keep the webhook secret, Fly control-plane and billing credentials, and model-provider keys outside Workers.
4. **Bounded Per-PR Continuity (30-Day Inactivity Cutoff):** A Worker Sprite persists across follow-up review comments and GitHub Actions failures on its PR—preserving its `/nix/store`, build cache, and OpenHands conversation—until the PR is merged/closed **or** the task has been inactive for 30 days. Inactive Worker Sprites are deleted after 30 days even if their PR remains open; the task remains dormant in SQLite. The next qualifying turn on that open PR forks a fresh Worker Sprite from current Git state with a new conversation.
5. **On-Demand Agent Canvas UI:** An operator can attach a local `agent-canvas --frontend-only` UI to any Worker Sprite over an authenticated `fly sprites proxy` tunnel.

---

## 2. Topology, Trust Boundaries & Timing Constants

```mermaid
sequenceDiagram
    participant GH as GitHub Webhook, API & Git
    participant Orch as Orchestrator Sprite (glue-router)
    participant Billing as Fly Organization Usage
    participant S2 as Sprites 2 Host & Connector Gateway
    participant Work as Worker Sprite (worker-sidecar + Agent Server)

    GH->>Orch: Signed Webhook POST (wakes public webhook service)
    Orch-->>GH: 202 Accepted (HMAC + organization ID + durable inbox)
    Orch->>S2: Check bot identity, access and eligibility via GitHub OAuth
    S2->>GH: Authenticated API requests
    opt First qualifying issue assignment with no bot fork
        Orch->>S2: Request a fork into the bot account
        S2->>GH: POST fork via GitHub OAuth
        GH-->>S2: 202 Accepted
        S2-->>Orch: Fork creation pending
    end
    opt Coding task
        Orch->>S2: Verify fork identity and readiness via GitHub OAuth
    end
    break GitHub fork pending or ineligible
        Orch->>Orch: Record the reason and defer or stop routing
    end
    Orch->>Billing: Read current organization usage before admitting work
    Billing-->>Orch: Billing period and gross usage in USD cents
    break Budget unavailable, threshold reached or concurrency full
        Orch->>Orch: Keep turn queued and release idle lease
    end
    Orch->>Orch: Atomically reserve one execution slot
    opt New or dormant task
        Orch->>S2: Fork Worker from checkpoint
        Orch->>Work: Check private sidecar readiness after verifying Worker identity
    end
    Orch->>Work: POST turn metadata over .sprite.internal (wakes Worker)
    Work->>Work: Acquire local sprite-env keep-awake lease
    Work-->>Orch: 202 Turn Accepted (Orch drops local lease when idle & sleeps)
    Work->>S2: Verify eligibility and read context via GitHub OAuth
    Work->>S2: Fetch refs via Custom API Connector
    S2->>GH: Authenticated Git fetch
    loop OpenHands Turn inside devenv / Nix workspace
        Work->>S2: Agent Server calls the selected model at the Connector URL
        S2-->>Work: Stream model output and tool-call deltas
    end
    opt Coding turn with changes
        Work->>S2: Push verified fork branch via Custom API Connector
        S2->>GH: Authenticated Git push
    end
    Work->>S2: Publish PR, review or comment via GitHub OAuth
    S2->>GH: Authenticated API request
    Work->>Orch: POST /internal/v1/turns/{turn_id}/notify (wakes Orch)
    Orch->>Work: GET /internal/v1/turns/{turn_id}/result
    Orch->>Work: DELETE /internal/v1/turns/{turn_id} (Worker releases local lease)
```

### Trust Zones

The table below summarizes component exposure and stored secrets under a standard Sprites 2 setup; cold-wake latency and cache behavior vary with host state and repository size.

| Component | Sprite Label | Inbound Surface | Outbound Surface | Provisioned Credentials |
| --- | --- | --- | --- | --- |
| **Orchestrator Sprite** (`orchestrator`) | `role=orchestrator` | Public `webhook` (`:8080`); private `callback` (`:8081`, granted to `role=worker`) | GitHub OAuth Connector for eligibility, bot fork creation and CI, `api.sprites.dev`, read-only Fly organization usage (§8.1), internal `sidecar` (`:8001`) on `role=worker` | `GITHUB_WEBHOOK_SECRET`, `SPRITES_API_TOKEN`, `SPRITES_WORKER_READ_TOKEN`, scoped billing read credential if required (§8.1) |
| **Worker Template** (`worker-template`) | `role=worker` | Stopped source for Checkpoint `v1` (pre-baked with Nix, `devenv`, OpenHands) | Default outbound networking for bootstrap and build downloads | None |
| **Per-Task Worker** (`wk-{repo_id}-{num}-g{generation}`) | `role=worker` | Private `sidecar` (`:8001`, granted to `role=orchestrator`) and Agent Server on loopback (`127.0.0.1:8000`, reached by the operator tunnel) | GitHub OAuth, Git and model Connectors, internal `callback` on `orchestrator` and default outbound networking | None |
| **GitHub OAuth Connector** (Fly host) | Orchestrator and task Workers | Host gateway | `https://api.github.com` | Bot OAuth token |
| **Custom API Connector for Git** (Fly host) | `role=worker` | Host gateway | `https://github.com` under the organization and bot prefixes (§4.1) | Bot login and classic PAT encoded for HTTP Basic |
| **Model Connectors** (Fly host) | `role=worker` | Host gateway | Configured model APIs (§7.3) | Provider API keys |

### Centralized Timing & Limit Constants

| Parameter | Default | Purpose |
| --- | --- | --- |
| `idle_timeout_ms` | `30000` (30s) | Sprites 2 auto-suspend delay once active connections and leases clear |
| `lease_ttl` / `lease_renew_every` | `10m` / `3m` | Local `sprite-env keep-awake` lease duration and background renewal cadence |
| `max_concurrent_workers` | `2` | Maximum simultaneous Worker turns across all repositories served by this orchestrator |
| `fly_monthly_budget_cents` | `1800` ($18) | Pause new work at this much reported Fly organization usage before credits in the current billing period |
| `turn_timeout` | `20m` | Hard deadline from first dispatch through agent and tool termination, including retries and restarts |
| `review_coalesce_window` | `5s` | Delay before acting on a batch of review feedback on a bot PR |
| `max_ci_fix_attempts` | `3` | Consecutive autonomous GitHub Actions repair turns allowed per PR before pausing for a human |
| `inactive_worker_ttl` | `30d` | Inactivity threshold after which the sweeper deletes a Worker Sprite (including open PRs) |

---

## 3. GitHub Organization & Repository Onboarding

Set `GITHUB_BOT_LOGIN` to the GitHub username of the dedicated bot account for this deployment, without the leading `@`. Use this login for sender and mention matching, assignments, review requests, Connector identity verification and fork ownership. Compare logins case-insensitively. In the examples below, `{bot_login}` denotes this account. The `mylca/issue-{N}` branch prefix comes from the product name.

### One-time setup

1. Add the dedicated bot to `{ORG}` with organization base permissions set to **No permission**. Enable private forking into the bot’s personal account and authorize the OAuth application and classic PAT under the organization’s policies. Use the organization’s canonical login for `{ORG}` in Connector paths. [Fork visibility and policies](https://docs.github.com/en/pull-requests/reference/forks)
2. Use unprivileged `pull_request` jobs for fork code, keep secrets and write tokens out of those jobs and leave Actions disabled on bot forks. For private upstreams, enable fork PR workflows with mandatory approval and disable sending write tokens, secrets and variables. For public upstreams, require approval for all external contributors. Organization members can still trigger workflows without approval. Declare required checks in GitHub rulesets or branch protection for the PR’s base branch. [GitHub Actions fork settings](https://docs.github.com/en/repositories/managing-your-repositorys-settings-and-features/enabling-features-for-your-repository/managing-github-actions-settings-for-a-repository)
3. Authorize Fly’s **GitHub OAuth Connector** as the dedicated bot with `repo` and `read:org`. Allow `GET /orgs/{ORG}/memberships/{username}` through the Connector. Verify on public and private test repositories that the bot can read the upstream and fork, create forks and open cross-owner PRs. Configure the **Custom API Connector** separately with an expiring classic PAT from the same bot with exactly `repo` and `workflow`. Git needs access across the organization and bot namespaces, including permission to change workflow files on the fork. Limit the bot’s explicit grants to opted-in upstreams and its forks. Provision and rotate both credentials outside Sprites. [GitHub PAT permissions](https://docs.github.com/en/authentication/keeping-your-account-and-data-secure/managing-your-personal-access-tokens) · [OAuth scopes](https://docs.github.com/en/apps/oauth-apps/building-oauth-apps/scopes-for-oauth-apps#available-scopes)
4. Set `GITHUB_ORG_ID` to the numeric ID of the GitHub organization. Configure one organization webhook with `application/json` and `GITHUB_WEBHOOK_SECRET` at the public `POST /webhooks/github` endpoint. Subscribe to Issues, Issue comments, Pull requests, Pull request reviews, Pull request review comments and Workflow runs. Leave Check suites disabled.

### Onboard a repository

For a public or private repository owned by the configured organization and covered by its fork and CI policies, **grant the bot Read access on GitHub**. This is the only onboarding step. Public visibility alone never opts a repository in. The next qualifying event takes effect without any Connector changes, repository registration or router restart.

On the first qualifying issue assignment, the scheduler creates the `{bot_login}/{repo}` fork if missing and verifies it before starting a Worker (§6.2). [GitHub fork visibility](https://docs.github.com/en/pull-requests/reference/forks#visibility-of-forks) follows the upstream. Commits pushed to a public fork are public even before a PR opens. Private upstreams require private forks. A human PR review request needs only the upstream. Resolve repository renames by numeric ID. To stop new work, revoke the bot’s upstream access on GitHub. Cleanup remains available (§8.2).

---

## 4. Security & Data Boundaries

### 4.1 GitHub Connectors and network

The operator manages both connections in Fly outside the Sprites. The gateway authenticates the calling Sprite and adds the credential upstream. Never deliver GitHub tokens or encoded credentials to either guest, including through environment variables, sidecar requests, Git configuration, logs, conversations or checkpoints. Rotate credentials at the Connector and verify access from existing Sprites. The orchestrator keeps `GITHUB_WEBHOOK_SECRET` solely for inbound signature checks. [Fly Connector policies](https://docs.fly.io/sprites/concepts/connectors)

**Discovery.** Configure `GITHUB_BOT_LOGIN` and the non-secret `GITHUB_API_CONNECTOR_ID` on both roles. Set `GITHUB_GIT_CONNECTOR_ID` only on the Worker template for its forks. Resolve each ID and provider against allowed `connections` from `GET http://sprite.internal/v1/gateway/list` before scheduler GitHub work and each Worker turn, including after restart. Use the matching `gateway_base_url` on the internal gateway. Workers resolve the Git connection only for turns requiring Git. Reject missing, restricted, ambiguous or mismatched connections. Report the failure without credentials. Never fall back to a direct GitHub client, local token or another account. Keep webhook intake, result retrieval, cancellation and cleanup independent of discovery. [Sprites 2 discovery](https://docs.fly.io/sprites/sprites-2/connectors)

**GitHub API.** Grant the built-in `github` OAuth Connector to the orchestrator and task Workers. Verify `GET /user` matches `GITHUB_BOT_LOGIN` before using the connection for work. Route all REST and GraphQL requests through its gateway URL, including fork readiness, CI, PRs, reviews and comments. Set the `go-github` base URL with a trailing slash. Preserve the gateway path prefix in adapters and pagination. Send no client authorization header. Configure the API policy once for required routes across the deployment. Allow `GET /user/repos` for explicit access checks (§6.2), include numeric repository lookups and use owner prefixes for named repository routes such as `/repos/{ORG}/*` and `/repos/{bot_login}/*`. Verify access from both roles. Keep temporary Actions log download URLs out of diagnostics and agent context.

**Git transport.** Restrict a `custom_api` Connector to `role=worker`, which the stopped template and its forks carry. Do not add a Sprite name prefix: Fly rejects scoped forks into protected prefixes. Set `base_api_url` to `https://github.com`, `auth_method` to `header`, `auth_header_prefix` to `Basic` and `access_token` to the single-line Base64 encoding of `{bot_login}:{PAT}` without a trailing newline. Treat that value as a secret. Verify the PAT owner outside the Sprites at setup and rotation. [Custom API fields](https://docs.fly.io/sprites/api/connectors/create-a-custom-api-connector)

Set the Git Connector’s `allowed_endpoints` once to `["/{ORG}/*", "/{bot_login}/*"]` after substituting the two canonical logins. Verify the saved policy. Only a change to an owner login requires updating these prefixes. Repository additions, renames within an owner and access revocations require no Connector edits. Keep Connector administration outside both Sprites.

[Fly path rules](https://docs.fly.io/sprites/concepts/connectors#endpoint-allow--and-block-lists) match exact paths or trailing-wildcard prefixes. These prefixes admit all paths under both owners, including upstream receive-pack requests and non-Git paths. [GitHub’s Read role](https://docs.github.com/en/organizations/managing-user-access-to-your-organizations-repositories/managing-repository-roles/repository-roles-for-an-organization) prevents upstream writes. Reject unexpected upstream write access at admission and recheck permissions before publication. The sidecar restricts pushes to the verified fork and task branch (§4.2).

Leave host egress rules empty for builds. Treat Worker code, tests and agent tools as able to use every granted Connector operation, read accessible private data and write to other bot-owned forks. Neither the Connector nor the sidecar isolates untrusted code to a single branch. Keep the dedicated bot’s GitHub grants limited to the intended repositories. In a mixed deployment, untrusted code from public PRs can use shared Connectors to access private repositories. Keep private content out of public commits, comments and reviews.

Keep model credentials in Connectors and apply provider-side quotas separately from the Fly budget. The sidecar truncates failed step logs to the last 250 lines and redacts common credential patterns before adding them to agent context. GitHub log masking is best effort.

### 4.2 Worker GitHub operations

The sidecar reads current issue, PR and CI context through GitHub OAuth. For fetch, ref checks and push, build the remote as `{gateway_base_url}/{owner}/{repo}.git` using the Git Connector and canonical names verified by numeric ID. Run Git with trusted configuration, no credential helpers or prompts, no URL rewrites and no HTTP redirects. Ignore repository-supplied remote URLs. Fetch into a Worker-local repository.

| Turn | Starting commit |
| --- | --- |
| Initial issue | Upstream `refs/heads/{pr_base_ref}` |
| Coding on a bot PR | Expected fork branch `refs/heads/mylca/issue-{issue_number}` |
| Human PR review or reply | Upstream `refs/pull/{pr_number}/head` |

Use only `info/refs` and `git-upload-pack` for upstream Git operations. Use `git-receive-pack` only on the verified bot fork. Before work and publication, repeat the upstream eligibility checks in §6.2. Check that the issue is still assigned or the PR and review request are still eligible. Pin the worktree to the fetched head. Before publishing, recheck that the target remains eligible and the head has not changed. For coding, verify the bot-owned fork against the stored fork ID, upstream parent ID and current upstream visibility before fetching or pushing. Stop publication if visibility changes during the turn or the fork has detached. Push only a fast-forward update to the expected fork branch. Require an explicit review request for a formal review, pin reviews to the fetched commit, and use `COMMENT` or `REQUEST_CHANGES`.

A December 2026 Custom API test against a disposable Git server accepted a 32,000,000-byte request body and rejected 32,000,001 bytes with HTTP `413`. This observed limit applies to the encoded push request, including pack data and protocol overhead. A 40 MiB fetch succeeded. On `413`, reconcile the fork ref before reporting the outcome. If the ref remains unchanged or a new branch was never created, return `BLOCKED` with the size reason. Never retry the same oversized push or bypass the gateway.

Post inline replies in the original review thread and general replies in the PR conversation.

Request review from the issue author after opening a bot PR and after publishing changes in response to feedback, but not after automatic CI repairs. Skip an outstanding request or a review already submitted by the author on the published head. See [automatic review requests](github-onboarding.md#automatic-review-requests) for permissions.

The Worker publishes through the Connectors and returns a small outcome with the PR number and pushed SHA when applicable. The orchestrator uses the outcome for routing and lifecycle. A callback carries only the turn ID and lets the orchestrator fetch the result through the private sidecar.

---

## 5. Repository Layout & Dependencies

Pin compatible releases of [go-github](https://github.com/google/go-github) and the [Fly Sprites Go SDK](https://docs.fly.io/sprites/sprites-2/sdks). Use their supported methods and isolate any remaining HTTP calls in small adapters.

```text
mylca/
  cmd/
    glue-router/          # Orchestrator Sprite (:8080 public webhook, :8081 internal notify)
      main.go
    worker-sidecar/       # Worker Sprites (:8001 internal turn API)
      main.go
  internal/
    config/               # Env config, GitHub identity and Connector IDs, timing constants, models.yaml loader
    connectors/           # Shared gateway discovery and Connector selection
    github/               # HMAC verifier, event normalizer, OAuth gateway client
    gitwork/              # Worker-local fetch, worktree and fast-forward fork push
    lease/                # Ref-counted local sprite-env keep-awake manager
    store/                # SQLite WAL schema, task/turn state transitions, reconciliation queries
    openhands/            # Local 127.0.0.1:8000 conversation client
  deploy/
    provision-template.sh # Installs Nix + devenv + OpenHands, warms store and checkpoints
    provision-orch.sh     # Sets up orchestrator Sprite, trimmed service grants, daily cron sweeper
    models.yaml           # Model alias -> Connector match & upstream model ID
  go.mod
```

---

## 6. Component 1: `glue-router` (Orchestrator Sprite)

### 6.1 SQLite Schema (`/var/lib/orchestrator/state.db`)

Enable WAL and set `busy_timeout=5000` and `foreign_keys=ON` on each connection. Use sortable UTC timestamps throughout.

```sql
CREATE TABLE IF NOT EXISTS tasks (
    id                 TEXT PRIMARY KEY,              -- UUIDv7
    repo_id            INTEGER NOT NULL,
    repo_full_name     TEXT NOT NULL,                 -- e.g. "my-org/payments"
    fork_repo_id       INTEGER,                       -- Verified bot fork for coding tasks
    issue_number       INTEGER,
    pr_number          INTEGER,
    branch_name        TEXT,                          -- Always "mylca/issue-<N>" for bot-authored PRs
    pr_base_ref        TEXT NOT NULL,                 -- e.g. "main"
    is_bot_authored_pr INTEGER NOT NULL DEFAULT 0,    -- 1 = bot fork PR; 0 = human PR review
    generation         INTEGER NOT NULL DEFAULT 0,
    sprite_name        TEXT UNIQUE,                   -- NULL after confirmed deletion
    last_pushed_sha    TEXT,                          -- Confirmed bot push, used for CI correlation
    model_alias        TEXT NOT NULL,                 -- e.g. "gemini-4-neon"
    ci_fix_attempts    INTEGER NOT NULL DEFAULT 0,    -- Consecutive autonomous CI-fix turns on this PR
    ci_pause_notified  INTEGER NOT NULL DEFAULT 0,
    state              TEXT NOT NULL CHECK (state IN ('PROVISIONING','ACTIVE','DORMANT','DESTROYED')),
    destroy_reason     TEXT,                          -- PR_CLOSED | MANUAL
    last_active_at     TEXT NOT NULL,
    created_at         TEXT NOT NULL,
    updated_at         TEXT NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_tasks_active_pr
    ON tasks(repo_id, pr_number) WHERE pr_number IS NOT NULL AND state != 'DESTROYED';

CREATE UNIQUE INDEX IF NOT EXISTS idx_tasks_active_issue
    ON tasks(repo_id, issue_number) WHERE issue_number IS NOT NULL AND state != 'DESTROYED';

CREATE TABLE IF NOT EXISTS inbox (
    delivery_id        TEXT PRIMARY KEY,              -- X-GitHub-Delivery
    repo_id            INTEGER NOT NULL,
    event_type         TEXT NOT NULL,
    payload_json       TEXT NOT NULL,                 -- Normalized fields needed for routing
    received_at        TEXT NOT NULL,
    retry_after        TEXT,                          -- earliest retry for a deferred delivery
    routing_json       TEXT,                          -- reason and any pending fork destination and phase
    processed_at       TEXT                           -- NULL while pending
);

CREATE TABLE IF NOT EXISTS turns (
    id                 TEXT PRIMARY KEY,              -- UUIDv7, stable across retries
    task_id            TEXT NOT NULL REFERENCES tasks(id),
    dedup_key          TEXT NOT NULL,                 -- Logical event key from §6.2
    trigger_type       TEXT NOT NULL,
    mode               TEXT NOT NULL CHECK (mode IN ('CODE','REVIEW','REPLY','NOTICE')),
    payload_json       TEXT NOT NULL,
    status             TEXT NOT NULL CHECK (status IN
                         ('QUEUED','RUNNING','COMPLETED','FAILED','SUPERSEDED')),
    queued_at          TEXT NOT NULL,
    ready_after        TEXT NOT NULL,
    started_at         TEXT,
    dispatched_at      TEXT,                          -- Set before first dispatch attempt
    deadline_at        TEXT,                          -- Frozen at first dispatch, even if configuration changes
    finished_at        TEXT,
    error_message      TEXT,
    UNIQUE(task_id, dedup_key)
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_turns_one_active
    ON turns(task_id) WHERE status = 'RUNNING';
```

Task state describes the Worker lifecycle. Derive whether it is busy from `turns`. Use numeric `repo_id` for identity and refresh the display name on repository renames. Create new tasks in `PROVISIONING` with generation zero and no reserved name. A task keeps the same issue number when it acquires a PR number.

Name each Worker `wk-{repo_id}-{num}-g{generation}`, where `num` is the issue number if present, otherwise the PR number. In one SQLite write transaction, allocate one above the largest prior generation for that repository and number, including destroyed rows. Persist the name before forking. Reuse the reservation on retry. [UUIDv7 prefixes encode time](https://www.rfc-editor.org/rfc/rfc9562.html#section-5.7) and are unsuitable as generation counters.

### 6.2 Webhook Ingestion & Event Routing

`POST /webhooks/github` performs no external calls. Target a warm response under 100 ms and respond within GitHub's 10-second deadline on a cold wake.

1. Verify the raw payload against `X-Hub-Signature-256` (reject mismatches with `401`). Ignore deliveries whose signed `organization.id` is missing or differs from `GITHUB_ORG_ID` with `200`.
2. Accept `pull_request.closed` and `workflow_run.completed` regardless of sender. Ignore other events from the configured bot account and unsupported events.
3. Insert the normalized event into `inbox` once per delivery ID. For a matching closure, immediately invalidate the task and any unfinished turns in the same transaction (§8.2). Leave deletion to the scheduler.
4. After commit, signal the scheduler and return `202`. A duplicate returns `200` without repeating effects. Return a retryable error on storage failure. Monitor failed deliveries for redelivery.

The scheduler owns event routing, provisioning and teardown. Workers check current GitHub state when they execute a turn. Commit routing changes and `processed_at` together. Retry pending rows on wake. Match tasks by numeric repo ID and issue or PR number. **All non-destroyed tasks, including `DORMANT`, participate in routing.** The Worker revalidates current GitHub state because [deliveries may arrive out of order](https://docs.github.com/en/webhooks/testing-and-troubleshooting-webhooks). Use the delivery ID as the turn key unless specified below.

**Repository eligibility.** Through the GitHub OAuth Connector, resolve the upstream by numeric repository ID. Require an organization owner with `owner.id == GITHUB_ORG_ID`, `visibility` of `public` or `private`, and bot read access without upstream write access. Reject other owners and visibility values, including `internal`. Human PR reviews and replies require only the upstream to qualify. For existing coding tasks, recheck the stored fork ID so a rename or replacement cannot redirect writes.

**Explicit access.** For public repositories, a successful read or `permissions.pull` alone cannot establish enrollment. Match the numeric upstream ID in the bot’s [explicit repository grants](https://docs.github.com/en/rest/repos/repos#list-repositories-for-the-authenticated-user) via `GET /user/repos?visibility=public&affiliation=collaborator,organization_member`. Follow pagination through the OAuth gateway until a match or exhaustion. With organization base permission set to **No permission**, a direct or team grant enables work. Defer on an incomplete check. After revocation, continued public readability cannot authorize a turn or write.

**Sender eligibility.** Before creating a fork, creating a task, queuing a turn, or merging review feedback from an assignment, review request, review or comment, verify that the signed sender's numeric GitHub user ID has active membership in the configured organization. Outside collaborators and pending invitations do not qualify. If GitHub is unavailable, leave the delivery pending without queuing work. PR closures still invalidate work independently of membership. Workflow completions only wake independent CI reconciliation for a tracked bot PR and its recorded push.

**First issue assignment.** Verify the live issue is still assigned to the configured bot account and discover `{bot_login}/{repo}` using the upstream's current name. If the fork is absent, call `POST /repos/{owner}/{repo}/forks` through GitHub OAuth and omit `organization` so the destination is the authenticated bot account. For an existing fork, verify bot ownership, bot write access, matching visibility and a GitHub-reported parent ID equal to the upstream ID. Apply the same checks to a newly created fork, confirm its default branch ref and commit are readable through the API, and leave Actions disabled on it. Persist the verified fork ID on the coding task. [GitHub fork API](https://docs.github.com/en/rest/repos/forks#create-a-fork)

**Fork readiness and recovery.** GitHub's `202` acknowledges a fork request. Keep the assignment pending in the durable inbox while creation or verification is in progress. Record the destination before requesting creation and persist the request phase, reason and retry time. Schedule short, bounded readiness retries with backoff while the scheduler is awake. Allow unrelated deliveries to proceed. If the retry window ends, release the local lease and resume on the next wake or daily sweep. Coalesce creation attempts by upstream ID. After a `202`, retry only readiness checks. Look up the recorded destination before retrying an ambiguous request or resolving a name conflict. A same-name repository with the wrong parent or visibility, or a confirmed policy denial, blocks the assignment. Record the reason for the operator and resume on a fresh qualifying assignment after the problem is corrected. Recheck the live assignment before queueing work after a wait.

Check eligibility before creating a task and again before admitting any turn, including reactivation. Keep GitHub calls outside SQLite transactions. Recheck task state and recorded identities in the write transaction. Pending or ineligible work cannot reserve a slot, start a deadline, or create or wake a Worker. Record access or fork problems for operators. On transient GitHub errors, defer verification for retry. Process terminal cleanup from durable task state even if bot access has been revoked.

| Event | Eligibility and action |
| --- | --- |
| `pull_request.closed` | Terminate the matching task even if the bot closed the PR. |
| `issues.assigned` | Confirm the assignment to the configured bot account. For a new task, find or create and verify the bot fork with matching visibility. Record the verified fork ID and branch `mylca/issue-{N}` and enqueue `CODE` when the fork is ready. Before a PR exists, the Worker honors `/model <alias>` on the first nonblank line of the live issue description if the alias is known and the issue author has current repository write access. Issue comments do not select a model. |
| `pull_request.review_requested` | Only an explicit request for the configured bot account on a human PR authorizes `REVIEW`. Find or create its review task. |
| `pull_request_review.submitted` | On a bot PR, group `changes_requested` or `commented` feedback into one `CODE` turn per review. |
| `pull_request_review_comment.created` | On a bot PR, group inline feedback as below. On a tracked human PR, only a thread reply mentioning `@{bot_login}` triggers `REPLY`. Retain the root comment ID. |
| `issue_comment.created` | On a tracked PR mentioning `@{bot_login}`, use `CODE` for bot PRs and `REPLY` for human PRs. Pass a `/model <alias>` request to the Worker. The Worker applies a known alias only after verifying the commenter’s repository write access and reports the selection. |
| `workflow_run.completed` | Treat upstream `pull_request` workflow completions as wake signals to evaluate the current bot PR's required checks. |

**Review feedback.** Use `review:{review_id}` for the submitted review and its inline comments. Delay dispatch by `review_coalesce_window` from the first event. The Worker fetches the review and its comments at the start of the turn. Merge subsequent deliveries into a queued turn only. Keep its key after dispatch so late deliveries cannot create a second turn. Use `comment:{comment_id}` for standalone comments without a review ID.

**CI repairs.** Match the upstream repository, verified fork, branch and `last_pushed_sha` of a tracked bot PR. Defer completions racing publication until the Worker reports the PR number and SHA. Reconcile after publication, on matching completions and during the daily sweep for tracked non-destroyed bot PRs with a confirmed push. The sweep can pick up reruns, external status changes and missed events. GitHub API reads use the GitHub OAuth Connector and occur outside SQLite transactions.

Read the active rulesets and applicable branch protection of the PR's current base branch. Evaluate required check runs and commit statuses on the commit GitHub evaluates for this PR, including the test merge commit when applicable. Match the context and required source app when specified. GitHub GraphQL's `isRequired` can confirm whether a reported check or status is required. Read the effective requirements separately to detect checks that have yet to report. If the bot cannot verify the requirements or current results, defer and record why. Do not grant upstream write access for CI repair. [Branch rules API](https://docs.github.com/en/rest/repos/rules#get-rules-for-a-branch) · [PR check requirements](https://docs.github.com/en/graphql/reference/pulls#requirablebypullrequest) · [Required check behavior](https://docs.github.com/en/pull-requests/how-tos/merge-and-close-pull-requests/troubleshooting-required-status-checks)

Queue a repair only when a required check on the current PR is confirmed failing and can be tied to a GitHub Actions job for that PR. Optional failures and required checks without actionable Actions job context cannot queue a repair. In one transaction, record the first confirmed failure in the turn payload with its observation time, check identity and run and job IDs. Queue one `ci:{head_sha}` turn per task and merge additional failure context while it is queued. The Worker rechecks the live PR head, required checks and latest job attempts before starting a repair. Waiting for approval, pending checks and ambiguous results leave the budget unchanged.

Preserve the repair counter across bot pushes, restarts, Worker replacements and dormancy. Charge only when the Worker reports it ran a repair. A pushed fix starts evaluation on the new head. If an attempt produces no new commit, report the block and retain the per-head turn key. After three repairs, record a pause and schedule one `NOTICE` without invoking the model. Reset on new human instructions or when GitHub's current results satisfy the complete set of required checks. A missing result, a pending approval or an unreadable rule set cannot establish success. Use GitHub's accepted conclusions for checks, including skipped or neutral jobs when GitHub treats them as passing.

### 6.3 Dispatch & Recovery

#### Organization budget and concurrency

Apply both checks to new Worker turns, including follow-ups, CI repairs and dormant task reactivation. Run them in the scheduler after webhook acknowledgement and repository eligibility verification, before reserving a generation, forking or waking a Worker. Keep billing calls outside SQLite transactions.

- **Spending.** Read the configured Fly organization's gross usage for its current billing period (§8.1). Admit only when `0 <= usage_cents < fly_monthly_budget_cents`. Use a fresh read for each admission. A timeout, missing amount, wrong organization, expired period or unverifiable response blocks new work. Never substitute a previous month's value or assume zero on error.
- **Concurrency.** Use one SQLite write transaction to recheck eligibility, count occupied slots and claim a turn only below `max_concurrent_workers`. Each `RUNNING` Worker turn occupies one slot from claim through confirmed end of execution, including provisioning and uncertain dispatches. Reconstruct occupancy from durable state after restart. Keep a cancelled turn in `RUNNING` until termination is confirmed. On terminal closure, count the pending deletion instead (§8.2). Idle and dormant Workers use no slots.
- **Deferral.** Keep blocked turns `QUEUED` with their original ordering. Do not start a deadline, consume a CI attempt or hold an idle lease. Record the reason and last observation for operators. Reconsider on slot release, scheduler wake or the daily sweep, with bounded backoff on billing errors. Re-read usage before admission after rollover or a threshold change. Avoid polling solely to keep the orchestrator awake.
- **Work already admitted.** Allow bounded turns to finish within the original deadline. Always permit result retrieval, cancellation and cleanup. Manual Canvas inspection remains available. Operator activity, storage, in-flight work and delayed usage reports can still increase the bill.

#### Dispatch

1. Select ready `QUEUED` turns in order and atomically claim one eligible slot. Permit one running turn per task.
2. For a new or dormant task, reserve the next Worker generation, fork the template with the scoped permissions in §8.1, and verify the Sprite identity and role before checking private sidecar readiness. Send no credentials. Reuse the reservation on an uncertain fork response.
3. Record the original dispatch time and deadline. Send the stable turn ID, kind, target IDs including the verified fork ID for coding, model and event metadata to the private sidecar. Retry an ambiguous dispatch with the same ID and deadline. The orchestrator can sleep while the Worker runs.
4. Treat a callback as a wake-up hint. Retrieve the result from the recorded Worker and update the turn status, PR number, last pushed SHA and CI state as applicable before acknowledging it. Charge a CI repair only when the Worker reports it ran a repair. Release the slot after confirmed completion or termination.

#### Recovery

Use one scheduler owner. On startup and during the sweep, drain webhook events, retry pending deletions and resume queued work. Keep a slot reserved while dispatch is uncertain. Retrieve any stored result before retrying. After the deadline, request cancellation and confirm termination before releasing capacity. The Worker reconciles any GitHub write interrupted by a timeout or restart before attempting it again.

---

## 7. Component 2: `worker-sidecar`, OpenHands & `devenv`/Nix Runtime

### 7.1 `devenv` / Nix Image & Workspace Setup (`worker-template`)

Because target projects rely on `devenv` and Nix, `worker-template` pre-bakes the Nix toolchain into a checkpoint so forked Worker Sprites share copy-on-write disk blocks and keep `/nix/store` additions across sleep cycles. The first checkpoint is `v1`; provisioning again creates the next version:

- Install Nix with `experimental-features = nix-command flakes`, `sandbox = true` and `sandbox-fallback = false`, plus `devenv`, `direnv`, `cachix`, Git, Python/uv, the pinned Agent Server and `worker-sidecar`. Give the Nix daemon a private mount namespace with a fresh procfs so the sandbox can remount `/proc`.
- Use the guest's system CA bundle for Nix client and daemon HTTPS downloads. On Ubuntu, use `/etc/ssl/certs/ca-certificates.crt`. [Nix TLS configuration](https://nix.dev/manual/nix/2.32/command-ref/conf-file#conf-ssl-cert-file)
- Warm a baseline `devenv` shell with common inputs and tools. Keep project-specific downloads in the persistent Worker store.
- Instruct OpenHands to detect `devenv.nix` or `flake.nix` in `/workspace/project` and run builds, lint and tests via `devenv shell -- <cmd>` or `nix develop --command <cmd>`.

### 7.2 Workspace, Lease & Conversation Lifecycle

1. **Accept once.** Persist turn metadata under `/workspace/.turns/{turn_id}/` before returning `202`. Acquire a local `sprite-env keep-awake` lease for `lease_ttl` and renew every `lease_renew_every`. For duplicate POSTs return `202` while running, `200` with a stored result, or `410` after acknowledgement. Reject conflicting inputs or overlapping executions. Recover accepted turns from disk after restart without appending the same prompt twice.
2. **Hydrate.** Resolve Connectors (§4.1), fetch the refs in §4.2 through the Git Connector, record their SHAs and load current issue, PR or CI context through GitHub OAuth. Create a fresh detached Git worktree at `/workspace/project` on exactly `input_head_sha`. Discard the previous turn's worktree, including ignored and untracked files, only after its output is durable and its processes have stopped. Keep conversations, diagnostic artifacts, build caches and `/nix/store` outside the worktree. For reviews, compute the diff from the merge base to the input head. Discard review and reply edits.
3. **Resume.** Persist `conversation_id` in `/workspace/.context/state.json`. Bind the Agent Server to `127.0.0.1:8000` for the operator tunnel (§9). Set no `OH_SECRET_KEY` or `OH_SESSION_API_KEYS_*`. Start the conversation with the resolved LLM configuration (§7.3). When the selection changes or the Agent Server restarts, resolve it again and send `POST /api/conversations/{conversation_id}/switch_llm` with `{"llm": ...}` before dispatching the next turn. OpenHands applies the configuration on the same conversation, preserving its history.
4. **Enforce the deadline.** Persist the original absolute deadline across retries and cold restarts. Refuse expired dispatches, stop renewing the lease at the deadline and release it after termination. On timeout or cancellation, send `POST /api/conversations/{conversation_id}/interrupt` and explicitly terminate the turn's tool processes. Verify they have exited before reusing the workspace. If OpenHands does not acknowledge a paused run, stop the Agent Server, confirm it has exited and record the turn as timed out. Restart it against the saved conversation before the next turn. If termination cannot be confirmed, keep the result pending and refuse further work until recovery. A Go context deadline alone cannot stop a remote run.
5. **Publish on GitHub.** Use §4.2 to push and open or update the fork PR, submit a review, reply, or post a CI pause notice. For code outcomes `NO_CHANGES` and `BLOCKED`, post a summary without attempting a further push. Before retrying an ambiguous write, reconcile the fork ref, PR or comment on GitHub. Include the turn ID as a stable marker in created PRs, reviews and comments.
6. **Persist and notify.** Record the outcome locally, then atomically write `result.json` as the completion signal. Include a validated mode-specific result or an explicit failure. Notify the orchestrator with up to three retries and backoff. Keep results retrievable across sleep until acknowledged. Release the lease on acknowledgement or after a two-minute grace period even if notification fails. A late acknowledgement cleans up only that turn and cannot release a later turn's lease. Keep a small acknowledgement record for duplicate dispatches.

### 7.3 Model Connector Access (`deploy/models.yaml`)

`worker-sidecar` resolves the turn's model alias against `deploy/models.yaml` and matches `connector_provider` against the `provider` of an allowed Connector returned by `GET http://sprite.internal/v1/gateway/list`. Reject unknown aliases and missing or ambiguous Connector matches. Set `api_mode` to `chat` and enable `stream` and `native_tool_calling`. The Agent Server sends requests directly to the Fly gateway, which supplies the provider credential. Use the non-secret `api_key` value `unused` with the built-in Gemini and OpenAI Connectors. [Fly Connector discovery](https://docs.fly.io/sprites/sprites-2/connectors)

For OpenAI-compatible Connectors, set `model` to `openai/<upstream_model>` and derive `base_url` from `gateway_base_url` and the advertised Chat Completions path up to `/chat/completions`. For Fly's OpenRouter Connector, derive `base_url` the same way when discovery includes `endpoints`; otherwise append `/v1` to the discovered `gateway_base_url`. Use `openrouter/<upstream_model>` with the full OpenRouter model ID (for example, `openai/gpt-4.1-mini`). For Fly's built-in Google Gemini Connector, set `model` to `gemini/<upstream_model>` and append `/v1beta` to the discovered `gateway_base_url`. LiteLLM uses Gemini's native streaming API for this model prefix. [Fly Connector endpoints](https://fly.io/sprites/ecosystem/#connectors)

Provision the Connectors for the deployment and set `default_model` when configuring the template.

```yaml
default_model: gemini-flash-lite

models:
  gemini-flash-lite:
    connector_provider: gemini
    upstream_model: gemini-3.1-flash-lite

  gpt-4.1-mini:
    connector_provider: openai
    upstream_model: gpt-4.1-mini-2025-04-14
```

---

## 8. Sprites 2 Grants & 30-Day Sweeper

### 8.1 Minimal Service & Capability Grants

Provision the four service and lifecycle grants below separately from the Connector policies in §4.1. Use scoped runtime credentials for operations requiring a token. Keep organization-admin credentials off the orchestrator and Workers.

**Organization spending.** Give the orchestrator read-only access to organization usage for dispatch (§6.3).

Match the organization, require `period.start <= now < period.end` and use `period.usage_cents` in integer USD cents across all services. Exclude credit balances and post-credit totals from the decision.

The $18 default mirrors the existing [Fly spend alert](https://docs.fly.io/about/billing/#spend-alerts) and is independently configurable. The scheduler pauses new work at the threshold. Billing updates can lag, alerts only send email, and purchased credits can run out. This policy limits exposure without guaranteeing a maximum invoice. LLM provider charges have separate controls (§4.1).

**Sprites 2 HTTP API.** Send `Sprites-Api-Version: 2026-12-01` on every direct control-plane request to `https://api.sprites.dev/v1`, including [fork](https://docs.fly.io/sprites/api/2026-12-01/checkpoints/fork-a-sprite-from-a-checkpoint), inspection and deletion. The [Sprites 2 API](https://docs.fly.io/sprites/quickstart) uses the same `/v1` prefix as Sprites 1. Verify `backend == "sprites_2"` on the orchestrator, template and Worker before dispatch.

**Lifecycle permissions.** The orchestrator forks Workers with `POST /v1/sprites/{template}/fork`, using the returned checkpoint ID and the reserved Worker name. Fly requires `create` on `*` for forks. Give `SPRITES_API_TOKEN` that action, `read` and `fork` on the existing template, and `read` on the orchestrator. Give the separate `SPRITES_WORKER_READ_TOKEN` only `read` on `*` with `name_prefix: wk-`. Keep both tokens on the orchestrator; do not substitute an administrator token. Delete Workers with `sprite-env sprite destroy` using the destroy grant.

```bash
ORG="your-fly-org"

# Internal HTTP grants
fly sprites grants create -o "$ORG" orch-to-worker-sidecar \
  --service sidecar --source-label role=orchestrator --target-label role=worker

fly sprites grants create -o "$ORG" worker-to-orch-callback \
  --service callback --source-label role=worker --target-label role=orchestrator

# Lifecycle grants (only fork and destroy; start/wake happens automatically over .sprite.internal)
fly sprites grants create -o "$ORG" orch-sprite-fork \
  --service sprite.fork --source-label role=orchestrator --target-label role=worker

fly sprites grants create -o "$ORG" orch-sprite-destroy \
  --service sprite.destroy --source-label role=orchestrator --target-label role=worker
```

### 8.2 Daily Sweeper & Worker Deletion

Run `/usr/local/bin/glue-router --sweep-once` daily via a Sprites 2 cron Automation. Perform §6.3 recovery and process closure events. A Worker checks GitHub state again on its next turn.

- **Terminal closure.** On close or merge, atomically mark the task `DESTROYED` with `destroy_reason = 'PR_CLOSED'` and supersede queued turns and cancel the running turn. Stop new Worker writes and allow for a request already in flight. Delete the Worker asynchronously. While deletion is pending, count a destroyed task with a retained `sprite_name` as occupying one slot for safety. A dormant task closes without provisioning a Worker.
- **Inactivity.** Atomically change an `ACTIVE` task to `DORMANT` once `last_active_at` is older than `inactive_worker_ttl` and it has no queued or running turns. Delete the Worker even for an open PR. Preserve the task ID, generation, issue and PR associations, fork ID, branch, model, last pushed SHA and CI budget. A subsequent qualifying turn reuses that row and provisions a fresh generation from current Git state.
- **Retryable deletion.** A `DORMANT` or `DESTROYED` row with a non-null `sprite_name` represents pending cleanup. Delete only that exact generation from the orchestrator with `sprite-env sprite destroy` using the grant in §8.1. Clear the name conditionally after success or confirmed absence. Retry failures during reconciliation. A delayed deletion must never affect a replacement Worker.

---

## 9. Local `agent-canvas --frontend-only` Operator Workflow

To inspect or interact with an active PR's Worker Sprite (`wk-12345678-42-g2`) without running an always-on UI server:

```bash
# Terminal 1: Authenticated tunnel (automatically wakes the sleeping Worker Sprite)
fly sprites proxy 8001:8000 -o your-fly-org -s wk-12345678-42-g2

# Terminal 2: Launch local browser frontend
agent-canvas --frontend-only
```

In Agent Canvas, add an **Agent-server** backend at `http://localhost:8001` under **Manage Backends** and leave the API key blank. The tunnel reaches the Worker's loopback listener and wakes a suspended Worker when Canvas connects. Close the tab and stop `fly sprites proxy` to let the Worker idle when its active turns and leases have cleared.
