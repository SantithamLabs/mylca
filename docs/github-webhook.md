# Connect the signed GitHub organization webhook

Configure **one organization webhook per deployment**, not one per repository. An organization owner or authorized webhook manager performs this step after the [installer](../README.md#run-the-local-flyio-graphical-installer) has provisioned the router. The installer does not create or edit GitHub hooks.

## Create or update the hook

1. Copy **Payload URL** from **Verification Summary → GitHub Organization Webhook Setup**. Use the public HTTPS URL ending in `/webhooks/github`, not the private callback, a Worker address or a local development port. `GET /healthz` on the same origin should return `204`; it does not test signing.
2. Open the intended GitHub organization’s **Settings → Webhooks**. Find the hook for this deployment. **Edit** it if present, including when replacing an old deployment URL. Choose **Add webhook** only if absent. Reconcile duplicates with their owners; leave unrelated hooks untouched. Do not configure a second repository hook for the same destination.
3. Set **Payload URL** to the copied URL, **Content type** to `application/json`, and **Secret** to the exact `GITHUB_WEBHOOK_SECRET` used by the orchestrator. Retrieve it from your secret manager, not from the manifest. Do not use the bot PAT or an operator token. Keep SSL verification enabled.
4. Choose **Let me select individual events**. Clear any defaults, including Push. Select exactly the following six events. Leave **Check suites** disabled; CI notifications come from Workflow runs.

   | GitHub selection | Event name |
   | --- | --- |
   | Issues | `issues` |
   | Issue comments | `issue_comment` |
   | Pull requests | `pull_request` |
   | Pull request reviews | `pull_request_review` |
   | Pull request review comments | `pull_request_review_comment` |
   | Workflow runs | `workflow_run` |

5. Select **Active** and save. In the installer’s **Verification Summary**, supply a separate read-only operator token with organization webhook access and select **Refresh GitHub checks**. Confirm the webhook passes. If the settings are unverifiable, inspect them directly in GitHub. If the URL changed, check for an obsolete hook at the old URL too.

The refresh compares URL, activation, JSON format and subscriptions. It cannot read back the secret, prove delivery or confirm a database write. A successful GitHub ping also does not prove that a supported event reached the inbox.

## Confirm delivery and redelivery

Use a disposable [opted-in repository](github-onboarding.md#enroll-rename-or-remove-a-repository). Assign a fresh test issue to the bot from an active organization member’s account. This can start real work and incur costs. In **Settings → Webhooks → the hook → Recent Deliveries**, locate the `issues` delivery with action `assigned`. Record its `X-GitHub-Delivery` ID, response status and elapsed time.

On the orchestrator, open the configured SQLite database read-only (default `/var/lib/orchestrator/state.db`). In a SQLite client, bind `:delivery_id` to the delivery ID and run:

```sql
SELECT count(*) AS inbox_rows
FROM inbox
WHERE delivery_id = :delivery_id;
```

For the SQLite CLI, use `sqlite3 -readonly /var/lib/orchestrator/state.db`, then `.parameter init` and `.parameter set :delivery_id 'DELIVERY-UUID'` with the actual UUID. Count processed rows too: the scheduler may already have consumed the delivery. Do not dump the payload or copy the database into an acceptance report.

Expect `202` and one row on first receipt. Select the same delivery in GitHub and choose **Redeliver**. Confirm the delivery ID is unchanged, the response is `200`, and the count remains one. Triggering another assignment is a new delivery, not a deduplication test. For cold and warm timing, follow the [deployed wake procedure](../README.md#deployed-cold-wake-e10).

## Interpret failures

| Result | Operator action |
| --- | --- |
| `202` | A new supported delivery was stored. This is not proof of sender membership, repository eligibility, Worker admission or completion. |
| `200` | Duplicate or ignored event. Check the delivery ID, event/action, sender and numeric organization ID. A duplicate has an existing row; an ignored event with a fresh ID has none. |
| `401` | Verify the signing secret on both sides and that no proxy rewrites the body. If lost, rotate the secret on the orchestrator and hook together. Redeliver affected events after repair. |
| `400` or `413` | Check JSON format, required headers and payload size. Correct the source before retrying; do not edit and replay a private payload. |
| `503`, timeout or connection failure | Check the public URL, TLS, router availability and persistent database access. A timeout can occur after commit. Restore service, then redeliver the original ID and check the row count. |

Monitor **Recent Deliveries** after deployment and credential changes. GitHub does not automatically redeliver failed deliveries. After fixing a failure, retry the original delivery rather than deleting inbox rows or manufacturing another ID. See [GitHub’s redelivery procedure](https://docs.github.com/en/webhooks/testing-and-troubleshooting-webhooks/redelivering-webhooks).

## Isolation checks for deployment acceptance (E10-01)

Use an isolated test deployment and a dedicated test secret. Do not change production organization settings or send deliberately invalid deliveries to a production hook. Use a fresh delivery ID per case. Retain only IDs, status codes, elapsed times and row counts, never request bodies, signatures, tokens or secrets.

- **Different organization:** use an otherwise valid `issues.assigned` test fixture with a different numeric `organization.id`. Sign the final JSON bytes with the test secret. Expect `200` and zero rows.
- **Bad signature:** sign a valid fixture, then append a newline to the body without recomputing the signature. Expect `401` and zero rows.
- **No bot access:** use a signed `issues.assigned` fixture targeting the bot with the configured organization ID, a real private test repository ID and full name, an issue number and a human sender. Revoke the bot’s access before submitting it. Expect `202` and one row. Confirm the scheduler cannot verify the upstream and starts no Worker. Intake authenticates the delivery; the scheduler checks access.

For signed fixtures, use `POST` with `Content-Type: application/json`, `X-GitHub-Event: issues`, `X-GitHub-Delivery` and `X-Hub-Signature-256: sha256=<hex HMAC-SHA256 of the exact body bytes>`. Keep signing local. The [integration fixtures](../cmd/glue-router/webhook_integration_test.go) exercise the intake behavior on a temporary database without live credentials:

```sh
go test -tags=integration ./cmd/glue-router -run '^TestWebhook(ConcurrentRedeliveryAndMissedWake|FilteringAndStorageRetry)$'
```

Local tests do not replace E10’s live routing and delivery evidence.
