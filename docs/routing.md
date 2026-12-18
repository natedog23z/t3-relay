# Per-project routing

Use [the setup commands](../README.md#configure-delivery) to create `~/.config/t3-relay/routes.json` (mode 600). Edit the project IDs and target lists, keeping credentials in Keychain. The relay validates the file at startup. A missing file, unknown target, empty default list or missing Keychain secret stops delivery before subscription.

```json
{
  "targets": [
    {
      "name": "t3-board",
      "adapter": "webhook",
      "url": "https://board.example/webhook",
      "keychainService": "t3-relay-board",
      "enrich": true
    },
    {
      "name": "manager",
      "adapter": "claude-routine",
      "url": "https://api.anthropic.com/v1/claude_code/routines/<routineId>/fire",
      "keychainService": "t3-relay-manager",
      "filter": "workflow",
      "coalesceMs": 20000
    }
  ],
  "routes": {
    "<projectId>": ["t3-board", "manager"]
  },
  "default": ["t3-board"]
}
```

## Routing and filtering

1. The relay sends `relay.gap` to all targets. For T3 events it uses `data.projectId` or looks up cached associations in order of `threadId`, `parentThreadId`, `workflowRunId`, then `parentWorkflowRunId`.
2. A nonempty project route selects its listed targets. Otherwise the relay uses `default`.
3. Each target applies its filter before grouping events. The webhook default `none` forwards every routed event except the Mission cases below. The routine default `workflow` accepts `workflow.needs_input`, `workflow.run_paused`, `workflow.run_ended`, `pr.watch_wake`, `relay.gap` and `relay.batch`. A completed `save-queue` run stays quiet. Other outcomes still reach the routine.
4. The relay persists accepted events before advancing the shared cursor. Each target delivers independently. The default grouping window is 20 seconds per project for routines and zero for webhooks. Two or more events form a `relay.batch`. Open windows survive restarts.

**Mission routing** applies before target filters. Map the project explicitly to an enriched Board webhook and its Claude routine. Only the parent `run-mission` produces a card. Board receives public progress counters, phase, revision, repo, mission ID and verified SHA from completed marker steps. The relay excludes prompts, steps, steering text and the private report. Only the parent's `workflow.run_ended` wakes Claude, deduplicated by parent run ID in the existing per-target delivery window. Claude reads the report in T3. A default route cannot wake a Mission routine. When neither the event nor the cache identifies a project, the parent’s `project:<id>` tag can select an explicitly configured route.

The relay suppresses events for `mission-wave`, `mission-control` and `mission-reconcile` even when a target has no filter. An event with only a workflow run ID requires a successful T3 workflow lookup before forwarding. Transport failures on terminal lookups preserve the cursor for retry. Unidentifiable results are suppressed. Only explicitly mapped Board targets receive Mission snapshots. Check the local T3 run and the project mapping when a wake is missing. Periodic synchronization only restores Board progress.

Use `--filter none` or `--filter workflow` with `scripts/add-target.sh` to override the default. To rotate a secret, repeat the setup command with the same name, adapter and service. Existing filter and enrichment settings persist unless explicitly changed. Restart the installed relay after a configuration change. To roll back, restore the previous routes file and restart.

## Board sync

Use `--enrich` on a webhook for live workflow steps, provider, model and Boat worker metadata. The relay also checks active workflows every five seconds and sends changed snapshots to matching enriched targets, falling back to all enriched targets when none match. Use `--no-enrich` to disable it. The `THREAD_READ_TIMEOUT_MS` default is 5000.

For `run-swarm`, the board receives progress counts and a verification verdict without the underlying proof text. Verification requires a landed result, passing QA, matching candidate, QA and published commits, all stages complete, and evidence for every criterion. The three outstanding-work lists may be empty (v2) or omitted (v3).

## Claude routines

The relay posts a JSON body with a `text` field containing a serialized event or batch. The sanitizer keeps allowed IDs, enums and links and drops titles, transcripts, comments and other free text. The routine can read current workflow state through its own tools. The Keychain token goes in the bearer header. Routine targets support `anthropicVersion` and `anthropicBeta` header overrides.

Rate limits honor `Retry-After`. Network errors, HTTP 408 and server errors retry within the delivery budget. Other 4xx responses go directly to the target’s dead-letter file. Check the routine token and endpoint for 401, 403 or 410.

## Signed webhook contract

The default adapter is `webhook`. Each request uses the target’s own secret.

```json
{
  "source": "t3-relay",
  "machine": "mac-mini",
  "eventId": "evt_…",
  "type": "thread.run_settled",
  "timestamp": "2026-12-02T03:28:40.000Z",
  "data": { "projectId": "…", "threadId": "…", "...": "event-specific fields from T3" }
}
```

Headers:

| Header | Value |
| --- | --- |
| `Content-Type` | `application/json` |
| `User-Agent` | `t3-relay/0.1.0` |
| `Authorization` | `Bearer <this target's secret>` |
| `X-Hub-Signature-256` | `sha256=<hex HMAC-SHA256 of the raw body, keyed with this target's secret>` |
| `X-Relay-Signature` | same value as `X-Hub-Signature-256` |
| `X-Relay-Event-Id` | `eventId` |
| `X-Relay-Event-Type` | `type` |

Discovery picks up new event types automatically. Acknowledge unknown events with 2xx. When `relay.gap` arrives, use `data.affectedEventTypes` and `data.details` to reconcile missing events with T3.

### Delivery semantics a receiver must handle

- **At-least-once.** The same `eventId` can arrive more than once, for example after a crash
  between delivery and saving state. Dedupe on `X-Relay-Event-Id`.
- **Order** is FIFO per target, but receivers shouldn't depend on order across event types.
- **Respond 2xx quickly** (within 15 s). Any non-2xx response, network error or timeout is
  retried with exponential backoff, and `Retry-After` is honoured. Return 2xx as soon as the
  event is accepted, and do slow work asynchronously.
- **Retries last up to 10 minutes from enqueue** (`DELIVERY_MAX_RETRY_MS`). After that the event
  is written to `~/.local/state/t3-relay/dead-letter.<target>.ndjson` and the queue moves on.
- A **4xx is retried too.** A wrong secret therefore shows up as repeated 401/403 warnings for
  that target in `~/Library/Logs/t3-relay.log`, followed by dead-letter entries.

### Example receiver check

```ts
import crypto from "node:crypto";

export function verifyRelayRequest(rawBody: string, headers: Headers, secret: string): boolean {
  const safeEq = (a: string, b: string) =>
    a.length === b.length && crypto.timingSafeEqual(Buffer.from(a), Buffer.from(b));
  const bearer = headers.get("authorization") ?? "";
  const sig = headers.get("x-hub-signature-256") ?? "";
  const expected = "sha256=" + crypto.createHmac("sha256", secret).update(rawBody, "utf8").digest("hex");
  return safeEq(bearer, `Bearer ${secret}`) && safeEq(sig, expected);
}
// Verify against the RAW body bytes, before JSON parsing or re-serialising.
// Then: dedupe on X-Relay-Event-Id, return 200, and process asynchronously.
```

## Operations

Check `~/Library/Logs/t3-relay.log` for the configured targets, route count and delivery results. Confirm receipt at each destination. For a missed project route, check the exact project ID and whether a preceding event linked the thread or workflow to it.

Under `~/.local/state/t3-relay/`, `state.json` holds cursors, recent event IDs and project associations. Each target has its own `targets/<name>.json` queue and optionally `targets/<name>.coalesce.json` for open groups. Check `dead-letter.<name>.ndjson` for exhausted deliveries. Treat payloads and logs as private.
