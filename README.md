# t3-relay

Small, always-on macOS service (Bun + TypeScript, zero runtime dependencies) that subscribes to **every** MCP Event emitted by local T3 Code (`SEP-3415`, `io.modelcontextprotocol/events`) and forwards each event as a signed HTTPS POST to a Grok Bot webhook.

## Features

- **Dynamic event discovery**: Calls `events/list` at startup and periodically (every 5 min) instead of hardcoding event types, automatically subscribing to new types as T3 adds or enables them.
- **Full scope, low noise**: Subscribes to all projects/threads/workflows (or narrows via optional `EVENT_TYPES` allowlist). Subagent child threads are included for every event type except those in `PARENT_ONLY_EVENT_TYPES` (default `thread.run_settled`), so routine "child finished" turns don't wake the bot while a child's `thread.needs_input` still does. Set `PARENT_ONLY_EVENT_TYPES=` (empty) for the old behaviour.
- **Stream-first + poll fallback**: Prefers `events/stream` (SSE with SEP-3415 heartbeat watchdog) and falls back to `events/poll` every 15s if streaming fails, with exponential backoff up to 60s on network loss or T3 restarts.
- **Crash-safe cursor resume & gap detection**: Atomically persists per-event-type cursors and recent `eventId`s to `~/.local/state/t3-relay/state.json`. If T3 reports `truncated: true`, emits a synthetic `relay.gap` event so the bot knows to reconcile thread state.
- **`relay.tick` heartbeat**: Every `RELAY_TICK_INTERVAL_MINUTES` (default 30; `0` turns it off) the relay sends one synthetic `relay.tick` event to each target that had a forwarded event delivered in the last `RELAY_TICK_ACTIVE_WINDOW_HOURS` (default 6), listing the project IDs seen in that window. Idle targets get nothing. See [relay.tick](#relaytick-heartbeat) below.
- **Reliable signed delivery**: Signs raw JSON body with HMAC-SHA256 (`X-Relay-Signature: sha256=<hex>` and `X-Hub-Signature-256: sha256=<hex>`), deduplicates by `eventId`, retries non-2xx/network errors with backoff up to ~10 minutes, and writes exhausted failures to `dead-letter.ndjson` (never drops silently).
- **Per-project routing**: Optional `~/.config/t3-relay/routes.json` routes events by `projectId` to several webhook targets, each with a Keychain secret, its own durable retry queue and its own dead-letter file (see below).
- **Always-on macOS LaunchAgent**: Generated dynamically for your `$HOME` and `bun` path via `./scripts/install-launchagent.sh [label]` (default `com.t3workflow.t3-relay`, `RunAtLoad`, `KeepAlive`) and logs to `~/Library/Logs/t3-relay.log` with built-in size rotation (10 MiB × 5 files).

## Requirements

- Bun (`bun -v`)
- T3 Code **v0.1.13+** running locally (`t3 update` if on an older version — SEP-3415 MCP Events shipped in v0.1.13)

## Configuration (`.env`)

Copy `.env.example` to `.env` (gitignored, `chmod 600 .env`) and fill in values:

```sh
cp .env.example .env
chmod 600 .env
```

Mint a scoped read-only MCP bearer token for local T3 Code:

```sh
t3 auth session issue \
  --subject mcp-client \
  --scope orchestration:read \
  --ttl 365d \
  --label t3-relay \
  --token-only
```

Put that token in `T3_MCP_TOKEN` in `.env`. When `~/.config/t3-relay/routes.json` exists (recommended), `GROKBOT_WEBHOOK_URL` and `GROKBOT_WEBHOOK_SECRET` in `.env` are ignored.

## Usage

### Dry-run mode (prints events to stdout instead of POSTing)

```sh
bun run dry-run
# or with custom state file / debug logs:
bun run src/index.ts --dry-run --state-file /tmp/dry-run-state.json --debug
```

### Run directly

```sh
bun run start
```

### Run automated unit & integration tests (in-process mock SEP-3415 server)

```sh
bun test
```

### Run live E2E test against local T3 Code

```sh
# Verifies live thread.run_settled end-to-end delivery & HMAC signature:
bun run e2e

# Also verifies cursor resume across relay stop -> thread completion -> restart:
bun run e2e:resume
```

## Per-project routing & cutover

> Agents and GrokBot operators: see [docs/routing.md](docs/routing.md) for the full guide. It covers the receiver contract, delivery semantics, GrokBot target setup and troubleshooting.

By default (no routes file) the relay runs in legacy single-target mode, built from `GROKBOT_WEBHOOK_URL` / `GROKBOT_WEBHOOK_SECRET` in `.env`.

To send different projects to different webhooks, configure `~/.config/t3-relay/routes.json`
(`chmod 600`; override the path with `ROUTES_FILE`). It holds **no secrets**:

```json
{
  "targets": [
    { "name": "chief", "url": "https://…/webhook", "keychainService": "t3-relay-chief" },
    { "name": "app",   "url": "https://…/webhook", "keychainService": "t3-relay-app" }
  ],
  "routes": {
    "<projectId-A>": ["app"],
    "<projectId-B>": ["chief", "app"]
  },
  "default": ["chief"]
}
```

Each target's secret lives in the macOS login Keychain as a generic password under
`keychainService`. The relay reads it at startup with
`security find-generic-password -s <service> -w` and sends it as the `Authorization: Bearer` token
and HMAC key (`X-Hub-Signature-256` / `X-Relay-Signature`). If a target's secret is missing, the
relay refuses to start and names the target and service, never the value. When `routes.json`
exists, the webhook URL and secret in `.env` are ignored.

### How an event is routed

1. `relay.*` events (for example `relay.gap`) go to **every** target. The one exception is
   `relay.tick`, which never passes through the router (see below).
2. Otherwise the relay uses `data.projectId`. When that is null, it looks up the last known project
   for `data.threadId`, then for `data.parentThreadId`. It learns this cache from events that do
   carry a `projectId` and persists it in `state.json`.
3. If `routes` has an entry for that project, the event goes to the targets listed there.
   Otherwise it goes to `default`.

### Delivery model

Ingest and delivery are separate. Each event is routed and written to a durable queue per target
(`~/.local/state/t3-relay/targets/<name>.json`). After every chosen target has the event on
disk, the shared per-event-type cursor and the ingest dedup ring in `state.json` advance.
Each target then delivers from its own queue, in order, with its own retries and backoff.
A slow or down target only grows its own backlog. It never blocks other targets or the cursor.

Delivery is at-least-once. Queues survive restarts, and each target keeps its own dedup ring by
`eventId`. If an event can't be delivered within `DELIVERY_MAX_RETRY_MS` (default 10 min) of being
queued, it goes to that target's dead-letter file and the queue moves on. A backlog behind a long
outage therefore fails fast. The dead-letter files are
`~/.local/state/t3-relay/dead-letter.<name>.ndjson` (legacy `.env` mode keeps
`dead-letter.ndjson`).

### `relay.tick` heartbeat

`relay.tick` lets a receiver re-check its state on a schedule even when no T3 event arrives.

- Every `RELAY_TICK_INTERVAL_MINUTES` (default `30`), the relay queues exactly one `relay.tick` on
  each **active** target. A target is active when at least one forwarded T3 event was delivered to
  it (2xx) within the last `RELAY_TICK_ACTIVE_WINDOW_HOURS` (default `6`). `RELAY_TICK_INTERVAL_MINUTES=0`
  turns ticks off.
- Only successful deliveries of forwarded T3 events count as activity. Ticks, other `relay.*`
  events (such as `relay.gap`) and failed or dead-lettered deliveries do not, so a target kept
  alive only by ticks, or whose deliveries fail, goes idle once the window passes.
- Idle targets get nothing. A tick is addressed to one target and goes straight into that
  target's durable queue. It is never fanned out to every target the way `relay.gap` is.
- Per-target activity (last delivery time and project IDs seen) is stored in `state.json`
  (`targetActivity`), so the window survives a restart. The first tick after a restart comes one
  full interval after start.
- The body uses the normal envelope and is signed and sent with the same headers as any event:

```json
{
  "source": "t3-relay",
  "machine": "mac-mini",
  "eventId": "tick_<epochMs>_<target>_<random>",
  "type": "relay.tick",
  "timestamp": "2026-01-01T00:30:00.000Z",
  "data": {
    "target": "app",
    "projectIds": ["<projectId-A>"],
    "lastActivityAt": "2026-01-01T00:12:04.000Z",
    "activeWindowHours": 6,
    "intervalMinutes": 30
  }
}
```

`data.projectIds` lists the projects whose events were delivered to this target within the
window (sorted; it can be empty when those events had no resolvable project).

### Claude routine targets (`adapter: "claude-routine"`)

A target can fire a Claude Code routine instead of a Grok Bot webhook. Webhook targets are
unchanged: `adapter` defaults to `"webhook"`, with `filter: "none"` and `coalesceMs: 0`.

```json
{
  "name": "claude",
  "url": "https://api.anthropic.com/v1/claude_code/routines/<routineId>/fire",
  "keychainService": "t3-relay-claude",
  "adapter": "claude-routine",
  "filter": "actionable",
  "coalesceMs": 20000
}
```

| Field | Default (routine / webhook) | Meaning |
| --- | --- | --- |
| `adapter` | `"webhook"` | `"claude-routine"` POSTs `{"text": "<IDs-only JSON>"}` to the routine's `/fire` URL. |
| `filter` | `"actionable"` / `"none"` | `"actionable"` forwards wakes only (below). `"workflow"` forwards only workflow transitions (`workflow.needs_input`, `workflow.run_paused`, `workflow.run_ended`) plus `pr.watch_wake`, `relay.gap`/`relay.stall`/`relay.batch`, with no thread settles or ticks: ideal for Claude projects that launch `run-epic`. Webhook targets can opt in too. |
| `coalesceMs` | `20000` / `0` | Per-project group window. 2+ events in one window become one `relay.batch` fire. |
| `anthropicVersion` | `"2023-06-01"` | `anthropic-version` header (routine targets only). |
| `anthropicBeta` | `"experimental-cc-routine-2026-04-01"` | `anthropic-beta` header (routine targets only). |
| `enrich` | `false` | Webhook targets only. `true` enriches each event with live T3 workflow/step/model/Boat metadata and syncs active workflows every 5 s, for boards such as `t3-board`. Rejected on `"claude-routine"`. |

- **Token:** the routine token lives in the Keychain under `keychainService`, like a webhook
  secret: `./scripts/add-target.sh --adapter claude-routine --filter workflow claude <fire-url> t3-relay-claude`. It is
  sent only as `Authorization: Bearer`, and is never logged.
- **IDs-only payload:** the fire text carries `source`, `machine`, `eventId`, `type`, `timestamp`
  and a `data` subset of ID/enum fields (`projectId`, `threadId`, `parentThreadId`, `outcome`,
  `prNumber`, `prUrl`, `headSha`, `phase`, `stallKind`, `reason`, `affectedEventTypes`,
  `lastActivityAt`). Values with spaces or other free-text characters are dropped, so PR comments,
  commit messages, titles, user text and transcripts never reach the routine. A batch is
  `{ ..., "type": "relay.batch", "projectId", "events": [<same shape>] }`.
- **Errors:** `2xx` delivered; `429` honours `Retry-After` (else backoff); `5xx`, `408` and network
  errors retry until the delivery deadline; `401`, `403` and `410` (expired token, forbidden, retired
  beta header) and other `4xx` fail at once with a loud `error` log naming the target and status,
  and the event goes straight to `dead-letter.<name>.ndjson`.
- **`filter: "actionable"`:** always forwards `thread.needs_input`, `pr.watch_wake`, `relay.gap`,
  `workflow.run_paused` and `workflow.run_ended`. A `thread.run_settled` is forwarded when its
  outcome is `failed` or `interrupted`; for a completed run the relay reads the thread
  (read-only `t3_thread_read` with `T3_MCP_TOKEN`) and drops it when the latest
  `STATUS [<tag>] <phase>:` line is an intermediate phase (`setup`, `plan`, `plan-review`, `build`,
  `pr`, `qa`, `ci`, `cleanup`). `ready-to-merge`, `blocked`, `done` or no STATUS line is forwarded with
  `phase` (and `prNumber` / `headSha` from the line) attached. If the read fails, the event is
  forwarded anyway (fail-open). Other event types are dropped.
- **Stalls instead of ticks:** actionable targets get no blind `relay.tick`. On each tick the relay
  lists the target's active projects (`t3_thread_list`) and queues an IDs-only `relay.stall` for any
  `[epic-…]`/`[slice-…]` top-level thread whose latest phase is not `done`, idle for
  `STALL_THRESHOLD_MINUTES` (default `10`) with no running child or pending background task. Each
  stall is sent once per thread, phase and idle spell. Read failures skip the check (no false stalls).
  `THREAD_READ_TIMEOUT_MS` (default `5000`) bounds each read.
- **Coalescing:** the open window is persisted to `targets/<name>.coalesce.json` and flushed onto
  the durable queue on shutdown or on the next start, so nothing is lost.

### Adding a target

```sh
./scripts/add-target.sh chief https://example.com/webhook t3-relay-chief
# prompts for the secret (hidden input), stores it in the Keychain, initializes or upserts routes.json

# Claude routine for a project that launches run-epic (workflow transitions + PR wakes only):
./scripts/add-target.sh --adapter claude-routine --filter workflow claude <fire-url> t3-relay-claude

# Observability board (e.g. t3-board) that wants enriched events and live workflow sync:
./scripts/add-target.sh --enrich board https://<board-host>/<webhook-path> t3-relay-board
```

Flags: `--filter none|actionable|workflow` sets `filter`; `--enrich` sets `enrich: true` (webhook
only, rejected with `--adapter claude-routine`); `--no-enrich` removes it. Re-running for an
existing target keeps its `filter` and `enrich` unless a flag overrides them, so a webhook target
re-run without flags is left unchanged.

On first run, `add-target.sh` creates `~/.config/t3-relay/routes.json` (`chmod 600`) with that
target as `default`. For additional targets, edit `"routes"` and restart the relay with
`launchctl kickstart -k gui/$(id -u)/com.t3workflow.t3-relay` (or your custom label). To rotate a
secret, run the script again with the same name and service. To store a secret by hand:
`security add-generic-password -U -a t3-relay -s <service> -w` (it prompts, so the secret stays
out of shell history).

### Cutover checklist

1. Add the new target with `add-target.sh`.
2. Route the project to **both** targets (`"<projectId>": ["chief", "app"]`) and restart. Both
   receive every event for that project, and each is deduped and retried independently.
3. Watch `~/Library/Logs/t3-relay.log`. Each `forwarded event` line has a `target` field. Also check
   `dead-letter.<name>.ndjson`.
4. Once the new target looks right, change the route to `["app"]` and restart.
5. To roll back, put `chief` back in the route, or delete `routes.json` to return to `.env` mode.

## LaunchAgent (`com.t3workflow.t3-relay`)

Install & start (pass a custom label as the first argument or `T3_RELAY_LABEL` if you already use
a different label; the installer refuses to install a second relay alongside an existing one):

```sh
./scripts/install-launchagent.sh
# or with an explicit label:
./scripts/install-launchagent.sh com.t3workflow.t3-relay
```

Manage manually (substitute your label if customized):

```sh
# Status
launchctl print gui/$(id -u)/com.t3workflow.t3-relay

# Start (if unloaded)
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.t3workflow.t3-relay.plist

# Restart
launchctl kickstart -k gui/$(id -u)/com.t3workflow.t3-relay

# Stop
launchctl bootout gui/$(id -u)/com.t3workflow.t3-relay

# Logs
tail -f ~/Library/Logs/t3-relay.log
```
