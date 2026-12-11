# Per-project routing: guide for agents

This guide is for any agent (Claude, Codex, GrokBot or another) that needs to understand, change
or operate t3-relay's multi-target routing, or set up a GrokBot webhook to receive its events.
The README gives the short version. This guide covers the contract and the operating steps.

> **Secrets rule.** Never print, log, paste or commit a webhook secret or a webhook URL that
> carries a token. Refer to targets by **name** and to secrets by **Keychain service name**
> only. Tests must not read the repo's real `.env`; use an empty env file, as `tests/*.test.ts`
> already do.

## 1. What the feature does

t3-relay runs on your Mac as a LaunchAgent (default label `com.t3workflow.t3-relay`, or a custom
label passed to `scripts/install-launchagent.sh`). It subscribes to every T3 Code MCP event type
(stream first, falling back to polling) and POSTs each event to one or more **targets**. A target
is a named webhook. Usually each target is a GrokBot instance (for example `chief`, a default
chief-of-staff bot) or a per-project manager bot (for example `app`).

```
T3 MCP events ──► ingest ──► Router ──► target queue "chief" ──► POST chief webhook
                (cursor)       │
                               └──────► target queue "app"   ──► POST app webhook
```

- **Router** (`src/routing.ts`) picks the targets for each event.
- **DeliveryDispatcher / TargetQueue** (`src/delivery.ts`) keeps one durable FIFO queue per
  target, each with its own retry loop, dedup ring and dead-letter file.
- **Ingest** (`src/relay.ts`) advances the shared T3 cursor only after the event is on disk in
  the queue of every chosen target.

## 2. Routing rules (in order)

1. An event whose `type` starts with `relay.` (for example `relay.gap`) goes to **every** target.
   `relay.tick` is the exception: it never goes through the router. The relay addresses each
   tick to one active target directly (see section 4, "`relay.tick`").
2. Otherwise the router resolves a project:
   - `data.projectId`, if it is a non-empty string;
   - else the last known project for `data.threadId`;
   - else the last known project for `data.parentThreadId` (this covers subagent child threads).

   The thread-to-project cache learns from every event that carries a `projectId`. It is
   persisted in `~/.local/state/t3-relay/state.json` (`threadProjects`, LRU, 5,000 entries).
3. If `routes[projectId]` exists, the event goes to those targets. Otherwise it goes to `default`.

A route that lists several targets (`["chief", "app"]`) delivers the event to each of them
independently. This is how a cutover runs.

## 3. Configuration

### `~/.config/t3-relay/routes.json` (mode 600, contains no secrets)

```json
{
  "targets": [
    { "name": "chief", "url": "https://<grokbot-host>/<webhook-path>", "keychainService": "t3-relay-chief" },
    { "name": "app",   "url": "https://<app-host>/<webhook-path>",     "keychainService": "t3-relay-app" }
  ],
  "routes": {
    "<projectId>": ["chief", "app"]
  },
  "default": ["chief"]
}
```

Validation, done at startup and by `add-target.sh`:

- Target names match `^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$` and must be unique.
- URLs must be `https://`, unless `ALLOW_INSECURE_WEBHOOK=true` (local tests only).
- `routes` and `default` may only reference targets that are defined. `default` must not be empty.
- A target containing a `secret`, `webhookSecret`, `token` or `password` key is rejected.

Without `routes.json`, the relay runs in legacy single-target mode from `GROKBOT_WEBHOOK_URL` /
`GROKBOT_WEBHOOK_SECRET` in `.env`. When `routes.json` exists, those two `.env` values are
ignored. `ROUTES_FILE` overrides the path.

### Secrets: macOS login Keychain

Each target's secret is a generic password stored under its `keychainService`. The relay reads
it once at startup:

```sh
security find-generic-password -s <keychainService> -w   # what the relay runs; don't run this yourself to "check"
```

If any target's secret is missing, the relay refuses to start. The error names the target and
the service, never the value. To check that a secret exists **without revealing it**:

```sh
security find-generic-password -s t3-relay-chief >/dev/null && echo present
```

### Adding or rotating a target

```sh
./scripts/add-target.sh <name> https://<webhook-url> <keychainService>
# Claude Code routine target (adapter "claude-routine", token instead of webhook secret).
# --filter workflow: only workflow transitions + PR wakes, for Claude projects launching run-epic.
./scripts/add-target.sh --adapter claude-routine --filter workflow <name> https://api.anthropic.com/v1/claude_code/routines/<id>/fire <keychainService>
# Observability board (e.g. t3-board): --enrich sets "enrich": true (webhook only).
./scripts/add-target.sh --enrich <name> https://<board-host>/<webhook-path> <keychainService>
# hidden prompt for the secret; stored with `security -i` (never in argv); initializes or upserts routes.json
```

Target options the script can set:

- `--filter none|actionable|workflow` writes `"filter"`. `"workflow"` forwards only workflow
  transitions (`workflow.needs_input`, `workflow.run_paused`, `workflow.run_ended`), `pr.watch_wake`
  and `relay.gap`/`relay.stall`/`relay.batch`; thread settles and ticks are dropped.
- `--enrich` writes `"enrich": true` (webhook targets only; rejected with `--adapter claude-routine`,
  exit 64). Events are enriched with live T3 workflow/step/model/Boat metadata, and active
  workflows are synced every 5 s. `--no-enrich` removes the key.
- Without a flag, re-running for an existing target keeps its current `filter` and `enrich`, so a
  plain webhook re-run leaves the target unchanged.

Only the machine owner should type or paste secrets. An agent should run the script only when the
owner is at the prompt (with `LOOK-AWAY`), or ask the owner to run it. Run it again with the same
name and service to rotate a secret or change a URL. Then edit `routes` as needed and restart:

```sh
launchctl kickstart -k gui/$(id -u)/com.t3workflow.t3-relay
```
*(Substitute your LaunchAgent label if you installed with a custom one.)*

## 4. What a GrokBot webhook receives (the receiver contract)

Every POST to every target has the same body, unchanged from the single-target version:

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

Each target is signed with **its own** secret. A secret configured for `app` will not verify a
request sent to `chief`.

Event types currently discovered from T3: `thread.run_settled`, `thread.needs_input`,
`thread.input_resolved`, `thread.guest_request`, `thread.guest_request_resolved` and
`pr.watch_wake`, plus the relay's own `relay.gap` and `relay.tick`. New T3 event types are picked up
automatically every 5 minutes, so receivers must ignore types they don't know (and still return
2xx).

`relay.gap` means T3 reported a truncated cursor, after a buffer overflow or a T3 restart.
Some events may be missing. The receiver should re-check the state of the threads it cares about
(`data.affectedEventTypes`, `data.details`) instead of trusting its event history.

### `relay.tick`

`relay.tick` is a heartbeat that lets a receiver re-check the state it watches even when no T3
event arrives (for example, a parent thread that stalled without settling).

| Setting (`.env`) | Default | Meaning |
| --- | --- | --- |
| `RELAY_TICK_INTERVAL_MINUTES` | `30` | How often ticks are sent. Integer, `0` turns ticks off. |
| `RELAY_TICK_ACTIVE_WINDOW_HOURS` | `6` | A target is active when a forwarded T3 event was delivered to it within this window. Integer, at least `1`. |

- Every interval, each **active** target gets exactly one `relay.tick` in its own durable queue,
  signed with its own secret and sent with the same headers as any other event. Idle targets get
  nothing, and ticks are never fanned out to every target.
- Activity means a successful (2xx) delivery of a forwarded T3 event. Ticks, `relay.gap` and
  failed or dead-lettered deliveries do not count, so a target kept alive only by ticks, or one
  whose receiver keeps failing, goes idle after the window.
- Activity per target (last delivery time and project IDs seen) is kept in `state.json`
  (`targetActivity`), so the window survives a relay restart.
- `data` carries `target`, `projectIds` (sorted; the projects whose events reached this target
  within the window, possibly empty), `lastActivityAt` (ISO time of the last counted delivery),
  `activeWindowHours` and `intervalMinutes`. `eventId` is `tick_<epochMs>_<target>_<random>`.

```json
{
  "source": "t3-relay",
  "machine": "mac-mini",
  "eventId": "tick_1767227400000_app_1a2b3c4d",
  "type": "relay.tick",
  "timestamp": "2026-01-01T00:30:00.000Z",
  "data": {
    "target": "app",
    "projectIds": ["<projectId>"],
    "lastActivityAt": "2026-01-01T00:12:04.000Z",
    "activeWindowHours": 6,
    "intervalMinutes": 30
  }
}
```

A receiver that does not use ticks should return 2xx and ignore them.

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
- **Dual delivery:** during a cutover, both bots receive the same event with the same
  `eventId`. Each bot should act only on what it owns (for example, only one of them should
  post to a shared channel) until the route is switched.

### Minimal GrokBot receiver check (TypeScript)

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

## 5. Setting up a new GrokBot target, end to end

1. **On the GrokBot side:** create the webhook routine in GrokBot (GrokBot issues the routine's
   webhook URL and key in the app's sidebar). Keep the key out of chat and git.
2. **On the Mac:** run `./scripts/add-target.sh <name> <url> t3-relay-<name>`. The machine owner
   pastes the GrokBot-issued key at the hidden prompt (`LOOK-AWAY`), then clears clipboard and
   Terminal.
3. **Find the projectId** to route. It is the T3 project's id, the same value that appears as
   `data.projectId` in delivered events. It can also be found with T3's project list tools.
4. **Start with dual delivery:** `"routes": { "<projectId>": ["chief", "<name>"] }`, then
   restart the relay.
5. **Verify** in `~/Library/Logs/t3-relay.log`:
   - `"msg":"delivery targets configured"` lists both targets, with `"source":"routes.json"`;
   - `"msg":"forwarded event","target":"<name>","status":200` appears after the next event in
     that project;
   - there are no `"lastStatus":401` or `"lastStatus":403` lines for the target;
   - `~/.local/state/t3-relay/targets/<name>.json` shows an empty `queue` once it has caught up.
6. **Cut over:** change the route to `["<name>"]` and restart.
   **Roll back:** put `chief` back in the route, or delete `routes.json` to return to legacy
   `.env` mode.

## 6. Files and state

| Path | Contents |
| --- | --- |
| `~/.config/t3-relay/routes.json` | targets, routes and default (no secrets), mode 600 |
| macOS login Keychain, service `t3-relay-<name>` | one webhook secret per target |
| `~/.local/state/t3-relay/state.json` | per-event-type T3 cursors, the ingest dedup ring, the thread-to-project cache and per-target `relay.tick` activity (`targetActivity`) |
| `~/.local/state/t3-relay/targets/<name>.json` | that target's pending queue and delivered/dead-lettered eventId ring |
| `~/.local/state/t3-relay/dead-letter.<name>.ndjson` | events that target couldn't take within the retry window (`dead-letter.ndjson` in legacy mode) |
| `~/Library/Logs/t3-relay.log` | JSON logs; delivery lines carry `target`, never URLs or secrets |

## 7. Troubleshooting

| Symptom | Likely cause and fix |
| --- | --- |
| Relay exits at startup: `Missing Keychain secret for target(s): X (keychain service S)` | Run `add-target.sh` for X, or fix `keychainService` in routes.json. |
| Relay exits: `Invalid routes file …` | Fix the JSON or schema; the message names the field. |
| Repeated `webhook delivery failed, retrying` with `lastStatus` 401/403 for one target | Its Keychain secret doesn't match the receiver's. Re-run `add-target.sh` with the right secret and restart. Other targets are unaffected. |
| A project's events go to `default` | The event has no `projectId` and no cached thread or parent thread yet, or the projectId in `routes` doesn't match exactly. |
| One target's queue keeps growing | That target is down or slow. It's isolated: the other targets and the T3 cursor keep moving. Check the receiver, then its dead-letter file. |

## 8. Changing the code

- Routing logic: `src/routing.ts` (`Router.route`, `buildRoutingTable`, `parseRoutesFile`).
- `relay.tick`: `T3Relay.tick` in `src/relay.ts` (activity comes from the dispatcher's
  `onDelivered` listener and is persisted by `StateStore` in `src/state.ts`).
- Queues and retries: `src/delivery.ts`. Wire format and signing: `src/webhook.ts` (keep the
  body and headers unchanged; receivers depend on them).
- Tests: `tests/routing.test.ts` (routing, fallback, fan-out, isolation, restart durability,
  legacy mode), `tests/relay.test.ts` (including the `relay.tick` suite), and
  `tests/scripts.test.ts`. Run `bun test` and `bunx tsc --noEmit`.
- After deploying code changes, restart the LaunchAgent and confirm a 2xx line for each target.
