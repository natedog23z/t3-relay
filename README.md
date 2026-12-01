# t3-relay

Small, always-on macOS service (Bun + TypeScript, zero runtime dependencies) that subscribes to **every** MCP Event emitted by local T3 Code (`SEP-3415`, `io.modelcontextprotocol/events`) and forwards each event as a signed HTTPS POST to a Grok Bot webhook.

## Features

- **Dynamic event discovery**: Calls `events/list` at startup and periodically (every 5 min) instead of hardcoding event types, automatically subscribing to new types as T3 adds or enables them.
- **Full scope**: Subscribes to all projects/threads/workflows with `includeSubagentChildren: true` (or narrows via optional `EVENT_TYPES` allowlist).
- **Stream-first + poll fallback**: Prefers `events/stream` (SSE with SEP-3415 heartbeat watchdog) and falls back to `events/poll` every 15s if streaming fails, with exponential backoff up to 60s on network loss or T3 restarts.
- **Crash-safe cursor resume & gap detection**: Atomically persists per-event-type cursors and recent `eventId`s to `~/.local/state/t3-relay/state.json`. If T3 reports `truncated: true`, emits a synthetic `relay.gap` event so the bot knows to reconcile thread state.
- **Reliable signed delivery**: Signs raw JSON body with HMAC-SHA256 (`X-Relay-Signature: sha256=<hex>` and `X-Hub-Signature-256: sha256=<hex>`), deduplicates by `eventId`, retries non-2xx/network errors with backoff up to ~10 minutes, and writes exhausted failures to `dead-letter.ndjson` (never drops silently).
- **Always-on macOS LaunchAgent**: Runs via `com.natef.t3-relay` (`RunAtLoad`, `KeepAlive`) and logs to `~/Library/Logs/t3-relay.log` with built-in size rotation (10 MiB × 5 files).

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

Put that token in `T3_MCP_TOKEN` in `.env`, along with `GROKBOT_WEBHOOK_URL` and `GROKBOT_WEBHOOK_SECRET`.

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

## LaunchAgent (`com.natef.t3-relay`)

Install & start:

```sh
./scripts/install-launchagent.sh
```

Manage manually:

```sh
# Status
launchctl print gui/$(id -u)/com.natef.t3-relay

# Start (if unloaded)
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.natef.t3-relay.plist

# Restart
launchctl kickstart -k gui/$(id -u)/com.natef.t3-relay

# Stop
launchctl bootout gui/$(id -u)/com.natef.t3-relay

# Logs
tail -f ~/Library/Logs/t3-relay.log
```
