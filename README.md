# t3-relay

This macOS service routes T3 Code MCP events (SEP-3415) to Claude Code routines and signed HTTPS webhooks. A project can send workflow events to its routine while an enriched webhook keeps t3-board up to date.

The relay discovers event types every five minutes, streams over SSE and falls back to polling. It persists cursors, learns project IDs from thread and workflow events, and sends `relay.gap` to every target if T3 reports a truncated cursor. Each target has its own durable queue, retry budget and dead-letter file.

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

Set `T3_MCP_TOKEN` in `.env` and check `T3_MCP_URL`. Leave `EVENT_TYPES` unset to discover all events. By default only top-level threads produce `thread.run_settled` subscriptions.

## Configure delivery

The relay requires `~/.config/t3-relay/routes.json` even in dry-run mode. To use another path, export `ROUTES_FILE` for both the setup script and the relay. The first target becomes the default. Start with the board so unmatched projects do not trigger a routine.

```sh
./scripts/add-target.sh --enrich t3-board https://board.example/webhook t3-relay-board
./scripts/add-target.sh --adapter claude-routine manager \
  'https://api.anthropic.com/v1/claude_code/routines/<routineId>/fire' t3-relay-manager
```

Replace the example endpoints and enter each secret at the hidden prompt. The script stores secrets in the macOS login Keychain. Edit `routes` in the generated file to assign projects, for example `"routes": {"<projectId>": ["t3-board", "manager"]}`. See [the routing guide](docs/routing.md) for a complete file, event filters and delivery details.

## Usage

A dry run prints events and skips Keychain reads and outbound delivery. Use a separate state directory to keep the production cursor and queues intact.

```sh
bun run src/index.ts --dry-run --state-file "$(mktemp -d)/state.json"
```

Run directly with `bun run start`. The relay loads routes and secrets at startup.

## Tests

Run `bun run typecheck` and `bun test` for local checks with mock receivers. The optional live tests create real T3 threads and send events to a temporary local receiver.

```sh
# Verifies live thread.run_settled end-to-end delivery & HMAC signature:
bun run e2e

# Also verifies cursor resume across relay stop -> thread completion -> restart:
bun run e2e:resume
```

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

### Supervised thread-native Missions

After the kit creates its Mission database, point T3_NATIVE_MISSION_DB at the absolute path to ~/.local/state/t3-thread-missions/missions.db. Configure an explicit route to the enriched Board and routine for each project that runs Missions, in any repository. Leave the variable unset to disable. Keep the file readable while enabled.

The relay reads the latest sanitized snapshot and suppresses ordinary registered parent and child events. Only blocked and terminal revisions reach the routine. The exception is `pr.watch_wake`, which still reaches the project's routine so a merged `pr-safe` pull request can start the next roadmap item. Terminal snapshots can carry the roadmap `itemId`, publish mode, pull request, compare link, SHAs and QA counters. The relay omits any of these that fail validation. A native- prefix on workflowRunId identifies a synthetic Board group. Use the parent conversation for control. No workflow runs for that group.
