#!/usr/bin/env bash
# Add (or update) a webhook target in ~/.config/t3-relay/routes.json and store its secret in the
# macOS login Keychain. The secret is read with a hidden prompt and never printed, written to
# routes.json, or passed on a command line.
#
# If routes.json does not exist yet, it is initialized cleanly with this target as the default.
#
# Usage: scripts/add-target.sh [--adapter webhook|claude-routine] <name> <url> <keychainService>
#   --adapter claude-routine  stores a Claude Code routine token instead of a webhook secret; the
#                             url is the routine's .../v1/claude_code/routines/<id>/fire endpoint.
#                             filter/coalesceMs default to "actionable"/20000 (edit routes.json
#                             to override). Default adapter: webhook (unchanged behaviour).
# Env:   ROUTES_FILE    (default ~/.config/t3-relay/routes.json)
#        T3_RELAY_LABEL (default: auto-detected from ~/Library/LaunchAgents or com.t3workflow.t3-relay)
set -euo pipefail

ADAPTER="webhook"
while [[ $# -gt 0 && "$1" == --* ]]; do
  case "$1" in
    --adapter)
      [[ $# -ge 2 ]] || { echo "--adapter needs a value" >&2; exit 64; }
      ADAPTER="$2"
      shift 2
      ;;
    --adapter=*)
      ADAPTER="${1#--adapter=}"
      shift
      ;;
    *)
      echo "Unknown option: $1" >&2
      exit 64
      ;;
  esac
done
if [[ "$ADAPTER" != "webhook" && "$ADAPTER" != "claude-routine" ]]; then
  echo "Invalid adapter: $ADAPTER (expected webhook or claude-routine)" >&2
  exit 64
fi

if [[ $# -ne 3 ]]; then
  echo "Usage: $0 [--adapter webhook|claude-routine] <name> <url> <keychainService>" >&2
  exit 64
fi

NAME="$1"
URL="$2"
SERVICE="$3"
REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ROUTES_FILE="${ROUTES_FILE:-$HOME/.config/t3-relay/routes.json}"

if [[ ! "$NAME" =~ ^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$ ]]; then
  echo "Invalid target name: $NAME" >&2
  exit 65
fi
if [[ "$URL" != https://* ]]; then
  echo "Target URL must start with https://" >&2
  exit 65
fi
if [[ -z "$SERVICE" ]]; then
  echo "keychainService must not be empty" >&2
  exit 65
fi

SECRET=""
if [[ "$ADAPTER" == "claude-routine" ]]; then
  SECRET_LABEL="Claude routine token"
else
  SECRET_LABEL="Webhook secret"
fi
read -r -s -p "$SECRET_LABEL for target '$NAME' (input hidden): " SECRET
echo
if [[ -z "$SECRET" ]]; then
  echo "Empty secret; aborting." >&2
  exit 65
fi

# Store in the Keychain via `security -i` on stdin, hex-encoded (-X), so the secret never appears
# in argv / `ps` output. -U updates an existing item for this service.
HEX="$(printf '%s' "$SECRET" | xxd -p | tr -d '\n')"
unset SECRET
printf 'add-generic-password -U -a t3-relay -s "%s" -l "t3-relay %s" -X %s\n' "$SERVICE" "$NAME" "$HEX" \
  | security -i >/dev/null
unset HEX

if ! security find-generic-password -s "$SERVICE" >/dev/null 2>&1; then
  echo "Failed to store secret in Keychain service $SERVICE" >&2
  exit 70
fi
echo "Stored secret in Keychain service: $SERVICE"

# Initialize routes.json on first run, or upsert the target (atomic replace, mode 600) and validate.
mkdir -p "$(dirname "$ROUTES_FILE")"
T3R_ADAPTER="$ADAPTER" T3R_NAME="$NAME" T3R_URL="$URL" T3R_SERVICE="$SERVICE" T3R_ROUTES_FILE="$ROUTES_FILE" T3R_REPO="$REPO_DIR" \
  bun -e '
    import * as fs from "node:fs";
    const { parseRoutesFile } = await import(`${process.env.T3R_REPO}/src/routing.ts`);
    const file = process.env.T3R_ROUTES_FILE!;
    const target: Record<string, unknown> = {
      name: process.env.T3R_NAME!,
      url: process.env.T3R_URL!,
      keychainService: process.env.T3R_SERVICE!,
    };
    // Only claude-routine targets carry an adapter field; webhook targets stay byte-identical.
    if (process.env.T3R_ADAPTER === "claude-routine") target.adapter = "claude-routine";
    const existed = fs.existsSync(file);
    const data = existed
      ? JSON.parse(fs.readFileSync(file, "utf8"))
      : { targets: [], routes: {}, default: [target.name] };
    data.targets = Array.isArray(data.targets) ? data.targets : [];
    const i = data.targets.findIndex((t: { name?: string }) => t && t.name === target.name);
    if (i !== -1 && target.adapter === "claude-routine") {
      // Re-running for an existing routine target keeps its filter/coalesce/header overrides.
      const prev = data.targets[i] ?? {};
      for (const k of ["filter", "coalesceMs", "anthropicVersion", "anthropicBeta"]) {
        if (prev[k] !== undefined) target[k] = prev[k];
      }
    }
    if (i === -1) data.targets.push(target); else data.targets[i] = target;
    if (!Array.isArray(data.default) || data.default.length === 0) {
      data.default = [target.name];
    }
    parseRoutesFile(data, file);
    const tmp = `${file}.tmp.${process.pid}`;
    fs.writeFileSync(tmp, JSON.stringify(data, null, 2) + "\n", { mode: 0o600 });
    fs.renameSync(tmp, file);
    const action = !existed ? "Initialized" : i === -1 ? "Added" : "Updated";
    console.log(`${action} target "${target.name}" in ${file}`);
  '
chmod 600 "$ROUTES_FILE"

DETECTED_LABEL="${T3_RELAY_LABEL:-}"
if [[ -z "$DETECTED_LABEL" && -d "$HOME/Library/LaunchAgents" ]]; then
  MATCHES=()
  for plist in "$HOME/Library/LaunchAgents"/*t3-relay*.plist; do
    [[ -e "$plist" ]] || continue
    MATCHES+=("$(basename "$plist" .plist)")
  done
  if (( ${#MATCHES[@]} == 1 )); then
    DETECTED_LABEL="${MATCHES[0]}"
  fi
fi
LABEL="${DETECTED_LABEL:-com.t3workflow.t3-relay}"

cat <<EOF
Next steps:
  1. Route projects to it by editing "routes" in $ROUTES_FILE, e.g.
       "routes": { "<projectId>": ["<default-target>", "$NAME"] }   # dual delivery during cutover
  2. Restart the relay:
       launchctl kickstart -k gui/\$(id -u)/$LABEL
EOF
