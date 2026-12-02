#!/usr/bin/env bash
# Add (or update) a webhook target in ~/.config/t3-relay/routes.json and store its secret in the
# macOS login Keychain. The secret is read with a hidden prompt and never printed, written to
# routes.json, or passed on a command line.
#
# Usage: scripts/add-target.sh <name> <url> <keychainService>
# Env:   ROUTES_FILE (default ~/.config/t3-relay/routes.json)
set -euo pipefail

if [[ $# -ne 3 ]]; then
  echo "Usage: $0 <name> <url> <keychainService>" >&2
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
if [[ ! -f "$ROUTES_FILE" ]]; then
  echo "Routes file not found: $ROUTES_FILE" >&2
  echo "Create it first (see README > Per-project routing) so the existing default target is kept." >&2
  exit 66
fi

SECRET=""
read -r -s -p "Webhook secret for target '$NAME' (input hidden): " SECRET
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

# Upsert the target in routes.json (atomic replace, mode 600) and validate the result.
T3R_NAME="$NAME" T3R_URL="$URL" T3R_SERVICE="$SERVICE" T3R_ROUTES_FILE="$ROUTES_FILE" T3R_REPO="$REPO_DIR" \
  bun -e '
    import * as fs from "node:fs";
    const { parseRoutesFile } = await import(`${process.env.T3R_REPO}/src/routing.ts`);
    const file = process.env.T3R_ROUTES_FILE;
    const data = JSON.parse(fs.readFileSync(file, "utf8"));
    const target = { name: process.env.T3R_NAME, url: process.env.T3R_URL, keychainService: process.env.T3R_SERVICE };
    data.targets = Array.isArray(data.targets) ? data.targets : [];
    const i = data.targets.findIndex((t) => t && t.name === target.name);
    if (i === -1) data.targets.push(target); else data.targets[i] = target;
    parseRoutesFile(data, file);
    const tmp = `${file}.tmp.${process.pid}`;
    fs.writeFileSync(tmp, JSON.stringify(data, null, 2) + "\n", { mode: 0o600 });
    fs.renameSync(tmp, file);
    console.log(`${i === -1 ? "Added" : "Updated"} target "${target.name}" in ${file}`);
  '
chmod 600 "$ROUTES_FILE"

cat <<EOF
Next steps:
  1. Route projects to it by editing "routes" in $ROUTES_FILE, e.g.
       "routes": { "<projectId>": ["jake", "$NAME"] }   # dual delivery during cutover
  2. Restart the relay:
       launchctl kickstart -k gui/\$(id -u)/com.natef.t3-relay
EOF
