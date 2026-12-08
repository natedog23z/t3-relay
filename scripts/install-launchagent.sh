#!/usr/bin/env bash
# Generate and install (or restart) the macOS LaunchAgent plist for t3-relay.
#
# Usage: scripts/install-launchagent.sh [--dry-run] [label]
# Env:
#   T3_RELAY_LABEL          LaunchAgent label (default: com.t3workflow.t3-relay)
#   LAUNCHAGENTS_DIR        Target directory (default: ~/Library/LaunchAgents)
#   BUN_BIN                 Path to bun binary (default: detected via PATH)
#   T3_RELAY_LAUNCHCTL_LIST Optional newline-separated labels for testing
set -euo pipefail

DRY_RUN=0
ARG_LABEL=""
for arg in "$@"; do
  case "$arg" in
    --dry-run)
      DRY_RUN=1
      ;;
    -h|--help)
      echo "Usage: $0 [--dry-run] [label]"
      exit 0
      ;;
    -*)
      echo "Unknown option: $arg" >&2
      exit 64
      ;;
    *)
      if [[ -n "$ARG_LABEL" ]]; then
        echo "Usage: $0 [--dry-run] [label]" >&2
        exit 64
      fi
      ARG_LABEL="$arg"
      ;;
  esac
done

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LABEL="${ARG_LABEL:-${T3_RELAY_LABEL:-com.t3workflow.t3-relay}}"
if [[ ! "$LABEL" =~ ^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$ ]]; then
  echo "Invalid LaunchAgent label: $LABEL" >&2
  exit 65
fi

BUN_BIN="${BUN_BIN:-$(command -v bun || true)}"
if [[ -z "$BUN_BIN" || ! -x "$BUN_BIN" ]]; then
  echo "bun binary not found. Install Bun first (brew install oven-sh/bun/bun) or set BUN_BIN." >&2
  exit 69
fi

DST_DIR="${LAUNCHAGENTS_DIR:-$HOME/Library/LaunchAgents}"
DST_PLIST="$DST_DIR/$LABEL.plist"
LOG_DIR="$HOME/Library/Logs"
STATE_DIR="$HOME/.local/state/t3-relay"
UID_NUM="$(id -u)"

# Guard against double-installing a second t3-relay LaunchAgent alongside an existing one.
CONFLICTS=()
if [[ -n "${T3_RELAY_LAUNCHCTL_LIST+x}" ]]; then
  LOADED_LABELS="$T3_RELAY_LAUNCHCTL_LIST"
else
  LOADED_LABELS="$(launchctl list 2>/dev/null | awk 'NR>1 {print $3}' || true)"
fi
while IFS= read -r existing; do
  [[ -z "$existing" ]] && continue
  if [[ "$existing" == *t3-relay* && "$existing" != "$LABEL" ]]; then
    CONFLICTS+=("$existing (loaded)")
  fi
done <<< "$LOADED_LABELS"

if [[ -d "$DST_DIR" ]]; then
  for plist in "$DST_DIR"/*.plist; do
    [[ -e "$plist" ]] || continue
    base="$(basename "$plist" .plist)"
    [[ "$base" == "$LABEL" ]] && continue
    if [[ "$base" == *t3-relay* ]] || grep -Eq 't3-relay/src/index\.ts|t3-relay\.log' "$plist" 2>/dev/null; then
      CONFLICTS+=("$base ($plist)")
    fi
  done
fi

if (( ${#CONFLICTS[@]} > 0 )); then
  echo "Refusing to install '$LABEL': another t3-relay LaunchAgent already exists:" >&2
  for c in "${CONFLICTS[@]}"; do
    echo "  - $c" >&2
  done
  echo "Running two relays delivers every event twice. Either:" >&2
  echo "  1. Re-run with the existing label: $0 <existing-label>" >&2
  echo "  2. Unload and remove the old agent first:" >&2
  echo "       launchctl bootout gui/$UID_NUM/<existing-label> && rm \"$DST_DIR/<existing-label>.plist\"" >&2
  exit 78
fi

xml_escape() {
  local s="$1"
  s="${s//&/&amp;}"
  s="${s//</&lt;}"
  s="${s//>/&gt;}"
  printf '%s' "$s"
}

ESC_LABEL="$(xml_escape "$LABEL")"
ESC_BUN="$(xml_escape "$BUN_BIN")"
ESC_REPO="$(xml_escape "$REPO_DIR")"
ESC_HOME="$(xml_escape "$HOME")"
ESC_LOG_DIR="$(xml_escape "$LOG_DIR")"
BUN_DIR="$(dirname "$BUN_BIN")"
ESC_PATH="$(xml_escape "$BUN_DIR:/opt/homebrew/bin:$HOME/.local/bin:/usr/local/bin:/usr/bin:/bin")"

mkdir -p "$DST_DIR" "$LOG_DIR" "$STATE_DIR"
TMP_PLIST="$DST_PLIST.tmp.$$"
trap 'rm -f "$TMP_PLIST"' EXIT

cat > "$TMP_PLIST" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>${ESC_LABEL}</string>

  <key>ProgramArguments</key>
  <array>
    <string>${ESC_BUN}</string>
    <string>run</string>
    <string>${ESC_REPO}/src/index.ts</string>
    <string>--log-file</string>
    <string>${ESC_LOG_DIR}/t3-relay.log</string>
  </array>

  <key>WorkingDirectory</key>
  <string>${ESC_REPO}</string>

  <key>EnvironmentVariables</key>
  <dict>
    <key>HOME</key>
    <string>${ESC_HOME}</string>
    <key>PATH</key>
    <string>${ESC_PATH}</string>
  </dict>

  <key>RunAtLoad</key>
  <true/>

  <key>KeepAlive</key>
  <true/>

  <key>ThrottleInterval</key>
  <integer>5</integer>

  <key>ProcessType</key>
  <string>Background</string>

  <key>StandardOutPath</key>
  <string>${ESC_LOG_DIR}/t3-relay.stdout.log</string>

  <key>StandardErrorPath</key>
  <string>${ESC_LOG_DIR}/t3-relay.err.log</string>
</dict>
</plist>
EOF

if command -v plutil >/dev/null 2>&1; then
  plutil -lint "$TMP_PLIST" >/dev/null
fi

chmod 644 "$TMP_PLIST"
mv "$TMP_PLIST" "$DST_PLIST"
trap - EXIT

echo "Installed LaunchAgent plist to $DST_PLIST (label: $LABEL)"

if (( DRY_RUN == 1 )); then
  echo "Dry run: skipped launchctl bootstrap/kickstart."
  exit 0
fi

if launchctl print "gui/$UID_NUM/$LABEL" >/dev/null 2>&1; then
  echo "Service already loaded; restarting via kickstart -k..."
  launchctl kickstart -k "gui/$UID_NUM/$LABEL"
else
  echo "Bootstrapping service..."
  launchctl bootstrap "gui/$UID_NUM" "$DST_PLIST"
fi

echo "Done. Check status with:"
echo "  launchctl print gui/$UID_NUM/$LABEL"
echo "  tail -f ~/Library/Logs/t3-relay.log"
