#!/usr/bin/env bash
set -euo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PLIST_NAME="com.natef.t3-relay.plist"
LABEL="com.natef.t3-relay"
SRC_PLIST="$REPO_DIR/launchd/$PLIST_NAME"
DST_DIR="$HOME/Library/LaunchAgents"
DST_PLIST="$DST_DIR/$PLIST_NAME"
UID_NUM="$(id -u)"

mkdir -p "$DST_DIR" "$HOME/Library/Logs" "$HOME/.local/state/t3-relay"
cp "$SRC_PLIST" "$DST_PLIST"
chmod 644 "$DST_PLIST"

echo "Installed LaunchAgent plist to $DST_PLIST"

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
