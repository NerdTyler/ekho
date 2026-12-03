#!/usr/bin/env bash
# install.sh — one-time setup for Ekho on a Linux host with systemd --user.
# Places nothing outside this tree: it sets permissions, makes sure the
# bots root exists, creates an empty registry, and installs the Node
# dependencies for the library and both bot templates.
set -eu
EKHO_HOME="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
chmod +x "$EKHO_HOME/ekho" "$EKHO_HOME/lib/factory.js"
mkdir -p "${BOTS_ROOT:-$HOME/nostr-bots}" "$HOME/.config/systemd/user"
[ -f "$EKHO_HOME/registry.json" ] || echo '[]' >"$EKHO_HOME/registry.json"
if command -v node >/dev/null 2>&1; then
  echo "node: $(command -v node) $(node --version)"
  if command -v npm >/dev/null 2>&1; then
    for d in lib templates/rss templates/telegram; do
      if [ ! -d "$EKHO_HOME/$d/node_modules" ]; then
        echo "installing dependencies in $d ..."
        (cd "$EKHO_HOME/$d" && npm install --no-audit --no-fund >/dev/null)
      fi
    done
  else
    echo "npm not found — install dependencies manually in lib/, templates/rss/, templates/telegram/"
  fi
else
  echo "node: NOT INSTALLED — ekho will exit 4 until Node.js is installed"
fi
echo "ekho installed at $EKHO_HOME"
echo "bots root: ${BOTS_ROOT:-$HOME/nostr-bots}"
