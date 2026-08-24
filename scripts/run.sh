#!/usr/bin/env bash
#
# Build and run Heddle in one of two modes:
#
#   separate  - API (cargo) and UI (Vite dev server) as two processes, with hot
#               reload. UI on http://localhost:5173, API on http://127.0.0.1:8420
#               (Vite proxies /api to the API). Best for development.
#
#   combined  - Build the UI to static assets and run the single binary with the
#               UI embedded. Everything on http://127.0.0.1:8420. Matches the
#               production/Docker build.
#
# Usage:
#   scripts/run.sh [separate|combined]
#
# Defaults to "separate". Override the bind address with HEDDLE_ADDR.

set -euo pipefail

# Repository root, regardless of where the script is called from.
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

MODE="${1:-separate}"

# Install UI dependencies only when they are missing.
ensure_ui_deps() {
	if [ ! -d ui/node_modules ]; then
		echo ">> Installing UI dependencies..."
		(cd ui && npm install)
	fi
}

case "$MODE" in
separate | dev)
	ensure_ui_deps
	echo ">> Starting API (heddle) and UI (Vite) - press Ctrl-C to stop both"
	echo "   API: http://127.0.0.1:8420    UI: http://localhost:5173"

	cargo run -p heddle-server -- run &
	API_PID=$!
	(cd ui && npm run dev) &
	UI_PID=$!

	# Stop both children when this script exits or is interrupted (portable to the
	# macOS system bash, which lacks `wait -n`).
	trap 'kill "$API_PID" "$UI_PID" 2>/dev/null || true' EXIT INT TERM
	wait
	;;

combined | embedded)
	ensure_ui_deps
	echo ">> Building UI..."
	(cd ui && npm run build)
	echo ">> Running single binary with embedded UI on http://127.0.0.1:8420"
	exec cargo run -p heddle-server --features embed-ui -- run
	;;

*)
	echo "unknown mode: $MODE" >&2
	echo "usage: scripts/run.sh [separate|combined]" >&2
	exit 2
	;;
esac
