#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT_DIR"

if [ -f "$ROOT_DIR/.env" ]; then
  set -a
  # shellcheck disable=SC1091
  source "$ROOT_DIR/.env"
  set +a
fi

USE_POSTGRES=false
for arg in "$@"; do
  case "$arg" in
    --postgres|-p)
      USE_POSTGRES=true
      ;;
    --help|-h)
      echo "Usage: ./dev.sh [--postgres]"
      echo "  Starts agrafal-server (127.0.0.1:8081) and the Svelte web UI (localhost:5173)."
      echo "  --postgres, -p   Start PostgreSQL via docker compose and run server with --features postgres."
      exit 0
      ;;
    *)
      echo "Unknown option: $arg (use --help for usage)" >&2
      exit 1
      ;;
  esac
done

if [ ! -d "$ROOT_DIR/web/node_modules" ]; then
  echo "[dev] Installing web dependencies..."
  npm --prefix "$ROOT_DIR/web" install
fi

SERVER_PID=""
WEB_PID=""

cleanup() {
  echo ""
  echo "[dev] Shutting down..."
  [ -n "$WEB_PID" ] && kill "$WEB_PID" 2>/dev/null || true
  [ -n "$SERVER_PID" ] && kill "$SERVER_PID" 2>/dev/null || true
  wait "$WEB_PID" 2>/dev/null || true
  wait "$SERVER_PID" 2>/dev/null || true
}
trap cleanup INT TERM EXIT

if [ "$USE_POSTGRES" = true ]; then
  echo "[dev] Starting PostgreSQL via docker compose..."
  docker compose up -d
  export DATABASE_URL="${DATABASE_URL:-postgres://agrafal:agrafal_dev_password@localhost:5432/agrafal}"
  echo "[dev] Starting agrafal-server with PostgreSQL persistence..."
  cargo run -p agrafal-server --features postgres &
  SERVER_PID=$!
else
  echo "[dev] Starting agrafal-server (in-memory store)..."
  cargo run -p agrafal-server &
  SERVER_PID=$!
fi

echo "[dev] Starting Svelte dashboard on http://localhost:5173 ..."
npm --prefix "$ROOT_DIR/web" run dev &
WEB_PID=$!

echo "[dev] Press Ctrl+C to stop both services."
wait
