#!/usr/bin/env bash
# Start an isolated local Temporal server, the sample worker and the web app.
set -eu
cd "$(dirname "$0")/.."
umask 077

for tool in uv temporal; do
  command -v "$tool" >/dev/null || { echo "Install $tool first. See README.md." >&2; exit 1; }
done
if [[ $# -eq 1 && $1 == --setup ]]; then
  # Use shell builtins so key text never appears in a process argument.
  set +x
  if [[ -e .env || -L .env ]]; then
    echo "A .env file already exists. Edit your keys there and run bash scripts/run-local.sh." >&2
    exit 1
  fi
  echo "Enter one or both keys. Input is hidden and saved in a private .env file."
  echo "With both keys, a temporary Claude failure can send the same inputs to OpenAI."
  IFS= read -rs -p "Anthropic API key (Enter to skip) " claude_key
  printf '\n'
  IFS= read -rs -p "OpenAI API key (Enter to skip) " openai_key
  printf '\n'
  if [[ -z "${claude_key//[[:space:]]/}${openai_key//[[:space:]]/}" ]]; then
    echo "No keys entered. No file was created." >&2
    exit 1
  fi
  (set -C; printf 'ANTHROPIC_API_KEY=%s\nOPENAI_API_KEY=%s\n' "$claude_key" "$openai_key" > .env)
  unset claude_key openai_key
  shift
elif [[ $# -ne 0 && ( $# -ne 2 || $1 != --extra || ${2:-} != bedrock ) ]]; then
  echo "Usage: bash scripts/run-local.sh [--setup | --extra bedrock]" >&2
  exit 2
fi
export UV_PROJECT_ENVIRONMENT=.venv
uv sync --locked --inexact "$@"

# Keep the application database and Temporal history together across restarts.
export AGENT_DATA_DIR="${AGENT_DATA_DIR:-.data}"
web="${AGENT_WEB_PORT:-8000}"
rpc="${AGENT_TEMPORAL_PORT:-7233}"
ui="${AGENT_TEMPORAL_UI_PORT:-8233}"
export TEMPORAL_ADDRESS="127.0.0.1:$rpc" TEMPORAL_UI_URL="http://127.0.0.1:$ui"
export TEMPORAL_NAMESPACE=default TEMPORAL_TLS=false TEMPORAL_API_KEY= TEMPORAL_PROFILE=

# Avoid accidentally connecting the worker to a different development server.
.venv/bin/python - "$web" "$rpc" "$ui" <<'PY'
import socket, sys
sockets = {}
for name, value in zip(("AGENT_WEB_PORT", "AGENT_TEMPORAL_PORT", "AGENT_TEMPORAL_UI_PORT"), sys.argv[1:]):
    if not value.isdecimal() or not 1 <= int(value) <= 65535:
        sys.exit(f"Choose a port from 1 to 65535 for {name}.")
    if int(value) in sockets:
        sys.exit(f"Set {name} to a distinct port. Port {value} was selected twice.")
    sock = socket.socket()
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sockets[int(value)] = sock
    try:
        sock.bind(("127.0.0.1", int(value)))
    except OSError as exc:
        sys.exit(f"Cannot use port {value} ({exc.strerror}). Set {name} to a free port.")
PY

mkdir -p "$AGENT_DATA_DIR"
temporal server start-dev --ip 127.0.0.1 --port "$rpc" --ui-port "$ui" \
  --db-filename "$AGENT_DATA_DIR/temporal.db" &
server=$!
worker=
web_pid=
cleanup() {
  for pid in ${web_pid:-} ${worker:-} "$server"; do
    kill "$pid" 2>/dev/null || true
  done
  wait
}
trap cleanup EXIT
trap 'exit 130' INT TERM

for attempt in {1..30}; do
  kill -0 "$server" 2>/dev/null || exit 1
  if temporal operator cluster health --address "$TEMPORAL_ADDRESS" >/dev/null 2>&1; then break; fi
  if [ "$attempt" = 30 ]; then echo "Temporal failed to start." >&2; exit 1; fi
  sleep 1
done

.venv/bin/agent-worker &
worker=$!
.venv/bin/agent-web --host 127.0.0.1 --port "$web" &
web_pid=$!
echo "Starting assistant at http://127.0.0.1:$web/  •  Temporal at $TEMPORAL_UI_URL/  •  Ctrl-C to stop"

# Bash 3 ships on macOS and has no wait -n.
while kill -0 "$server" 2>/dev/null && kill -0 "$worker" 2>/dev/null && kill -0 "$web_pid" 2>/dev/null; do
  sleep 1
done
echo "A service stopped. See its message above." >&2
exit 1
