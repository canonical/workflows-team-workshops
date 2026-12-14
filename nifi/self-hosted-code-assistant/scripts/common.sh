#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
STATE_DIR="${ROOT_DIR}/.workshop"
mkdir -p "${STATE_DIR}"

# Load optional local defaults. Explicit environment variables take precedence
# over .env values, so CI/automation and shell-level overrides behave normally.
# Never commit .env.
if [[ -f "${ROOT_DIR}/.env" ]]; then
  while IFS= read -r -d '' entry; do
    name="${entry%%=*}"
    if [[ ! -v "$name" ]]; then
      export "$entry"
    fi
  done < <(bash -c 'set -a; source "$1"; env -0' _ "${ROOT_DIR}/.env")
fi

# Keep the configured controller name separate from Juju's JUJU_CONTROLLER
# environment variable. All model-specific commands use explicit -m targets.
WORKSHOP_JUJU_CONTROLLER="${JUJU_CONTROLLER:-concierge-k8s}"
unset JUJU_CONTROLLER
JUJU_CLOUD="${JUJU_CLOUD:-k8s}"
JUJU_MODEL="${JUJU_MODEL:-nifi-self-host-llm}"
# Older workshop releases used this model name. Keep the new repository from
# silently continuing to deploy into the old namespace when an old .env is reused.
if [[ "$JUJU_MODEL" == "private-ai-workshop" ]]; then
  printf '\n[workshop] Updating the previous default model name to nifi-self-host-llm.\n'
  JUJU_MODEL="nifi-self-host-llm"
fi
NIFI_APP="${NIFI_APP:-nifi-k8s}"
NIFI_CHANNEL="${NIFI_CHANNEL:-2.10/edge}"
OLLAMA_IMAGE="${OLLAMA_IMAGE:-ollama/ollama:0.40.21}"
QDRANT_IMAGE="${QDRANT_IMAGE:-qdrant/qdrant:v1.20.3}"
PYTHON_IMAGE="${PYTHON_IMAGE:-python:3.12-slim}"
LLM_MODEL="${LLM_MODEL:-qwen2.5-coder:3b}"
EMBEDDING_MODEL="${EMBEDDING_MODEL:-nomic-embed-text}"
RAG_TOP_K="${RAG_TOP_K:-5}"
NIFI_SPLIT_LINE_COUNT="${NIFI_SPLIT_LINE_COUNT:-24}"
NIFI_SPLIT_MAX_SIZE="${NIFI_SPLIT_MAX_SIZE:-16 KB}"
NIFI_LOCAL_PORT="${NIFI_LOCAL_PORT:-18080}"
RAG_LOCAL_PORT="${RAG_LOCAL_PORT:-8000}"

log() { printf '\n[workshop] %s\n' "$*"; }
die() { printf '\n[workshop] ERROR: %s\n' "$*" >&2; exit 1; }

require_command() {
  command -v "$1" >/dev/null 2>&1 || die "Required command '$1' was not found. See the prerequisites in README.md."
}

model_namespace() { printf '%s' "$JUJU_MODEL"; }

ready_nifi_pod() {
  kubectl -n "$(model_namespace)" get pods -o json | python3 -c '
import json,sys
obj=json.load(sys.stdin)
app=sys.argv[1]
for pod in obj.get("items", []):
    name=pod["metadata"]["name"]
    if not name.startswith(app + "-"):
        continue
    statuses=pod.get("status",{}).get("containerStatuses",[])
    if statuses and all(s.get("ready",False) for s in statuses):
        print(name)
        raise SystemExit(0)
raise SystemExit(1)
' "$NIFI_APP"
}

start_forward() {
  local name="$1" local_port="$2" target="$3" remote_port="$4" health_url="$5"
  local pid_file="${STATE_DIR}/${name}.pid"
  local log_file="${STATE_DIR}/${name}.log"
  if [[ -f "$pid_file" ]]; then
    local old_pid
    old_pid="$(cat "$pid_file" 2>/dev/null || true)"
    if [[ -n "$old_pid" ]] && kill -0 "$old_pid" 2>/dev/null; then
      if curl --silent --show-error --max-time 2 "$health_url" >/dev/null 2>&1; then
        return 0
      fi
      kill "$old_pid" 2>/dev/null || true
    fi
    rm -f "$pid_file"
  fi
  if curl --silent --show-error --max-time 2 "$health_url" >/dev/null 2>&1; then
    die "Local port ${local_port} is already serving a response, but no workshop port-forward owns it. Stop the other service and rerun 'just forwards'."
  fi
  nohup kubectl -n "$(model_namespace)" port-forward --address 127.0.0.1 "$target" "${local_port}:${remote_port}" >"$log_file" 2>&1 &
  echo $! > "$pid_file"
}
