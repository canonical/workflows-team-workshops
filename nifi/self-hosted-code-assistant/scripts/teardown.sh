#!/usr/bin/env bash
set -euo pipefail
# shellcheck source=common.sh
source "$(dirname "$0")/common.sh"

log "Stopping workshop port-forwards"
for name in ollama rag-api nifi; do
  pid_file="${STATE_DIR}/${name}.pid"
  if [[ -f "$pid_file" ]]; then
    pid="$(cat "$pid_file" 2>/dev/null || true)"
    if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
      kill "$pid" 2>/dev/null || true
    fi
    rm -f "$pid_file"
  fi
done

MODEL_LIST="$(juju models --controller "$WORKSHOP_JUJU_CONTROLLER" 2>/dev/null || true)"
if printf '%s\n' "$MODEL_LIST" | awk 'NR > 1 { print $1 }' | grep -Fxq "$JUJU_MODEL"; then
  log "Destroying Juju model ${JUJU_MODEL} (including its Kubernetes namespace and storage)"
  juju destroy-model "${WORKSHOP_JUJU_CONTROLLER}:${JUJU_MODEL}" --destroy-storage --force --no-prompt
else
  log "Juju model ${JUJU_MODEL} is not present; nothing to destroy"
fi
rm -rf "$STATE_DIR"
log "Workshop resources removed. The Concierge controller and Kubernetes cluster were left intact."
