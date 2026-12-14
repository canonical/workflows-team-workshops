#!/usr/bin/env bash
set -euo pipefail
# shellcheck source=common.sh
source "$(dirname "$0")/common.sh"
require_command kubectl
require_command curl

start_forward "ollama" "11434" "service/ollama" "11434" "http://127.0.0.1:11434/api/tags"
start_forward "rag-api" "$RAG_LOCAL_PORT" "service/rag-api" "8000" "http://127.0.0.1:${RAG_LOCAL_PORT}/health"
POD=""
for attempt in $(seq 1 60); do
  POD="$(ready_nifi_pod 2>/dev/null || true)"
  [[ -n "$POD" ]] && break
  sleep 5
done
[[ -n "$POD" ]] || die "No ready nifi-k8s pod found in namespace ${JUJU_MODEL}. Check 'juju status' and 'kubectl get pods -n ${JUJU_MODEL}'."

NIFI_PID_FILE="${STATE_DIR}/nifi.pid"
NIFI_HEALTH_URL="http://127.0.0.1:${NIFI_LOCAL_PORT}/nifi-api/flow/about"
NIFI_FORWARD_ACTIVE=false
if [[ -f "$NIFI_PID_FILE" ]]; then
  old_pid="$(cat "$NIFI_PID_FILE" 2>/dev/null || true)"
  if [[ -n "$old_pid" ]] && kill -0 "$old_pid" 2>/dev/null; then
    if curl --silent --show-error --max-time 2 "$NIFI_HEALTH_URL" >/dev/null 2>&1; then
      NIFI_FORWARD_ACTIVE=true
    else
      kill "$old_pid" 2>/dev/null || true
    fi
  fi
  if [[ "$NIFI_FORWARD_ACTIVE" != true ]]; then rm -f "$NIFI_PID_FILE"; fi
fi
if [[ "$NIFI_FORWARD_ACTIVE" != true ]]; then
  if curl --silent --show-error --max-time 2 "$NIFI_HEALTH_URL" >/dev/null 2>&1; then
    die "Local port ${NIFI_LOCAL_PORT} is already serving a response, but no workshop NiFi port-forward owns it. Stop the other service and rerun 'just forwards'."
  fi
  nohup kubectl -n "$JUJU_MODEL" port-forward --address 127.0.0.1 "pod/${POD}" "${NIFI_LOCAL_PORT}:8080" >"${STATE_DIR}/nifi.log" 2>&1 &
  echo $! > "$NIFI_PID_FILE"
fi

for attempt in $(seq 1 60); do
  if curl -fsS "http://127.0.0.1:11434/api/tags" >/dev/null 2>&1 && curl -fsS "http://127.0.0.1:${RAG_LOCAL_PORT}/health" >/dev/null 2>&1 && curl -fsS "http://127.0.0.1:${NIFI_LOCAL_PORT}/nifi-api/flow/about" >/dev/null 2>&1; then
    log "Port-forwards are running (Ollama 11434, RAG API ${RAG_LOCAL_PORT}, NiFi ${NIFI_LOCAL_PORT})"
    exit 0
  fi
  sleep 2
done

die "Port-forward did not become ready. Inspect ${STATE_DIR}/*.log."
