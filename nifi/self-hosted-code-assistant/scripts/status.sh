#!/usr/bin/env bash
set -euo pipefail
# shellcheck source=common.sh
source "$(dirname "$0")/common.sh"

log "Juju status"
juju status -m "${WORKSHOP_JUJU_CONTROLLER}:${JUJU_MODEL}" || true
log "Kubernetes resources in ${JUJU_MODEL}"
kubectl -n "$JUJU_MODEL" get pods,pvc,svc || true
log "Ollama model API"
curl -sS "http://127.0.0.1:11434/api/tags" | python3 -m json.tool || true
log "RAG API health"
curl -sS "http://127.0.0.1:${RAG_LOCAL_PORT}/health" | python3 -m json.tool || true
log "Indexed-document statistics"
curl -sS "http://127.0.0.1:${RAG_LOCAL_PORT}/stats" | python3 -m json.tool || true
