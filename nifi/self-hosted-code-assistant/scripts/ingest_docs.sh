#!/usr/bin/env bash
set -euo pipefail
# shellcheck source=common.sh
source "$(dirname "$0")/common.sh"

require_command kubectl
require_command curl
[[ -d "${ROOT_DIR}/documents" ]] || die "The documents/ directory is missing."
POD="$(ready_nifi_pod)" || die "No ready ${NIFI_APP} pod found in namespace ${JUJU_MODEL}. Run `just setup` first."

# This is a full re-index operation: clear the collection, then let NiFi read
# every Markdown file again. Do not start another ingest while the previous
# run is still draining through the NiFi queues.
curl -fsS -X POST "http://127.0.0.1:${RAG_LOCAL_PORT}/ingest/reset" >/dev/null \
  || die "Could not reset the RAG index. Check `just forwards` and the RAG API health endpoint."

kubectl -n "$JUJU_MODEL" exec "$POD" -c nifi -- mkdir -p /tmp/workshop-input
kubectl -n "$JUJU_MODEL" cp -c nifi "${ROOT_DIR}/documents/." "${POD}:/tmp/workshop-input"
log "Reset the Qdrant collection and copied Markdown documents to ${POD}:/tmp/workshop-input."
log "NiFi GetFile -> SplitText will create chunks and POST them individually to the RAG API."
