#!/usr/bin/env bash
set -euo pipefail

# shellcheck source=common.sh
source "$(dirname "$0")/common.sh"

export NIFI_LOCAL_PORT NIFI_SPLIT_LINE_COUNT NIFI_SPLIT_MAX_SIZE

POD="$(ready_nifi_pod)" || die "No ready NiFi pod found."

kubectl -n "$JUJU_MODEL" exec "$POD" -c nifi -- \
    mkdir -p /tmp/workshop-input

log "Ensured NiFi input directory exists."

exec python3 "${ROOT_DIR}/scripts/configure_nifi_flow.py"