#!/usr/bin/env bash
set -euo pipefail
# shellcheck source=common.sh
source "$(dirname "$0")/common.sh"

VENV="${STATE_DIR}/sample-project-venv"
if [[ ! -x "${VENV}/bin/python" ]]; then
  log "Creating an isolated Python environment for the sample-project tests"
  python3 -m venv "$VENV" || die "Could not create a virtual environment. Install python3-venv and retry."
fi
if ! "${VENV}/bin/python" -c 'import requests' >/dev/null 2>&1; then
  log "Installing the sample project's HTTP-client dependency"
  "${VENV}/bin/python" -m pip install --disable-pip-version-check -r "${ROOT_DIR}/sample-project/requirements.txt"
fi

log "Running the sample-project acceptance tests (baseline failures are expected)"
cd "${ROOT_DIR}/sample-project"
"${VENV}/bin/python" -m unittest -v
