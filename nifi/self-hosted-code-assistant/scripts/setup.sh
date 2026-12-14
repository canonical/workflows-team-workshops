#!/usr/bin/env bash
set -euo pipefail
# shellcheck source=common.sh
source "$(dirname "$0")/common.sh"

log "Checking local tools and preparing Concierge Kubernetes if required"
require_command snap
require_command sudo
require_command python3
require_command git

# curl is used for health checks, jq for status checks, and envsubst for manifests.
missing_packages=()
command -v curl >/dev/null 2>&1 || missing_packages+=(curl)
command -v jq >/dev/null 2>&1 || missing_packages+=(jq)
command -v envsubst >/dev/null 2>&1 || missing_packages+=(gettext-base)
command -v openssl >/dev/null 2>&1 || missing_packages+=(openssl)
python3 -m venv "${STATE_DIR}/venv-check" >/dev/null 2>&1 || missing_packages+=(python3-venv)
rm -rf "${STATE_DIR}/venv-check"
if ((${#missing_packages[@]})); then
  log "Installing missing system packages: ${missing_packages[*]}"
  sudo apt-get update
  sudo apt-get install -y "${missing_packages[@]}"
fi
require_command curl
require_command openssl

# Do not run Concierge over an existing Juju setup just because the configured
# controller/cloud names do not match. That could create an unexpected second
# cluster. Reuse a matching setup; bootstrap only when no controller exists.
controller_names() {
  juju controllers 2>/dev/null | awk 'NR > 1 { name=$1; sub(/\*$/, "", name); if (name != "") print name }'
}
cloud_names() {
  # --all is important: the default listing omits clouds without credentials.
  juju clouds --client --all 2>/dev/null | awk '{ print $1 }'
}

NEED_PREPARE=false
if ! command -v juju >/dev/null 2>&1; then
  NEED_PREPARE=true
else
  EXISTING_CONTROLLERS="$(controller_names || true)"
  if [[ -z "$EXISTING_CONTROLLERS" ]]; then
    NEED_PREPARE=true
  elif ! printf '%s\n' "$EXISTING_CONTROLLERS" | grep -Fxq "$WORKSHOP_JUJU_CONTROLLER"; then
    printf '%s\n' "$EXISTING_CONTROLLERS" >&2
    die "Juju is already configured, but controller '$WORKSHOP_JUJU_CONTROLLER' was not found. Set JUJU_CONTROLLER in .env to one of the controllers above. No existing controller or cluster was changed."
  elif ! command -v kubectl >/dev/null 2>&1; then
    die "Controller '$WORKSHOP_JUJU_CONTROLLER' exists, but kubectl is missing. Install/configure kubectl for that controller's Kubernetes cluster, then rerun 'just setup'. The script will not run Concierge over an existing controller."
  elif ! printf '%s\n' "$(cloud_names || true)" | grep -Fxq "$JUJU_CLOUD"; then
    printf '%s\n' "$(cloud_names || true)" >&2
    die "Juju controller '$WORKSHOP_JUJU_CONTROLLER' exists, but client cloud '$JUJU_CLOUD' was not found. Check 'juju clouds --client --all' and set JUJU_CLOUD in .env. No existing cluster was changed."
  fi
fi

if [[ "$NEED_PREPARE" == true ]]; then
  if ! command -v kubectl >/dev/null 2>&1 && command -v juju >/dev/null 2>&1; then
    EXISTING_CONTROLLERS="$(controller_names || true)"
    if [[ -n "$EXISTING_CONTROLLERS" ]]; then
      die "Juju controllers already exist, but kubectl is missing. Install/configure kubectl for the intended cluster instead of running Concierge setup over an existing Juju installation."
    fi
  fi

  # Canonical Kubernetes and a pre-existing Docker/containerd installation can
  # contend for the same runtime paths. Never remove/reconfigure these packages
  # automatically; stop and explain before installing a new local K8s cluster.
  if ! snap list k8s >/dev/null 2>&1; then
    conflicting_packages=()
    for package in docker.io docker-ce docker-ce-cli containerd containerd.io; do
      if dpkg-query -W -f='${Status}' "$package" 2>/dev/null | grep -q '^install ok installed$'; then
        conflicting_packages+=("$package")
      fi
    done
    if snap list docker >/dev/null 2>&1; then
      conflicting_packages+=("docker snap")
    fi
    if ((${#conflicting_packages[@]})); then
      die "Found pre-existing Docker/containerd installation (${conflicting_packages[*]}). Canonical Kubernetes can conflict with these packages. The workshop will not uninstall or alter them. Use a clean Ubuntu VM, or isolate/remove the conflicting runtime yourself before running 'just setup'. See the Docker/containerd note in README.md."
    fi
  fi

  if ! command -v concierge >/dev/null 2>&1; then
    log "Installing Concierge"
    sudo snap install concierge --classic
    export PATH="${PATH}:/snap/bin"
  fi
  log "Preparing a local Juju + Canonical Kubernetes environment with Concierge"
  sudo concierge prepare -p k8s
  export PATH="${PATH}:/snap/bin"
fi

require_command juju
require_command kubectl
require_command jq
require_command envsubst

# Verify that Concierge produced the configured names, or that the existing
# controller/cloud selected above are still available.
EXISTING_CONTROLLERS="$(controller_names || true)"
printf '%s\n' "$EXISTING_CONTROLLERS" | grep -Fxq "$WORKSHOP_JUJU_CONTROLLER" || die "Juju controller '$WORKSHOP_JUJU_CONTROLLER' is not available. Set JUJU_CONTROLLER in .env to an available controller."
EXISTING_CLOUDS="$(cloud_names || true)"
printf '%s\n' "$EXISTING_CLOUDS" | grep -Fxq "$JUJU_CLOUD" || die "Juju client cloud '$JUJU_CLOUD' is not available. Check 'juju clouds --client --all' and set JUJU_CLOUD in .env."

# The current Canonical NiFi charm track declares Juju >= 3.6 and amd64.
if [[ "$(uname -m)" != "x86_64" ]]; then
  die "The selected nifi-k8s charm track currently targets amd64. This host reports $(uname -m)."
fi
JUJU_VERSION_RAW="$(juju version 2>/dev/null | head -n1)"
python3 - "$JUJU_VERSION_RAW" <<'PYJUJU'
import re
import sys
match = re.search(r"(\d+)\.(\d+)", sys.argv[1])
if not match or (int(match.group(1)), int(match.group(2))) < (3, 6):
    print("[workshop] ERROR: nifi-k8s track 2.10 requires Juju 3.6 or newer; found:", sys.argv[1], file=sys.stderr)
    raise SystemExit(1)
PYJUJU

log "Preparing Juju model ${JUJU_MODEL} on controller ${WORKSHOP_JUJU_CONTROLLER}"
MODEL_LIST="$(juju models --controller "$WORKSHOP_JUJU_CONTROLLER" 2>/dev/null)" || die "Could not list models on controller '$WORKSHOP_JUJU_CONTROLLER'. Check controller connectivity and permissions."
if ! printf '%s\n' "$MODEL_LIST" | awk 'NR > 1 { print $1 }' | grep -Fxq "$JUJU_MODEL"; then
  log "Creating Juju model ${JUJU_MODEL} on ${JUJU_CLOUD}"
  juju add-model --controller="$WORKSHOP_JUJU_CONTROLLER" --no-switch "$JUJU_MODEL" "$JUJU_CLOUD"
fi
JUJU_MODEL_REF="${WORKSHOP_JUJU_CONTROLLER}:${JUJU_MODEL}"
# Every Juju operation below targets this model explicitly. This avoids
# changing the user's saved current model or controller.

kubectl config current-context >/dev/null 2>&1 || die "kubectl has no current context. Run 'sudo concierge prepare -p k8s' and verify your kubeconfig."
kubectl get namespace "$JUJU_MODEL" >/dev/null 2>&1 || die "Juju model namespace '$JUJU_MODEL' is not visible to kubectl. Check that kubectl uses the Concierge Kubernetes context."

log "Checking for a default Kubernetes StorageClass"
DEFAULT_SC_COUNT="$(kubectl get storageclass -o json | jq '[.items[] | select((.metadata.annotations["storageclass.kubernetes.io/is-default-class"] == "true") or (.metadata.annotations["storageclass.beta.kubernetes.io/is-default-class"] == "true"))] | length')"
[[ "$DEFAULT_SC_COUNT" -gt 0 ]] || die "No default StorageClass is configured. NiFi, Ollama, and Qdrant require persistent volumes. Configure a default dynamic StorageClass and rerun 'just setup'."

log "Deploying the Charmed NiFi application"
if ! juju status -m "$JUJU_MODEL_REF" --format=json | jq -e --arg app "$NIFI_APP" '.applications[$app] != null' >/dev/null; then
  juju deploy -m "$JUJU_MODEL_REF" "$NIFI_APP" --channel="$NIFI_CHANNEL"
fi

SECRET_FILE="${STATE_DIR}/nifi-secret-id"
SECRET_ID=""
if [[ -f "$SECRET_FILE" ]]; then
  SECRET_ID="$(cat "$SECRET_FILE")"
  if ! juju show-secret -m "$JUJU_MODEL_REF" "$SECRET_ID" >/dev/null 2>&1; then
    SECRET_ID=""
  fi
fi
if [[ -z "$SECRET_ID" ]]; then
  require_command openssl
  SECRET_VALUE="$(openssl rand -hex 32)"
  ADD_OUTPUT="$(juju add-secret -m "$JUJU_MODEL_REF" "nifi-self-host-llm-sensitive-key" "sensitive-props-key=${SECRET_VALUE}")"
  unset SECRET_VALUE
  SECRET_ID="$(printf '%s\n' "$ADD_OUTPUT" | grep -oE 'secret:[[:alnum:]-]+' | head -n1 || true)"
  [[ -n "$SECRET_ID" ]] || die "Could not parse the Juju secret ID from 'juju add-secret' output: $ADD_OUTPUT"
  printf '%s\n' "$SECRET_ID" > "$SECRET_FILE"
  chmod 600 "$SECRET_FILE"
fi
juju grant-secret -m "$JUJU_MODEL_REF" "$SECRET_ID" "$NIFI_APP"
juju config -m "$JUJU_MODEL_REF" "$NIFI_APP" sensitive-props-key="$SECRET_ID"

log "Deploying Ollama, Qdrant, and the RAG API into the Juju model namespace"
export OLLAMA_IMAGE QDRANT_IMAGE PYTHON_IMAGE LLM_MODEL EMBEDDING_MODEL RAG_TOP_K
# The manifest uses environment substitution to make image/model choices easy to override.
envsubst < "${ROOT_DIR}/manifests/workloads.yaml" | kubectl -n "$JUJU_MODEL" apply -f -
kubectl create configmap rag-api-source \
  --from-file=main.py="${ROOT_DIR}/api/main.py" \
  --from-file=requirements.txt="${ROOT_DIR}/api/requirements.txt" \
  --dry-run=client -o yaml | kubectl -n "$JUJU_MODEL" apply -f -
kubectl -n "$JUJU_MODEL" rollout restart deployment/rag-api >/dev/null || true

log "Waiting for Ollama and Qdrant pods"
kubectl -n "$JUJU_MODEL" rollout status deployment/ollama --timeout=15m
kubectl -n "$JUJU_MODEL" rollout status deployment/qdrant --timeout=10m
kubectl -n "$JUJU_MODEL" rollout status deployment/rag-api --timeout=15m

log "Pulling models into Ollama (model downloads may take several minutes)"
kubectl -n "$JUJU_MODEL" exec deployment/ollama -- ollama pull "$LLM_MODEL"
kubectl -n "$JUJU_MODEL" exec deployment/ollama -- ollama pull "$EMBEDDING_MODEL"

log "Waiting for Charmed NiFi to become ready"
for attempt in $(seq 1 180); do
  if juju status -m "$JUJU_MODEL_REF" --format=json | jq -e --arg app "$NIFI_APP" '
      .applications[$app].units // {} | length > 0 and all(.[]; ."workload-status".current == "active")
    ' >/dev/null 2>&1; then
    break
  fi
  if [[ "$attempt" -eq 180 ]]; then
    juju status -m "$JUJU_MODEL_REF"
    kubectl -n "$JUJU_MODEL" get pods,pvc
    die "NiFi did not become active within 30 minutes. Inspect Juju status and PVCs before retrying."
  fi
  sleep 10
done

log "Starting localhost-only port-forwards"
"${ROOT_DIR}/scripts/start_port_forwards.sh"

log "Waiting for NiFi REST API"
for attempt in $(seq 1 90); do
  if curl -fsS "http://127.0.0.1:${NIFI_LOCAL_PORT}/nifi-api/flow/about" >/dev/null 2>&1; then
    break
  fi
  [[ "$attempt" -lt 90 ]] || die "NiFi REST API did not become available at http://127.0.0.1:${NIFI_LOCAL_PORT}. Check the port-forward log in .workshop/."
  sleep 5
done

log "Waiting for the RAG API to report healthy dependencies"
for attempt in $(seq 1 60); do
  if curl -fsS "http://127.0.0.1:${RAG_LOCAL_PORT}/health" | jq -e '.status == "ok"' >/dev/null 2>&1; then
    break
  fi
  [[ "$attempt" -lt 60 ]] || die "RAG API is not healthy. Inspect 'kubectl logs -n ${JUJU_MODEL} deploy/rag-api' and Ollama/Qdrant pod status."
  sleep 5
done

log "Creating the NiFi chunking and ingestion flow"
"${ROOT_DIR}/scripts/configure_nifi_flow.sh"

log "Copying starter documents into NiFi's watched directory"
"${ROOT_DIR}/scripts/ingest_docs.sh"

log "Waiting for NiFi to finish indexing the starter chunks"
previous_points=-1
stable_intervals=0
for attempt in $(seq 1 180); do
  STATS="$(curl -fsS "http://127.0.0.1:${RAG_LOCAL_PORT}/stats" 2>/dev/null || true)"
  POINTS="$(jq -r '.points_count // 0' <<<"$STATS" 2>/dev/null || printf '0')"
  FLOW_STATUS="$(curl -fsS "http://127.0.0.1:${NIFI_LOCAL_PORT}/nifi-api/flow/process-groups/root/status?recursive=true" 2>/dev/null || true)"
  QUEUED="$(jq -r '.processGroupStatus.aggregateSnapshot.flowFilesQueued // -1' <<<"$FLOW_STATUS" 2>/dev/null || printf '%s' '-1')"
  ACTIVE="$(jq -r '.processGroupStatus.aggregateSnapshot.activeThreadCount // -1' <<<"$FLOW_STATUS" 2>/dev/null || printf '%s' '-1')"

  if [[ "$POINTS" =~ ^[0-9]+$ && "$QUEUED" =~ ^[0-9]+$ && "$ACTIVE" =~ ^[0-9]+$ ]] \
      && (( POINTS > 0 && QUEUED == 0 && ACTIVE == 0 )); then
    if (( POINTS == previous_points )); then
      ((stable_intervals += 1))
    else
      stable_intervals=0
    fi
    # Require 20 seconds of an idle NiFi flow with an unchanged index. This
    # avoids declaring success after only the first document has been read.
    if (( stable_intervals >= 4 )); then
      break
    fi
    previous_points="$POINTS"
  else
    stable_intervals=0
    previous_points="$POINTS"
  fi

  [[ "$attempt" -lt 180 ]] || die "NiFi did not finish indexing within 15 minutes. Inspect the GetFile/SplitText/InvokeHTTP queues in the NiFi UI, and run 'kubectl logs -n ${JUJU_MODEL} deploy/rag-api'."
  sleep 5
done

log "Workshop environment is ready"

cat <<EOF

NiFi UI:       http://localhost:${NIFI_LOCAL_PORT}/nifi/
Ollama API:    http://localhost:11434/api/tags
RAG API:       http://localhost:${RAG_LOCAL_PORT}/health
RAG statistics: http://localhost:${RAG_LOCAL_PORT}/stats

Next steps:
1. Open sample-project/ in VS Code.
2. Configure Continue using 'just configure-continue',
   or merge the manifest into your existing configuration.
3. Follow README.md to complete the workshop.

The optional sample-project tests can be run separately
using 'just test-sample'.
EOF