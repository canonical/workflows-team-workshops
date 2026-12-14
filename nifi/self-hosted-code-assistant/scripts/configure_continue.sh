#!/usr/bin/env bash
set -euo pipefail
# shellcheck source=common.sh
source "$(dirname "$0")/common.sh"

CONTINUE_DIR="${CONTINUE_CONFIG_DIR:-${HOME}/.continue}"
TARGET="${CONTINUE_DIR}/config.yaml"
SOURCE="${ROOT_DIR}/manifests/continue_config.yaml"

[[ -f "$SOURCE" ]] || die "Continue manifest not found: ${SOURCE}"
mkdir -p "$CONTINUE_DIR"
if [[ -e "$TARGET" || -e "${CONTINUE_DIR}/config.json" ]]; then
  die "${TARGET} already exists. To avoid replacing your personal Continue configuration (YAML takes precedence over JSON), merge ${SOURCE} into it manually. Add the Local Qwen Coder model, @Current File, @Code, and the Private Technical Docs HTTP provider."
fi
sed "s#http://localhost:8000/context#http://localhost:${RAG_LOCAL_PORT}/context#" "$SOURCE" > "$TARGET"
chmod 600 "$TARGET"
log "Installed workshop Continue config at ${TARGET}"
if command -v code >/dev/null 2>&1; then
  log "Installing/updating the Continue VS Code extension"
  code --install-extension Continue.continue >/dev/null || log "Could not install the extension automatically; install Continue from the VS Code Marketplace."
else
  log "Install the Continue extension from the VS Code Marketplace, then reload VS Code."
fi
log "Reload VS Code, then select 'Local Qwen Coder' in Continue."
