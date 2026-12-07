# shellcheck shell=bash
# Shared helpers for infra scripts. Sourced, not run.
set -euo pipefail
INFRA_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
if [[ ! -f "$INFRA_DIR/config.env" ]]; then
  echo "Missing infra/config.env. Copy infra/config.env.example and edit it." >&2
  exit 1
fi
# shellcheck source=/dev/null
source "$INFRA_DIR/config.env"
if [[ "${STORAGE_ACCOUNT:-CHANGE_ME}" == "CHANGE_ME" ]]; then
  echo "Set STORAGE_ACCOUNT in infra/config.env first." >&2
  exit 1
fi
run() { echo "+ $*"; "$@"; }
