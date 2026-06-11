#!/usr/bin/env bash
# Shared helpers sourced by every script in scripts/.
#
# Provides:
#   - log / warn / die / need / require_env
#   - tf_output            : read a single terraform output from one env dir
#   - tf_output_sensitive  : same, but reads -raw + skips quoting
#   - tf_output_json       : read a terraform output as JSON (lists)
#   - kctx_primary / kctx_secondary : kubectl context aliases

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"

# Auto-source .env (gitignored) if present. Caller-provided env
# overrides must WIN over the file's defaults: e.g. failback.sh passes
# SHADOW_LINK_NAME=<reverse> to configure-shadowlink.sh, but .env
# exports the forward SHADOW_LINK_NAME and would otherwise clobber it (the
# bug that made failback build the reverse link under the forward name). Save
# the caller's values before sourcing and restore them after.
if [[ -f "$PROJECT_DIR/.env" ]]; then
  __caller_sln="${SHADOW_LINK_NAME:-}"
  __caller_src="${SOURCE_ROLE:-}"
  __caller_dst="${DEST_ROLE:-}"
  # shellcheck disable=SC1091
  source "$PROJECT_DIR/.env"
  [[ -n "$__caller_sln" ]] && export SHADOW_LINK_NAME="$__caller_sln"
  [[ -n "$__caller_src" ]] && export SOURCE_ROLE="$__caller_src"
  [[ -n "$__caller_dst" ]] && export DEST_ROLE="$__caller_dst"
  unset __caller_sln __caller_src __caller_dst
fi

# Region defaults match terraform/envs/{primary,secondary}/terraform.tfvars.
: "${PRIMARY_REGION:=us-east-1}"
: "${SECONDARY_REGION:=us-west-2}"
: "${KCTX_PRIMARY:=cloud-shadow-dr-primary}"
: "${KCTX_SECONDARY:=cloud-shadow-dr-secondary}"
: "${TF_PRIMARY_DIR:=$PROJECT_DIR/terraform/envs/primary}"
: "${TF_SECONDARY_DIR:=$PROJECT_DIR/terraform/envs/secondary}"

export PRIMARY_REGION SECONDARY_REGION KCTX_PRIMARY KCTX_SECONDARY TF_PRIMARY_DIR TF_SECONDARY_DIR

log()  { printf '\033[1;34m[%s]\033[0m %s\n' "$(basename "${BASH_SOURCE[1]:-$0}")" "$*" >&2; }
warn() { printf '\033[1;33m[%s WARN]\033[0m %s\n' "$(basename "${BASH_SOURCE[1]:-$0}")" "$*" >&2; }
die()  { printf '\033[1;31m[%s ERROR]\033[0m %s\n' "$(basename "${BASH_SOURCE[1]:-$0}")" "$*" >&2; exit 1; }

need() {
  command -v "$1" >/dev/null 2>&1 || die "required tool '$1' not found on PATH"
}

require_env() {
  for v in "$@"; do
    [[ -n "${!v:-}" ]] || die "required env var '$v' not set"
  done
}

tf_output() {
  local dir="$1" name="$2"
  terraform -chdir="$dir" output -raw "$name" 2>/dev/null
}

tf_output_json() {
  local dir="$1" name="$2"
  terraform -chdir="$dir" output -json "$name" 2>/dev/null
}

wait_deploy() {
  local ns=$1 name=$2 timeout=${3:-300s}
  kubectl -n "$ns" wait --for=condition=Available "deployment/$name" --timeout="$timeout"
}

# Get the BYOC region's kubectl context alias.
kctx_for_role() {
  case "$1" in
    primary)   echo "$KCTX_PRIMARY" ;;
    secondary) echo "$KCTX_SECONDARY" ;;
    *)         die "unknown role '$1' (want primary | secondary)" ;;
  esac
}

tf_dir_for_role() {
  case "$1" in
    primary)   echo "$TF_PRIMARY_DIR" ;;
    secondary) echo "$TF_SECONDARY_DIR" ;;
    *)         die "unknown role '$1' (want primary | secondary)" ;;
  esac
}

region_for_role() {
  case "$1" in
    primary)   echo "$PRIMARY_REGION" ;;
    secondary) echo "$SECONDARY_REGION" ;;
    *)         die "unknown role '$1' (want primary | secondary)" ;;
  esac
}
