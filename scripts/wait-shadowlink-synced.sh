#!/usr/bin/env bash
# wait-shadowlink-synced.sh
#
# Polls the Cloud control plane for the ShadowLink status until it
# reaches STATE_READY (or fails / times out).

set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"

need curl
need jq
require_env REDPANDA_CLIENT_ID REDPANDA_CLIENT_SECRET

SL_NAME="${SHADOW_LINK_NAME:-operational-to-dr}"
MAX_WAIT_SEC="${MAX_WAIT_SEC:-900}"
INTERVAL_SEC="${INTERVAL_SEC:-10}"

TOKEN=$(curl -sS -X POST "https://auth.prd.cloud.redpanda.com/oauth/token" \
  -H "Content-Type: application/json" \
  --data "{\"client_id\":\"${REDPANDA_CLIENT_ID}\",\"client_secret\":\"${REDPANDA_CLIENT_SECRET}\",\"audience\":\"cloudv2-production.redpanda.cloud\",\"grant_type\":\"client_credentials\"}" \
  | jq -r .access_token)

deadline=$(( $(date +%s) + MAX_WAIT_SEC ))
while (( $(date +%s) < deadline )); do
  sl=$(curl -sS -H "Authorization: Bearer $TOKEN" "https://api.redpanda.com/v1/shadow-links" \
    | jq -r ".shadow_links[]? | select(.name == \"$SL_NAME\")")
  if [[ -z "$sl" ]]; then
    log "  SL $SL_NAME not yet visible"
  else
    state=$(echo "$sl" | jq -r '.state')
    id=$(echo "$sl" | jq -r '.id')
    log "  id=$id state=$state"
    case "$state" in
      STATE_ACTIVE|STATE_READY|STATE_PAUSED) log "SL is in a healthy state ($state)"; exit 0 ;;
      STATE_CREATION_FAILED|STATE_FAILED) die "SL is in failure state: $state" ;;
    esac
  fi
  sleep "$INTERVAL_SEC"
done
die "timed out after ${MAX_WAIT_SEC}s waiting for SL ready state"
