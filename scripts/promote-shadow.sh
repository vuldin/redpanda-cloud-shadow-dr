#!/usr/bin/env bash
# promote-shadow.sh
#
# Drains the forward ShadowLink on the SHADOW (secondary) cluster, then issues
# the FailOver RPC to convert the shadow topics to writable and stop
# replication. Echoes the RPO (SL lag in messages at the moment of sever) on
# stdout so the caller can record it.
#
# Uses the dataplane ShadowLinkService (private API) via an in-EKS curl pod.
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"
# shellcheck source=lib-byoc-admin.sh
source "$SCRIPT_DIR/lib-byoc-admin.sh"
need curl; need jq; need kubectl

SL_NAME="${SHADOW_LINK_NAME:-operational-to-dr}"
KCTX_S="$(kctx_for_role secondary)"
DEST_API="$(tf_output "$(tf_dir_for_role secondary)" byoc_dataplane_api_url)"
[[ -n "$DEST_API" ]] || die "secondary byoc_dataplane_api_url empty"

TOKEN="$(mint_cloud_token)"

log "draining ShadowLink $SL_NAME on shadow cluster before sever"
RPO="$(drain_shadowlink "$KCTX_S" "$DEST_API" "$TOKEN" "$SL_NAME")"
log "drain complete, RPO=$RPO messages"

log "issuing FailOver (promote all shadow topics) via dataplane REST API"
# Cloud BYOC dataplane: POST /v1/shadow-links/{name}/failover. The
# shadow_topic_name field must be ABSENT to fail over the ENTIRE link; sending
# it empty ("") asks to fail over a topic literally named "" -> matches nothing
# (HTTP 200 but failed_over_topics:[]). So the body is an empty object.
resp="$(dataplane_rpc "$KCTX_S" "$DEST_API" "$TOKEN" \
  "v1/shadow-links/${SL_NAME}/failover" \
  "{}")"
log "FailOver response: $(printf '%s' "$resp" | head -c 300)"

# Surface RPO as the script's stdout (callers capture it).
printf 'RPO_MESSAGES=%s\n' "$RPO"
