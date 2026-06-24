#!/usr/bin/env bash
# shadowlink-status.sh
#
# Authoritative status of the forward shadow link on the SECONDARY (shadow)
# cluster, via the Cloud BYOC dataplane REST API. Prints:
#   - link state + task states          (GET /v1/shadow-links/{name})
#   - per shadow-topic state + lag       (GET /v1/shadow-links/{name}/topic)
#
# IMPORTANT lesson baked in here: a link can report STATE_ACTIVE with all tasks
# "finished successfully" while shadowing ZERO topics (it only synced metadata /
# consumer-group offsets / ACLs). Real DATA replication is proven ONLY by the
# /topic endpoint showing shadow topics whose shadow high_watermark tracks the
# source_high_watermark (lag -> 0). An empty shadow_topics array == nothing is
# being replicated, no matter what the link state says.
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

log "shadow link: $SL_NAME"
link="$(dataplane_get "$KCTX_S" "$DEST_API" "$TOKEN" "v1/shadow-links/${SL_NAME}" 2>/dev/null)"
printf '%s' "$link" | jq -r '
  if .shadow_link then
    "state: \(.shadow_link.state)\ntasks:\n" +
    ([.shadow_link.tasks_status[]? | "  - \(.name) [broker \(.broker_id)]: \(.state) (\(.reason))"] | join("\n"))
  else "  (no shadow_link in response): \(.)" end'

echo
topics="$(shadowlink_topic_status "$KCTX_S" "$DEST_API" "$TOKEN" "$SL_NAME")"
n="$(printf '%s' "$topics" | jq -r '.shadow_topics | length' 2>/dev/null || echo 0)"
if [[ ! "$n" =~ ^[0-9]+$ ]] || [[ "$n" -eq 0 ]]; then
  warn "shadow_topics: NONE -- this link is NOT replicating any topic data"
  warn "(metadata/offset/ACL sync can still be 'active'; that is not data replication)"
  exit 0
fi
log "shadow topics: $n"
printf '%s' "$topics" | jq -r '
  .shadow_topics[] |
  "topic \(.topic_name)  state=\(.state)  total_lag=\(.total_lag)  partitions=\(.total_partitions)",
  ( .partitions[]? |
    "    p\(.partition_id): src_hwm=\(.source_high_watermark) src_lso=\(.source_last_stable_offset) shadow_hwm=\(.high_watermark)" )'
