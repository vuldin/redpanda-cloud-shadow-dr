#!/usr/bin/env bash
# reset-to-steady-state.sh
#
# Returns the environment to a clean DR steady state, from ANY state
# (mid-failover, split-brain, half-failback, etc.):
#   - primary = ACTIVE (fresh empty `dr-test`, writable, reachable)
#   - secondary = READ-ONLY shadow (forward SL primary->secondary, replicating)
#   - NO network fence anywhere (the read-only shadow is the only
#     producer control; consumers must reach both clusters)
#   - all client deployments scaled to 0
#
# Idempotent and destructive to the TEST topic (recreates `dr-test` fresh on
# both sides). Safe for the harness (test data only).
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"
# shellcheck source=lib-byoc-admin.sh
source "$SCRIPT_DIR/lib-byoc-admin.sh"
need aws; need jq; need kubectl; need curl

TOPIC="${TEST_TOPIC:-dr-test}"
KCTX_P="$(kctx_for_role primary)"
KCTX_S="$(kctx_for_role secondary)"
PSEED="$(tf_output_json "$(tf_dir_for_role primary)" byoc_seed_brokers | jq -r '.[0]')"
SSEED="$(tf_output_json "$(tf_dir_for_role secondary)" byoc_seed_brokers | jq -r '.[0]')"
TOKEN="$(mint_cloud_token)"

del_topic() { # <runner_kctx> <seed> <creds_kctx>
  local runner="$1" seed="$2" ck="$3" au ap
  au="$(kubectl --context "$ck" -n clients get secret byoc-admin-credentials -o jsonpath='{.data.username}' | base64 -d)"
  ap="$(kubectl --context "$ck" -n clients get secret byoc-admin-credentials -o jsonpath='{.data.password}' | base64 -d)"
  kubectl --context "$runner" -n clients run "rpk-del-$RANDOM" --rm -i --restart=Never \
    --image=redpandadata/redpanda:v25.3.1 --quiet --command -- \
    rpk topic delete "$TOPIC" -X brokers="$seed" -X tls.enabled=true \
      -X user="$au" -X pass="$ap" -X sasl.mechanism=SCRAM-SHA-256 2>&1 | tail -1 || true
}

log "[1/6] scale all client deployments to 0"
kubectl --context "$KCTX_P" -n clients scale deploy --all --replicas=0 >/dev/null 2>&1 || true

log "[2/6] delete ALL shadow links (forward/reverse/failed)"
for id in $(curl -sS -H "Authorization: Bearer $TOKEN" https://api.redpanda.com/v1/shadow-links | jq -r '.shadow_links[]?.id'); do
  curl -sS -X DELETE -H "Authorization: Bearer $TOKEN" "https://api.redpanda.com/v1/shadow-links/$id" >/dev/null 2>&1 || true
  log "  deleted SL $id"
done
for i in $(seq 1 30); do
  [[ -z "$(curl -sS -H "Authorization: Bearer $TOKEN" https://api.redpanda.com/v1/shadow-links | jq -r '.shadow_links[]?.id')" ]] && break
  sleep 2
done

log "[3/6] remove ALL network fences (none at steady state in this approach)"
"$SCRIPT_DIR/unfence.sh" primary 2>/dev/null || true
"$SCRIPT_DIR/unfence.sh" shadow  2>/dev/null || true

log "[4/6] delete '$TOPIC' on BOTH clusters (fresh start)"
del_topic "$KCTX_P" "$PSEED" "$KCTX_P"
del_topic "$KCTX_S" "$SSEED" "$KCTX_S"

log "[5/6] recreate '$TOPIC' on the PRIMARY (active)"
bash "$SCRIPT_DIR/create-topic.sh" >/dev/null
log "  created on primary"

log "[6/6] establish forward SL (primary -> secondary shadow) + wait for the shadow topic"
SOURCE_ROLE=primary DEST_ROLE=secondary bash "$SCRIPT_DIR/configure-shadowlink.sh" >/dev/null
SECONDARY_API="$(tf_output "$(tf_dir_for_role secondary)" byoc_dataplane_api_url)"
for i in $(seq 1 16); do
  n="$(shadowlink_topic_status "$KCTX_S" "$SECONDARY_API" "$TOKEN" "${SHADOW_LINK_NAME:-operational-to-dr}" | jq -r '.shadow_topics | length' 2>/dev/null || echo 0)"
  [[ "$n" =~ ^[0-9]+$ && "$n" -gt 0 ]] && { log "  shadow topic present (n=$n)"; break; }
  sleep 15
done

log "=== STEADY STATE: primary=active, secondary=read-only shadow, no fence, clients=0 ==="
