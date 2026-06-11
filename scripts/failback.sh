#!/usr/bin/env bash
# failback.sh  (restore-to-original; manual round trip)
#
# Run after failover.sh, once the ORIGINAL primary is healthy again, to return
# to the original topology + state. Shadowing has no automated fail-back, so we
# rebuild a REVERSE link (secondary -> primary), drain it, fail over back to the
# primary, then re-establish the FORWARD link (primary -> secondary).
#
# Preconditions (left by failover.sh): the SECONDARY is the current writable
# cluster and is UNFENCED + serving clients; the ORIGINAL primary is FENCED from
# clients (controlled) and idle. The original primary still holds STALE data
# (its pre-failover copy); the secondary holds the current source of truth.
#
# Built on the VALIDATED primitives (NOT the old gRPC dataplane RPCs):
#   - SL create  : control plane via configure-shadowlink.sh (direction-generic)
#   - SL failover: dataplane REST  POST /v1/shadow-links/{name}/failover  (empty body)
#   - SL delete  : control plane   DELETE /v1/shadow-links/{id}
#   - lag/drain  : dataplane REST  GET /v1/shadow-links/{name}/topic (real lag)
#
# KEY correctness point: a shadow link will NOT shadow a topic that already
# exists as a regular topic on the destination (name collision -> 0 data). So we
# DELETE the destination topic before each link:
#   - delete the original primary's stale `dr-test` before the REVERSE link
#   - delete the secondary's `dr-test` before re-establishing the FORWARD link
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"
# shellcheck source=lib-byoc-admin.sh
source "$SCRIPT_DIR/lib-byoc-admin.sh"
need jq; need kubectl; need curl

SL_NAME="${SHADOW_LINK_NAME:-operational-to-dr}"
REVERSE_SL_NAME="${REVERSE_SHADOW_LINK_NAME:-operational-dr-to-operational}"
TOPIC="${TEST_TOPIC:-dr-test}"
WINDOW_FILE="${WINDOW_FILE:-$PROJECT_DIR/.test-windows.json}"

KCTX_P="$(kctx_for_role primary)"
KCTX_S="$(kctx_for_role secondary)"
PRIMARY_API="$(tf_output "$(tf_dir_for_role primary)" byoc_dataplane_api_url)"
PRIMARY_SEED="$(tf_output_json "$(tf_dir_for_role primary)" byoc_seed_brokers | jq -r '.[0]')"
SECONDARY_SEED="$(tf_output_json "$(tf_dir_for_role secondary)" byoc_seed_brokers | jq -r '.[0]')"
TOKEN="$(mint_cloud_token)"

# del_topic <runner_kctx> <target_seed> <creds_kctx> <topic>
# Deletes <topic> on the cluster reachable at <target_seed>, running rpk from a
# pod in <runner_kctx>'s EKS, authenticating with <creds_kctx>'s ADMIN creds.
# (The runner EKS may differ from the topic's own region when that region's EKS
# is fenced from its brokers -- e.g. delete the primary topic from the secondary
# EKS over peering while the primary EKS is client-fenced.)
del_topic() {
  local runner="$1" seed="$2" creds_kctx="$3" topic="$4" au ap
  au="$(kubectl --context "$creds_kctx" -n clients get secret byoc-admin-credentials -o jsonpath='{.data.username}' | base64 -d)"
  ap="$(kubectl --context "$creds_kctx" -n clients get secret byoc-admin-credentials -o jsonpath='{.data.password}' | base64 -d)"
  log "  deleting topic '$topic' at $seed (runner=$runner, admin=$au)"
  kubectl --context "$runner" -n clients run "rpk-del-$RANDOM" \
    --rm -i --restart=Never --image=redpandadata/redpanda:v25.3.1 --quiet \
    --command -- rpk topic delete "$topic" \
      -X brokers="$seed" -X tls.enabled=true -X user="$au" -X pass="$ap" -X sasl.mechanism=SCRAM-SHA-256 \
    2>&1 | grep -viE '^$' | tail -3 || true
}

# wait_shadow_topic <kctx> <api> <sl> -- block until the link shows >=1 shadow topic.
wait_shadow_topic() {
  local kctx="$1" api="$2" sl="$3" i n
  for i in $(seq 1 "${SHADOW_TOPIC_WAIT_TICKS:-12}"); do
    n="$(shadowlink_topic_status "$kctx" "$api" "$TOKEN" "$sl" | jq -r '.shadow_topics | length' 2>/dev/null || echo 0)"
    [[ "$n" =~ ^[0-9]+$ && "$n" -gt 0 ]] && { log "  reverse SL has $n shadow topic(s)"; return 0; }
    log "  waiting for reverse SL to create the shadow topic... ($((i*15))s)"
    sleep 15
  done
  die "reverse SL never created a shadow topic (did the dest still have a stale '$TOPIC'?)"
}

# rest_failover <kctx> <api> <sl> -- promote ALL topics (empty body) via REST.
rest_failover() {
  dataplane_rpc "$1" "$2" "$TOKEN" "v1/shadow-links/$3/failover" "{}"
}

# delete_sl_by_name <name> -- control-plane force-delete.
delete_sl_by_name() {
  local id
  id="$(curl -sS -H "Authorization: Bearer $TOKEN" https://api.redpanda.com/v1/shadow-links \
        | jq -r ".shadow_links[]? | select(.name==\"$1\") | .id")"
  [[ -n "$id" ]] || { log "  SL '$1' already gone"; return 0; }
  curl -sS -X DELETE -H "Authorization: Bearer $TOKEN" "https://api.redpanda.com/v1/shadow-links/$id" -w ' (HTTP %{http_code})\n' >/dev/null
  log "  deleted SL '$1' (id=$id)"
}

t0=$(date +%s)
log "=== FAILBACK start (reverse SL=$REVERSE_SL_NAME) ==="
kubectl --context "$KCTX_P" get nodes >/dev/null
kubectl --context "$KCTX_S" get nodes >/dev/null

log "[1/9] delete existing FORWARD SL '$SL_NAME' (prevent a bidirectional replication loop)"
delete_sl_by_name "$SL_NAME"
for i in $(seq 1 20); do
  s="$(curl -sS -H "Authorization: Bearer $TOKEN" https://api.redpanda.com/v1/shadow-links \
       | jq -r ".shadow_links[]? | select(.name==\"$SL_NAME\") | .state")"
  [[ -z "$s" ]] && break
  sleep 2
done

log "[1b/9] FENCE the secondary from CLIENTS FIRST -- before building + draining the reverse SL."
log "       Fix for a measured 711-record loss: if the producer keeps writing to the secondary"
log "       while the reverse SL drains, a buffered producer flush can ack on the secondary"
log "       AFTER the drain snapshot, never replicate to the primary, and be discarded when the"
log "       secondary re-syncs as the primary's shadow. Fencing the producer's path FIRST keeps"
log "       the secondary HWM stable before the drain (the SL's broker-to-broker replication is"
log "       NOT affected by the client-side NACL fence). Producer records made during the"
log "       fence->promote window error on both clusters and are re-sent (rewind to last_acked+1)"
log "       once the primary is promoted -> no loss."
"$SCRIPT_DIR/fence.sh" shadow --mode controlled
"$SCRIPT_DIR/confirm-not-writable.sh" shadow
t_fenced=$(date +%s)

log "[2/9] delete stale '$TOPIC' on the ORIGINAL PRIMARY (so the reverse SL can shadow it)"
# By failback time the original primary has RECOVERED and been unfenced, so reach
# its brokers from its OWN EKS in-VPC. (Running this from the secondary EKS fails:
# the secondary EKS has no cross-region route to the primary brokers - that was
# the cause of the reverse link creating 0 shadow topics and the failback hang.)
# Admin creds from the primary secret.
del_topic "$KCTX_P" "$PRIMARY_SEED" "$KCTX_P" "$TOPIC"

log "[3/9] create REVERSE SL (source=secondary, shadow=primary) via control plane"
SOURCE_ROLE=secondary DEST_ROLE=primary SHADOW_LINK_NAME="$REVERSE_SL_NAME" \
  bash "$SCRIPT_DIR/configure-shadowlink.sh"

log "[4/9] wait for the reverse SL shadow topic (the secondary was already client-fenced in [1b])"
wait_shadow_topic "$KCTX_P" "$PRIMARY_API" "$REVERSE_SL_NAME"

log "[5/9] drain reverse SL to lag 0 (captures the tail now that writes are fenced)"
RPO_BACK="$(drain_shadowlink "$KCTX_P" "$PRIMARY_API" "$TOKEN" "$REVERSE_SL_NAME")"
log "  reverse-SL RPO at sever = $RPO_BACK messages"
t_drained=$(date +%s)

log "[6/9] FailOver reverse SL on the original primary (promote primary writable)"
resp="$(rest_failover "$KCTX_P" "$PRIMARY_API" "$REVERSE_SL_NAME")"
log "  FailOver response: $(printf '%s' "$resp" | head -c 300)"
t_promoted=$(date +%s)

log "[7/9] UNFENCE original primary + the secondary-now-shadow (clients fail back to"
log "      the primary; dual-read consumers also need the shadow reachable)"
"$SCRIPT_DIR/unfence.sh" primary
"$SCRIPT_DIR/unfence.sh" shadow

log "[8/9] delete reverse SL + delete stale '$TOPIC' on the secondary (for the forward SL)"
delete_sl_by_name "$REVERSE_SL_NAME"
# Secondary is now fenced from clients; delete its (failed-over) dr-test in-region.
del_topic "$KCTX_S" "$SECONDARY_SEED" "$KCTX_S" "$TOPIC"

log "[9/9] re-establish FORWARD SL (primary -> secondary)"
SOURCE_ROLE=primary DEST_ROLE=secondary SHADOW_LINK_NAME="$SL_NAME" \
  bash "$SCRIPT_DIR/configure-shadowlink.sh"

t_done=$(date +%s)
[[ -f "$WINDOW_FILE" ]] || echo '{}' > "$WINDOW_FILE"
tmp=$(mktemp)
jq --arg rpo "${RPO_BACK:-unknown}" --arg s "$t0" --arg dr "$t_drained" \
   --arg fe "$t_fenced" --arg pr "$t_promoted" --arg d "$t_done" \
   '.failback = {start:($s|tonumber), drained:($dr|tonumber), fenced:($fe|tonumber),
                 promoted:($pr|tonumber), done:($d|tonumber),
                 fence_to_promote_s:(($pr|tonumber)-($fe|tonumber)),
                 duration_s:(($d|tonumber)-($s|tonumber)),
                 rpo_messages_at_sever:$rpo}' \
   "$WINDOW_FILE" > "$tmp" && mv "$tmp" "$WINDOW_FILE"

log "=== FAILBACK complete. primary writable+reachable, secondary fenced as shadow,"
log "    forward SL re-established. Round-trip RPO(back)=${RPO_BACK:-unknown}. ==="
log "Run score-failover.sh / topic-truth.sh to score end-to-end (failover + failback) continuity."
log "(the scenario scripts run final_reconcile automatically.)"
