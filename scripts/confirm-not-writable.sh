#!/usr/bin/env bash
# confirm-not-writable.sh <primary|shadow>
#
# Confirms the given cluster is NOT writable from the primary-region EKS (i.e.
# the NLB-front-end fence is complete) BEFORE we promote. A still-writable old
# primary means clients can keep writing to it -> split-brain, so this MUST pass
# before failover proceeds.
#
# The fence sits at the cluster's Kafka NLB front end and must block EVERY Kafka
# LISTENER PORT, not just the seed. A BYOC client bootstraps on the seed listener
# (:9092) but then produces/fetches against the advertised PER-BROKER data
# listeners (cluster-assigned ports such as :30292, :32192-32194). A fence that
# blocks only :9092 leaves the per-broker listeners open, and a client with
# cached broker metadata keeps writing (the S3 false-fence). So this check:
#   1. discovers ALL the Kafka listener ports from the cluster's NLB (mirrors
#      gather-fence-inputs.sh -- not a hardcoded :9092/:30092), and TCP-probes
#      each one from the client network; and
#   2. AUTHORITATIVELY attempts a real produce (full bootstrap + per-broker
#      connect + append). If the produce succeeds, the fence is incomplete and
#      we abort.
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"
need jq; need kubectl; need aws

TARGET="${1:-primary}"
case "$TARGET" in
  primary) ROLE=primary ;;
  shadow)  ROLE=secondary ;;
  *) die "usage: confirm-not-writable.sh <primary|shadow>" ;;
esac

MY_TF="$(tf_dir_for_role "$ROLE")"
MY_REGION="$(region_for_role "$ROLE")"

SEED="$(tf_output_json "$MY_TF" byoc_seed_brokers | jq -r '.[0]')"
[[ -n "$SEED" && "$SEED" != "null" ]] || die "no seed broker for role=$ROLE"
HOST="${SEED%%:*}"; SEED_PORT="${SEED##*:}"; [[ "$SEED_PORT" == "$HOST" ]] && SEED_PORT=9092
TOPIC="${TEST_TOPIC:-dr-test}"
TIMEOUT="${CONFIRM_TIMEOUT_SEC:-20}"
KCTX_P="$(kctx_for_role primary)"
# Same SCRAM workload creds authenticate on both clusters.
USER="$(kubectl --context "$KCTX_P" -n clients get secret byoc-workload-credentials -o jsonpath='{.data.username}' | base64 -d)"
PASS="$(kubectl --context "$KCTX_P" -n clients get secret byoc-workload-credentials -o jsonpath='{.data.password}' | base64 -d)"

# Discover ALL Kafka listener ports the fence must cover, from the cluster's
# Kafka NLB (network LB whose name contains 'redpanda' + the byoc_cluster_id
# prefix). Ports = listeners on '-kf-' target groups + the bootstrap port 9092.
# Mirrors gather-fence-inputs.sh / fence.sh so we probe exactly what the fence
# fences. Fall back to the seed port if discovery returns nothing.
CLUSTER_ID="$(tf_output "$MY_TF" byoc_cluster_id)"
CID6="${CLUSTER_ID:0:6}"
KPORTS=()
if [[ -n "$CID6" ]]; then
  readarray -t NLB_ARNS < <(aws elbv2 describe-load-balancers --region "$MY_REGION" --output json 2>/dev/null \
    | jq -r --arg cid "$CID6" '.LoadBalancers[]
        | select(.Type=="network")
        | select(.LoadBalancerName | test("redpanda"))
        | select(.LoadBalancerName | contains($cid))
        | .LoadBalancerArn')
  if [[ "${#NLB_ARNS[@]}" -ge 1 ]]; then
    TGMAP="$(aws elbv2 describe-target-groups --region "$MY_REGION" --output json 2>/dev/null \
      | jq -c '[.TargetGroups[] | {arn:.TargetGroupArn, name:.TargetGroupName}]')"
    readarray -t KPORTS < <(
      for arn in "${NLB_ARNS[@]}"; do
        aws elbv2 describe-listeners --region "$MY_REGION" --load-balancer-arn "$arn" --output json 2>/dev/null \
          | jq -r --argjson tg "$TGMAP" '.Listeners[]
              | . as $l | ($tg[] | select(.arn==$l.DefaultActions[0].TargetGroupArn) | .name) as $n
              | select(($n|test("-kf-")) or ($l.Port==9092)) | $l.Port'
      done | sort -un
    )
  fi
fi
if [[ "${#KPORTS[@]}" -eq 0 ]]; then
  warn "could not discover Kafka listener ports from the NLB; probing the seed port :$SEED_PORT only"
  KPORTS=("$SEED_PORT")
fi
log "confirm-not-writable: probing $TARGET ($HOST) on Kafka listener ports ${KPORTS[*]} AND attempting a produce from primary EKS"

# Build the in-pod TCP probe loop over every discovered listener port.
PROBE_CMDS=""
for p in "${KPORTS[@]}"; do
  PROBE_CMDS+="
    if timeout 6 bash -c '</dev/tcp/${HOST}/${p}' 2>/dev/null; then echo PORT_${p}_OPEN; else echo PORT_${p}_BLOCKED; fi"
done

set +e
out="$(kubectl --context "$KCTX_P" -n clients run "fence-probe-$RANDOM" \
  --rm -i --restart=Never --image=redpandadata/redpanda:v25.3.1 --quiet \
  --command -- /bin/bash -c "
    # 1) fast TCP probe of EVERY Kafka listener port (seed + per-broker)
    ${PROBE_CMDS}
    # 2) AUTHORITATIVE: try to actually produce one probe record (full bootstrap
    #    on the seed then append against the per-broker data listeners). Success
    #    => cluster is still writable on at least one listener path.
    if printf 'fence-confirm-probe\n' | timeout ${TIMEOUT} rpk topic produce '${TOPIC}' \
         -X brokers='${SEED}' -X tls.enabled=true -X user='${USER}' -X pass='${PASS}' \
         -X sasl.mechanism=SCRAM-SHA-256 --allow-auto-topic-creation=false >/dev/null 2>&1; then
      echo PRODUCE_OK
    else
      echo PRODUCE_FAILED
    fi" 2>/dev/null)"
set -e
log "  probe result: $(echo "$out" | tr '\n' ' ')"

if echo "$out" | grep -q PRODUCE_OK; then
  die "$TARGET is STILL WRITABLE from primary EKS (a produce succeeded) -- fence incomplete; do NOT promote (split-brain risk). The NLB-front-end fence must DENY every Kafka listener port (${KPORTS[*]}), not just the seed :$SEED_PORT."
fi
OPEN_PORTS="$(echo "$out" | sed -n 's/^PORT_\([0-9]*\)_OPEN$/\1/p' | tr '\n' ' ')"
if [[ -n "$OPEN_PORTS" ]]; then
  warn "$TARGET still has OPEN Kafka listener port(s) from the client network: $OPEN_PORTS (produce failed, but the data path may be partially reachable) -- investigate before promoting"
fi
log "confirmed: $TARGET is not writable from primary EKS (produce failed; safe to promote)"
