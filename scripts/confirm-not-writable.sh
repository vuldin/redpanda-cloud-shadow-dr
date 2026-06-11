#!/usr/bin/env bash
# confirm-not-writable.sh <primary|shadow>
#
# Confirms the given cluster is NOT writable from the primary-region EKS (i.e.
# the fence is complete) BEFORE we promote. A still-writable old primary means
# clients can keep writing to it -> split-brain, so this MUST pass before
# failover proceeds.
#
# IMPORTANT: a TCP probe of the SEED (:9092) alone is NOT sufficient and gives a
# FALSE GREEN -- BYOC clients bootstrap on :9092 but then produce/fetch against
# the advertised per-broker DATA listeners on :30092. A fence that blocks only
# :9092 leaves :30092 open and clients keep writing. So this check actually
# ATTEMPTS A PRODUCE (full bootstrap + broker connect + append). If the produce
# succeeds, the fence is incomplete and we abort.
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"
need jq; need kubectl

TARGET="${1:-primary}"
case "$TARGET" in
  primary) ROLE=primary ;;
  shadow)  ROLE=secondary ;;
  *) die "usage: confirm-not-writable.sh <primary|shadow>" ;;
esac

SEED="$(tf_output_json "$(tf_dir_for_role "$ROLE")" byoc_seed_brokers | jq -r '.[0]')"
[[ -n "$SEED" && "$SEED" != "null" ]] || die "no seed broker for role=$ROLE"
HOST="${SEED%%:*}"; PORT="${SEED##*:}"; [[ "$PORT" == "$HOST" ]] && PORT=9092
TOPIC="${TEST_TOPIC:-dr-test}"
TIMEOUT="${CONFIRM_TIMEOUT_SEC:-20}"
KCTX_P="$(kctx_for_role primary)"
# Same SCRAM workload creds authenticate on both clusters.
USER="$(kubectl --context "$KCTX_P" -n clients get secret byoc-workload-credentials -o jsonpath='{.data.username}' | base64 -d)"
PASS="$(kubectl --context "$KCTX_P" -n clients get secret byoc-workload-credentials -o jsonpath='{.data.password}' | base64 -d)"

log "confirm-not-writable: probing $TARGET ($HOST) seed:$PORT AND attempting a produce from primary EKS"
set +e
out="$(kubectl --context "$KCTX_P" -n clients run "fence-probe-$RANDOM" \
  --rm -i --restart=Never --image=redpandadata/redpanda:v25.3.1 --quiet \
  --command -- /bin/bash -c "
    # 1) fast TCP probe of the seed port
    if timeout 6 bash -c '</dev/tcp/${HOST}/${PORT}' 2>/dev/null; then echo SEED_OPEN; else echo SEED_BLOCKED; fi
    # 2) AUTHORITATIVE: try to actually produce one probe record (exercises the
    #    :30092 broker data path). Success => cluster is still writable.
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
  die "$TARGET is STILL WRITABLE from primary EKS (a produce succeeded) -- fence incomplete; do NOT promote (split-brain risk). Check that the fence blocks the advertised broker data port (:30092), not just the seed :9092."
fi
if echo "$out" | grep -q SEED_OPEN; then
  warn "$TARGET seed :$PORT is still OPEN (produce failed, but the data path may be partially reachable) -- investigate before promoting"
fi
log "confirmed: $TARGET is not writable from primary EKS (produce failed; safe to promote)"
