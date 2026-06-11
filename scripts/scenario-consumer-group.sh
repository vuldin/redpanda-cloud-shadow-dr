#!/usr/bin/env bash
# S10 - WHY dual-read consumers must use DISTINCT groups, not one shared group.
#
# The shadow link replicates ALL consumer-group offsets (group_filters "*"). So
# if a dual-read consumer uses the SAME group name on both clusters, the primary
# reader's committed offset is replicated onto the secondary and clobbers the
# secondary reader's position. This produces SILENT consumer loss. This script
# proves it end to end on real clusters, two ways:
#
#   PART A - MECHANISM (deterministic, no failover):
#     produce N to the primary -> replicate to secondary -> a PRIMARY reader in
#     group G consumes+commits -> the shadow link syncs G's offset onto the
#     secondary (verified with group-offset.sh) -> then read the SAME data on the
#     secondary two ways:
#       SHARED   (group G)           -> resumes from the synced offset -> delivers ~0 (SKIPS all N)
#       DISTINCT (group G-secondary) -> own group, no synced offset    -> delivers N
#     Same cluster, same records; the ONLY difference is the group name.
#
#   PART B - APPLIED (realistic dual-read failover, both modes):
#     run a dual-read consumer + switch producer through a controlled failover in
#     GROUP_MODE=distinct then =shared, bounce the consumer after the promote, and
#     score producer-acked vs consumer-delivered. distinct -> 0 loss; shared shows
#     the loss in the real failover path.
#
# Uses Python (source ConfigMap, no image build). Knobs: TOPIC PART MECH_COUNT
#   RATE_PER_SEC MODES RUN_FAILOVER(=1) BASELINE_SECONDS POST_PROMOTE_SECONDS
#   POST_RESTART_SECONDS READ_SECONDS
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR/.."
source scripts/common.sh
source scripts/lib-byoc-admin.sh
source scripts/scenario-lib.sh
[[ -f .env ]] && source .env

KCTX_P="$(kctx_for_role primary)"
P_SEED="$(tf_output_json "$(tf_dir_for_role primary)" byoc_seed_brokers | jq -r '.[0]')"
S_SEED="$(tf_output_json "$(tf_dir_for_role secondary)" byoc_seed_brokers | jq -r '.[0]')"
TOPIC="${TOPIC:-dr-test}"; PART="${PART:-0}"; RATE_PER_SEC="${RATE_PER_SEC:-50}"
MECH_COUNT="${MECH_COUNT:-2000}"
MODES="${MODES:-distinct shared}"
RUN_FAILOVER="${RUN_FAILOVER:-1}"
BASELINE_SECONDS="${BASELINE_SECONDS:-30}"
POST_PROMOTE_SECONDS="${POST_PROMOTE_SECONDS:-45}"
POST_RESTART_SECONDS="${POST_RESTART_SECONDS:-40}"
READ_SECONDS="${READ_SECONDS:-25}"
OUT="${OUT:-/tmp/cgtest-$(date +%s)}"; mkdir -p "$OUT"
CLIENT_NAME="cgtest"
GA="cgtest-mech"   # the group used in the mechanism test

strip() { grep -v -E '_encode|_decode' | sed 's/^/   /'; }
mk_cfgmap() {
  kubectl --context "$KCTX_P" -n clients create configmap python-client-src \
    --from-file=ledger_client.py=clients/python/ledger_client.py \
    --dry-run=client -o yaml | kubectl --context "$KCTX_P" apply -f - >/dev/null
}
# distinct delivered records in a consumer ledger (count distinct partition-offset)
count_delivered() {
  python3 - "$1" <<'PY'
import json,sys
seen=set()
try: f=open(sys.argv[1])
except Exception: print(0); sys.exit()
for ln in f:
    ln=ln.strip()
    if not ln.startswith("{"): continue
    try: r=json.loads(ln)
    except Exception: continue
    if r.get("kind")!="consume": continue
    seen.add((r.get("partition"), r.get("offset")))
print(len(seen))
PY
}
probe_total() { grep -oE 'TOTAL_[A-Z]+ [0-9]+' | grep -oE '[0-9]+$' | tail -1; }

deploy() { # name role group bootstrap extra_env
cat <<YAML | kubectl --context "$KCTX_P" apply -f - >/dev/null
apiVersion: apps/v1
kind: Deployment
metadata: { name: $1, namespace: clients, labels: { app: $1 } }
spec:
  replicas: 1
  selector: { matchLabels: { app: $1 } }
  template:
    metadata: { labels: { app: $1 } }
    spec:
      containers:
        - name: c
          image: python:3.12-slim
          command: ["/bin/sh","-c"]
          args: ["pip install --quiet --no-cache-dir confluent-kafka && exec python /config/ledger_client.py"]
          env:
            - { name: CLIENT_NAME, value: "$CLIENT_NAME" }
            - { name: ROLE, value: "$2" }
            - { name: PARTITION, value: "$PART" }
            - { name: TOPIC, value: "$TOPIC" }
            - { name: PRIMARY_SEED, value: "$P_SEED" }
            - { name: SHADOW_SEED, value: "$S_SEED" }
            - { name: BOOTSTRAP_SERVERS, value: "$4" }
            - { name: GROUP, value: "$3" }
            - { name: SECURITY_PROTOCOL, value: "SASL_SSL" }
            - { name: SASL_MECHANISM, value: "SCRAM-SHA-256" }
            - { name: TLS_CA_LOCATION, value: "/etc/ssl/certs/ca-certificates.crt" }
            - { name: CONNECT_TIMEOUT_MS, value: "2000" }
            $5
            - { name: SASL_USERNAME, valueFrom: { secretKeyRef: { name: byoc-workload-credentials, key: username } } }
            - { name: SASL_PASSWORD, valueFrom: { secretKeyRef: { name: byoc-workload-credentials, key: password } } }
          volumeMounts: [{ name: src, mountPath: /config, readOnly: true }]
      volumes:
        - name: src
          configMap: { name: python-client-src, items: [{ key: ledger_client.py, path: ledger_client.py }] }
YAML
}

# read_once <deploy_name> <group> <bootstrap> <seconds> <ledger> : run a single
# longlived reader for <seconds>, capture its ledger, return delivered count.
read_once() {
  local name="$1" group="$2" boot="$3" secs="$4" ledger="$5"
  : > "$ledger"
  deploy "$name" longlived "$group" "$boot" ""
  kubectl --context "$KCTX_P" -n clients rollout status deploy/"$name" --timeout=120s >/dev/null 2>&1 || true
  ( kubectl --context "$KCTX_P" -n clients logs -f deploy/"$name" --since=1s >> "$ledger" 2>/dev/null ) & local cap=$!
  sleep "$secs"
  kill "$cap" 2>/dev/null || true
  kubectl --context "$KCTX_P" -n clients delete deploy/"$name" --grace-period=5 >/dev/null 2>&1 || true
  count_delivered "$ledger"
}

mechanism_test() {
  log "############ PART A: MECHANISM (deterministic) ############"
  bash scripts/reset-to-steady-state.sh 2>&1 | strip || die "reset failed before mechanism test"
  preflight_clean "$TOPIC"
  mk_cfgmap

  log "produce $MECH_COUNT records to PRIMARY partition $PART"
  bash scripts/try-produce.sh primary "$TOPIC" "$PART" "$MECH_COUNT" cgmech 2>&1 | strip
  local N pr_hwm sec_hwm
  pr_hwm="$(bash scripts/topic-hwm.sh primary "$TOPIC" 1 2>/dev/null | probe_total)"
  N="${pr_hwm:-0}"
  [[ "$N" -gt 0 ]] || die "mechanism test: nothing produced on the primary (HWM=$N)"
  log "  primary HWM=$N (authoritative produced count)"
  log "wait for the shadow link to replicate the DATA to the secondary (HWM)"
  wait_until 180 "secondary partition $PART HWM == $N" -- \
    bash -c "bash scripts/topic-hwm.sh secondary '$TOPIC' 1 2>/dev/null | grep -q 'TOTAL_HWM $N'"
  sec_hwm="$(bash scripts/topic-hwm.sh secondary "$TOPIC" 1 2>/dev/null | probe_total)"
  log "  secondary HWM=${sec_hwm:-?}"

  log "PRIMARY reader (group=$GA) consumes + commits the $MECH_COUNT records"
  local prim_ledger="$OUT/mech-primary-read.jsonl" prim_read
  prim_read="$(read_once cg-mech-prim "$GA" "$P_SEED" "$READ_SECONDS" "$prim_ledger")"
  local prim_committed
  prim_committed="$(bash scripts/group-offset.sh primary "$GA" "$TOPIC" 1 2>/dev/null | probe_total)"
  log "  primary reader delivered=$prim_read ; primary group $GA committed=${prim_committed:-?}"

  log "wait for the shadow link to SYNC group $GA's offset onto the secondary"
  local sec_committed=0
  for _ in $(seq 1 36); do   # up to ~180s
    sec_committed="$(bash scripts/group-offset.sh secondary "$GA" "$TOPIC" 1 2>/dev/null | probe_total)"
    [[ -n "$sec_committed" && "$sec_committed" -ge $((N - 5)) ]] && break
    sleep 5
  done
  log "  secondary group $GA committed offset (synced by the shadow link)=${sec_committed:-0}"

  log "SHARED reader: read the secondary with the SAME group ($GA)"
  local shared_ledger="$OUT/mech-shared-read.jsonl" shared_read
  shared_read="$(read_once cg-mech-shared "$GA" "$S_SEED" "$READ_SECONDS" "$shared_ledger")"
  log "DISTINCT reader: read the secondary with a DISTINCT group ($GA-secondary)"
  local dist_ledger="$OUT/mech-distinct-read.jsonl" dist_read
  dist_read="$(read_once cg-mech-distinct "$GA-secondary" "$S_SEED" "$READ_SECONDS" "$dist_ledger")"

  log "=== PART A RESULT (mechanism) ==="
  {
    echo "  produced on primary           : $N"
    echo "  replicated to secondary (HWM) : ${sec_hwm:-?}"
    echo "  primary group $GA committed   : ${prim_committed:-?}"
    echo "  -> shadow link synced that offset onto the secondary group: ${sec_committed:-0}"
    echo "  SHARED  group secondary reader delivered: $shared_read  (SKIPPED $((N - shared_read)))"
    echo "  DISTINCT group secondary reader delivered: $dist_read  (SKIPPED $((N - dist_read)))"
    echo "CGMECH produced=$N sec_hwm=${sec_hwm:-0} synced_offset=${sec_committed:-0} shared_delivered=$shared_read shared_skip=$((N - shared_read)) distinct_delivered=$dist_read distinct_skip=$((N - dist_read))"
  } | tee -a "$OUT/scores.txt" >&2
}

failover_mode() { # mode
  local MODE="$1"
  local PROD="$CLIENT_NAME-producer" CONS="$CLIENT_NAME-dualread"
  local PROD_LEDGER="$OUT/$MODE-producer.jsonl" CONS_LEDGER="$OUT/$MODE-consumer.jsonl"
  : > "$PROD_LEDGER"; : > "$CONS_LEDGER"

  log "############ PART B: FAILOVER mode=$MODE ############"
  bash scripts/reset-to-steady-state.sh 2>&1 | strip || die "reset failed before mode=$MODE"
  preflight_clean "$TOPIC"
  mk_cfgmap

  deploy "$PROD" producer_switch "$CLIENT_NAME-dualread" "$P_SEED" '- { name: RATE_PER_SEC, value: "'"$RATE_PER_SEC"'" }
            - { name: STICKY, value: "true" }
            - { name: SWITCH_AFTER_FAILURES, value: "3" }
            - { name: SECONDARY_MESSAGE_TIMEOUT_MS, value: "120000" }'
  deploy "$CONS" dualread "$CLIENT_NAME-dualread" "$P_SEED" '- { name: GROUP_MODE, value: "'"$MODE"'" }
            - { name: METADATA_REFRESH_MS, value: "5000" }'
  kubectl --context "$KCTX_P" -n clients rollout status deploy/"$PROD" --timeout=120s >/dev/null 2>&1 || true
  kubectl --context "$KCTX_P" -n clients rollout status deploy/"$CONS" --timeout=120s >/dev/null 2>&1 || true

  ( kubectl --context "$KCTX_P" -n clients logs -f deploy/"$PROD" --since=1s >> "$PROD_LEDGER" 2>/dev/null ) & local CAP_P=$!
  ( kubectl --context "$KCTX_P" -n clients logs -f deploy/"$CONS" --since=1s >> "$CONS_LEDGER" 2>/dev/null ) & local CAP_C=$!
  log "clients up (mode=$MODE); baseline ${BASELINE_SECONDS}s"; sleep "$BASELINE_SECONDS"

  log "=== FAILOVER: fence primary (outage) + promote secondary ==="
  bash scripts/fence.sh primary --mode outage 2>&1 | strip
  bash scripts/promote-shadow.sh 2>&1 | tee "$OUT/$MODE-promote.log" | strip
  log "promoted; ${POST_PROMOTE_SECONDS}s for the producer to flip + consumer to ride"; sleep "$POST_PROMOTE_SECONDS"

  log "=== RESTART PROBE: bounce the consumer pod (forces resume-from-committed) ==="
  kill "$CAP_C" 2>/dev/null || true
  kubectl --context "$KCTX_P" -n clients delete pod -l app="$CONS" --grace-period=5 >/dev/null 2>&1 || true
  kubectl --context "$KCTX_P" -n clients rollout status deploy/"$CONS" --timeout=120s >/dev/null 2>&1 || true
  ( kubectl --context "$KCTX_P" -n clients logs -f deploy/"$CONS" --since=1s >> "$CONS_LEDGER" 2>/dev/null ) & CAP_C=$!
  log "  consumer restarted; ${POST_RESTART_SECONDS}s to re-read on the promoted cluster"; sleep "$POST_RESTART_SECONDS"

  log "=== quiesce producer + let the consumer drain ==="
  kubectl --context "$KCTX_P" -n clients delete deploy/"$PROD" --grace-period=5 >/dev/null 2>&1 || true
  sleep 8
  local PROD_MAX
  PROD_MAX="$(grep -a '"status":"acked"' "$PROD_LEDGER" 2>/dev/null | grep -oE '"seq":[0-9]+' | grep -oE '[0-9]+' | sort -n | tail -1)"
  wait_quiescent "$CONS_LEDGER" "${PROD_MAX:-0}" 90 || warn "consumer did not catch up to acked max $PROD_MAX (mode=$MODE) -- possible skip"
  local CONS_RESTARTS
  CONS_RESTARTS=$(kubectl --context "$KCTX_P" -n clients get pod -l app="$CONS" \
    -o jsonpath='{.items[0].status.containerStatuses[0].restartCount}' 2>/dev/null || echo "?")
  kill "$CAP_P" "$CAP_C" 2>/dev/null || true

  log "=== PART B RESULT mode=$MODE (consumer pod restartCount=$CONS_RESTARTS) ==="
  python3 - "$PROD_LEDGER" "$CONS_LEDGER" "$MODE" <<'PY' | tee -a "$OUT/scores.txt" >&2
import json,sys
prod,cons,mode=sys.argv[1],sys.argv[2],sys.argv[3]
acked=set(); switches=0
for ln in open(prod):
    ln=ln.strip()
    if not ln.startswith("{"): continue
    try: r=json.loads(ln)
    except: continue
    if r.get("kind")=="switch": switches+=1; continue
    if r.get("kind")=="produce" and r.get("status")=="acked":
        try: acked.add(int(r["seq"]))
        except: pass
delivered=set(); flips=[]; last=None
for ln in open(cons):
    ln=ln.strip()
    if not ln.startswith("{"): continue
    try: r=json.loads(ln)
    except: continue
    if r.get("kind")!="consume": continue
    sb=r.get("served_by")
    if sb and sb!=last: flips.append(sb); last=sb
    s=r.get("seq")
    if s is not None:
        try: delivered.add(int(s))
        except: pass
missing=sorted(acked-delivered)
mrange=(f"{missing[0]}..{missing[-1]}" if missing else "-")
print(f"  PRODUCER acked: {len(acked)} (switch events: {switches})")
print(f"  CONSUMER delivered distinct: {len(delivered)}  served_by flips: {flips}")
print(f"  SKIP_LOSS (acked but NEVER delivered, either cluster): {len(missing)}  range {mrange}")
print(f"  >>> mode={mode} VERDICT: {'PASS - no consumer loss' if not missing else 'LOSS - consumer silently skipped acked records'}")
print(f"CGRESULT mode={mode} acked={len(acked)} delivered={len(delivered)} skip_loss={len(missing)} range={mrange}")
PY
  final_reconcile "$TOPIC"
  kubectl --context "$KCTX_P" -n clients delete deploy/"$CONS" --grace-period=5 >/dev/null 2>&1 || true
}

log "consumer-group test (distinct vs shared) -> $OUT"
mechanism_test
if [[ "$RUN_FAILOVER" == "1" ]]; then
  for m in $MODES; do failover_mode "$m"; done
fi

log "================ SUMMARY (distinct vs shared) ================"
grep -hE '^CGMECH |^CGRESULT ' "$OUT/scores.txt" 2>/dev/null | sed 's/^/  /' || warn "no result lines captured"
log "done. ledgers + promote logs + scores.txt in $OUT"
log "PART A (mechanism): SHARED reader should skip ~all $MECH_COUNT; DISTINCT reads all."
log "PART B (failover):  distinct skip_loss should be 0; shared shows the loss."
