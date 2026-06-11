#!/usr/bin/env bash
# Producer FAILBACK test with the ALTERNATING producer (STICKY=false), full capture.
#
# Validates comments 9/10: can a producer fail BACK automatically (not just over)?
# Consumers already do (dual-read reads both clusters). Sequence (a REAL DR cycle):
#   1. failover : fence primary (outage) + promote secondary   -> producer flips P->S
#   2. recovery : UNFENCE the primary ("region recovered")      -> producer stays on S
#   3. failback : reverse link, fence secondary, drain, promote primary -> producer flips S->P
# Expect: 2 switch events (P->S then S->P), final cluster=primary, acked seqs
# contiguous (no gap = no loss) across BOTH transitions. Captures producer RTO
# each direction, the dual-read consumer scorecard (restarts/flips/gaps), and the
# cluster-side RPOs - everything needed to update Section 6 + the runbook.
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
TOPIC="${TOPIC:-dr-test}"; PART="${PART:-6}"
OUT="${OUT:-/tmp/failback-alt-$(date +%s)}"; mkdir -p "$OUT"
PROD_LEDGER="$OUT/producer-ledger.jsonl"; CONS_LEDGER="$OUT/consumer-ledger.jsonl"

log "alternating-producer failback test -> $OUT"
preflight_clean "$TOPIC"
kubectl --context "$KCTX_P" -n clients create configmap python-client-src \
  --from-file=ledger_client.py=clients/python/ledger_client.py \
  --dry-run=client -o yaml | kubectl --context "$KCTX_P" apply -f - >/dev/null

deploy() { # name role extra_env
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
            - { name: CLIENT_NAME, value: "altfb" }
            - { name: ROLE, value: "$2" }
            - { name: PARTITION, value: "$PART" }
            - { name: TOPIC, value: "$TOPIC" }
            - { name: PRIMARY_SEED, value: "$P_SEED" }
            - { name: SHADOW_SEED, value: "$S_SEED" }
            - { name: BOOTSTRAP_SERVERS, value: "$P_SEED" }
            - { name: GROUP, value: "altfb-dualread" }
            - { name: SECURITY_PROTOCOL, value: "SASL_SSL" }
            - { name: SASL_MECHANISM, value: "SCRAM-SHA-256" }
            - { name: TLS_CA_LOCATION, value: "/etc/ssl/certs/ca-certificates.crt" }
            - { name: CONNECT_TIMEOUT_MS, value: "2000" }
            $3
            - { name: SASL_USERNAME, valueFrom: { secretKeyRef: { name: byoc-workload-credentials, key: username } } }
            - { name: SASL_PASSWORD, valueFrom: { secretKeyRef: { name: byoc-workload-credentials, key: password } } }
          volumeMounts: [{ name: src, mountPath: /config, readOnly: true }]
      volumes:
        - name: src
          configMap: { name: python-client-src, items: [{ key: ledger_client.py, path: ledger_client.py }] }
YAML
}

deploy altfb-producer producer_switch '- { name: RATE_PER_SEC, value: "50" }
            - { name: STICKY, value: "false" }
            - { name: SWITCH_AFTER_FAILURES, value: "3" }
            - { name: ALT_MESSAGE_TIMEOUT_MS, value: "15000" }'
deploy altfb-dualread dualread '- { name: METADATA_REFRESH_MS, value: "5000" }'
kubectl --context "$KCTX_P" -n clients rollout status deploy/altfb-producer --timeout=120s >/dev/null 2>&1 || true
( kubectl --context "$KCTX_P" -n clients logs -f deploy/altfb-producer --since=1s > "$PROD_LEDGER" 2>/dev/null ) & CAP1=$!
( kubectl --context "$KCTX_P" -n clients logs -f deploy/altfb-dualread --since=1s > "$CONS_LEDGER" 2>/dev/null ) & CAP2=$!
log "clients up; baseline 30s on the primary"; sleep 30

log "=== 1. FAILOVER: fence primary (outage) + promote secondary ==="
FAILOVER_FENCE_TS=$(date +%s)
bash scripts/fence.sh primary --mode outage 2>&1 | grep -v -E '_encode|_decode' | sed 's/^/   /'
bash scripts/promote-shadow.sh 2>&1 | tee "$OUT/promote.log" | grep -v -E '_encode|_decode' | sed 's/^/   /'
log "promoted; 50s for the producer to flip to the secondary"; sleep 50

log "=== 2. RECOVERY: unfence the primary (region recovered; producer stays on secondary) ==="
bash scripts/unfence.sh primary 2>&1 | grep -v -E '_encode|_decode' | sed 's/^/   /'
sleep 15

# QUIESCE the producer before failback (the documented-safe failback: quiesce ->
# drain -> promote). A continuously-writing producer's acks during the failback
# topology churn (delete topics + reverse SL + FailOver + re-establish forward SL)
# do NOT survive -> a TAIL loss (measured: 1302 acked-but-not-durable records).
# Quiescing the producer first eliminates it; the CONSUMER stays up (dual-read),
# so only the producer takes a PLANNED restart (failback is planned, not a disaster).
if [[ "${QUIESCE_BEFORE_FAILBACK:-0}" == "1" ]]; then
  log "=== 2b. QUIESCE producer before failback (stop writes; consumer stays up) ==="
  kubectl --context "$KCTX_P" -n clients delete deploy/altfb-producer --grace-period=5 >/dev/null 2>&1 || true
  sleep 10  # let in-flight settle + the secondary HWM stabilize before the drain
  PROD_QUIESCED_MAX="$(grep -a '"status":"acked"' "$PROD_LEDGER" 2>/dev/null | grep -oE '"seq":[0-9]+' | grep -oE '[0-9]+' | sort -n | tail -1)"
  log "  producer quiesced at max-acked seq ${PROD_QUIESCED_MAX:-?}"
fi

log "=== 3. FAILBACK: reverse link, fence secondary, drain, promote original primary ==="
FAILBACK_TS=$(date +%s)
bash scripts/failback.sh > "$OUT/failback.log" 2>&1 &
FB=$!
# stream failback progress live (it is no longer hidden behind a buffered pipe)
( tail -f "$OUT/failback.log" 2>/dev/null | grep -v -E '_encode|_decode' | sed 's/^/   /' ) & TL=$!
wait "$FB"; FB_RC=$?
kill "$TL" 2>/dev/null || true
log "failback.sh exit=$FB_RC; 50s for the producer to flip BACK to the primary"; sleep 50

# capture consumer restartCount before tearing down
# stop the producer, then wait for the consumer to catch up (quiescence) so the
# window is COMPLETE before scoring (no "tail in flight" at teardown).
kubectl --context "$KCTX_P" -n clients delete deploy/altfb-producer --grace-period=5 >/dev/null 2>&1 || true
# Target max ACKED seq (not max attempted): a never-acked rewound/errored record
# would otherwise make wait_quiescent block until timeout. Reuse the quiesced max
# when the producer was stopped before failback.
PROD_MAX="${PROD_QUIESCED_MAX:-$(grep -a '"status":"acked"' "$PROD_LEDGER" 2>/dev/null | grep -oE '"seq":[0-9]+' | grep -oE '[0-9]+' | sort -n | tail -1)}"
wait_quiescent "$CONS_LEDGER" "${PROD_MAX:-0}" 150 || warn "quiescence wait timed out; the cluster-truth reconcile below is authoritative"
CONS_RESTARTS=$(kubectl --context "$KCTX_P" -n clients get pod -l app=altfb-dualread \
  -o jsonpath='{.items[0].status.containerStatuses[0].restartCount}' 2>/dev/null || echo "?")
kill "$CAP1" "$CAP2" 2>/dev/null || true
kubectl --context "$KCTX_P" -n clients delete deploy/altfb-dualread --grace-period=5 >/dev/null 2>&1 || true

FAILOVER_RPO=$(grep -oE 'RPO_MESSAGES=[0-9]+' "$OUT/promote.log" 2>/dev/null | tail -1 | cut -d= -f2)
FAILBACK_RPO=$(grep -oE 'reverse-SL RPO at sever = [0-9]+' "$OUT/failback.log" 2>/dev/null | tail -1 | grep -oE '[0-9]+$')

log "=== RESULT: alternating producer across failover + failback ==="
echo "  cluster-side: failover RPO=${FAILOVER_RPO:-?} msgs | failback reverse RPO=${FAILBACK_RPO:-?} msgs | failback.sh exit=$FB_RC" >&2
echo "  consumer (dual-read) pod restartCount: ${CONS_RESTARTS}" >&2
python3 - "$PROD_LEDGER" "$CONS_LEDGER" "$FAILOVER_FENCE_TS" <<'PY'
import json,sys
prod,cons,fence_ts=sys.argv[1],sys.argv[2],int(sys.argv[3])
fence_ns=fence_ts*1_000_000_000
# ---- producer ----
acks=[]; switches=[]; perr=0
for ln in open(prod):
    ln=ln.strip()
    if not ln.startswith("{"): continue
    try: r=json.loads(ln)
    except: continue
    if r.get("kind")=="switch": switches.append((r.get("from"),r.get("to"),int(r.get("ts_ns",0)))); continue
    if r.get("kind")!="produce": continue
    if r.get("status")=="acked": acks.append((r["seq"],r.get("cluster"),int(r.get("ts_ns",0))))
    else: perr+=1
by_seq={}; dups=0
for s,c,t in acks:
    if s in by_seq: dups+=1
    else: by_seq[s]=(c,t)
seqs=sorted(by_seq)
gaps=[s for s in range(seqs[0],seqs[-1]) if s not in by_seq] if seqs else []
final=by_seq[seqs[-1]][0] if seqs else "?"
# failover RTO: fence -> first ack on secondary
sec_after=[t for s,c,t in acks if c=="secondary" and t>=fence_ns]
fo_rto=(min(sec_after)-fence_ns)/1e9 if sec_after else None
# per-transition recovery gap (last ack on old cluster -> first ack on new), from switch events
def gap_around(sw):
    frm,to,sts=sw
    before=[t for s,c,t in acks if c==frm and t<=sts]
    after=[t for s,c,t in acks if c==to and t>=sts]
    return ((min(after)-max(before))/1e9) if before and after else None
print("  PRODUCER (alternating):")
print(f"    switch events: {[(f,t) for f,t,_ in switches]}")
print(f"    acked seqs: {len(by_seq)} (range {seqs[0] if seqs else '-'}..{seqs[-1] if seqs else '-'})  dups(at-least-once):{dups}  errors:{perr}")
print(f"    GAPS in acked seq (DATA LOSS): {len(gaps)}")
print(f"    final cluster: {final}")
print(f"    failover RTO (fence->first secondary ack): {fo_rto:.1f}s" if fo_rto is not None else "    failover RTO: n/a")
for i,sw in enumerate(switches):
    g=gap_around(sw); print(f"    transition {sw[0]}->{sw[1]} producer gap: {g:.1f}s" if g is not None else f"    transition {sw[0]}->{sw[1]} gap: n/a")
ok = len(switches)>=2 and switches[0][1]=='secondary' and switches[-1][1]=='primary' and len(gaps)==0 and final=='primary'
print(f"    >>> PRODUCER VERDICT: {'PASS - failed over AND back, no loss' if ok else 'REVIEW (see above)'}")
# ---- consumer (dual-read) ----
cby={}; flips=[]; last=None; cerr=0
for ln in open(cons):
    ln=ln.strip()
    if not ln.startswith("{"): continue
    try: r=json.loads(ln)
    except: continue
    if r.get("kind")!="consume": continue
    sb=r.get("served_by");
    if sb and sb!=last: flips.append(sb); last=sb
    s=r.get("seq")
    if s is not None: cby[s]=cby.get(s,0)+1
cseqs=sorted(cby); cgaps=[s for s in range(cseqs[0],cseqs[-1]) if s not in cby] if cseqs else []
cdups=sum(1 for s in cby if cby[s]>1)
print("  CONSUMER (dual-read):")
print(f"    delivered seqs: {len(cby)}  gaps(LOSS): {len(cgaps)}  dups(at-least-once): {cdups}")
print(f"    served_by flips: {flips}")
PY
final_reconcile "$TOPIC"
log "done. ledgers in $OUT ; failback.log + promote.log captured"
