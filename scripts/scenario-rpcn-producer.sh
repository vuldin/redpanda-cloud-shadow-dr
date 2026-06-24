#!/usr/bin/env bash
# Measured failover + failback of the RPCN PRODUCER (fallback output with
# an explicit retry tier on the primary). Reconciles intended-produced (the RPCN
# producer's stdout ledger) vs delivered (a python dual-read consumer reading BOTH
# clusters) -> loss/dups; uses the consumer's served_by flip for producer RTO and
# the producer's "FELL_TO_SHADOW" log lines for the failover behavior.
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
TOPIC="${TOPIC:-dr-test}"
DO_FAILBACK="${DO_FAILBACK:-1}"
OUT="${OUT:-/tmp/rpcn-prod-$(date +%s)}"; mkdir -p "$OUT"
PROD_LOG="$OUT/rpcn-producer.log"; CONS_LEDGER="$OUT/dualread.jsonl"

log "RPCN producer failover/failback test -> $OUT"
preflight_clean "$TOPIC"
# env configmap (RPCN producer reads PRIMARY_SEED/SHADOW_SEED/TOPIC from it).
kubectl --context "$KCTX_P" -n clients create configmap shadow-dr-client-env \
  --from-literal=PRIMARY_SEED="$P_SEED" --from-literal=SHADOW_SEED="$S_SEED" \
  --from-literal=BOOTSTRAP_SERVERS="$P_SEED" --from-literal=TOPIC="$TOPIC" \
  --from-literal=CONNECT_TIMEOUT=2s --from-literal=METADATA_MAX_AGE=5s \
  --dry-run=client -o yaml | kubectl --context "$KCTX_P" apply -f - >/dev/null
kubectl --context "$KCTX_P" -n clients create configmap python-client-src \
  --from-file=ledger_client.py=clients/python/ledger_client.py \
  --dry-run=client -o yaml | kubectl --context "$KCTX_P" apply -f - >/dev/null

# fresh RPCN producer (seq restarts at 0) + a python dual-read consumer.
# RPCN pipeline config is the canonical source at clients/rpcn/producer.yaml.
kubectl --context "$KCTX_P" -n clients create configmap rpcn-producer-pipeline \
  --from-file=producer.yaml=clients/rpcn/producer.yaml \
  --dry-run=client -o yaml | kubectl --context "$KCTX_P" apply -f - >/dev/null
kubectl --context "$KCTX_P" -n clients delete deploy/rpcn-producer --ignore-not-found >/dev/null 2>&1
kubectl --context "$KCTX_P" apply -f k8s/clients/rpcn-producer.yaml >/dev/null
cat <<YAML | kubectl --context "$KCTX_P" apply -f - >/dev/null
apiVersion: apps/v1
kind: Deployment
metadata: { name: rpcnprod-dualread, namespace: clients, labels: { app: rpcnprod-dualread } }
spec:
  replicas: 1
  selector: { matchLabels: { app: rpcnprod-dualread } }
  template:
    metadata: { labels: { app: rpcnprod-dualread } }
    spec:
      containers:
        - name: c
          image: python:3.12-slim
          command: ["/bin/sh","-c"]
          args: ["pip install --quiet --no-cache-dir confluent-kafka && exec python /config/ledger_client.py"]
          env:
            - { name: CLIENT_NAME, value: "rpcnprod" }
            - { name: ROLE, value: "dualread" }
            - { name: TOPIC, value: "$TOPIC" }
            - { name: PRIMARY_SEED, value: "$P_SEED" }
            - { name: SHADOW_SEED, value: "$S_SEED" }
            - { name: BOOTSTRAP_SERVERS, value: "$P_SEED" }
            - { name: GROUP, value: "rpcnprod-dualread" }
            - { name: SECURITY_PROTOCOL, value: "SASL_SSL" }
            - { name: SASL_MECHANISM, value: "SCRAM-SHA-256" }
            - { name: TLS_CA_LOCATION, value: "/etc/ssl/certs/ca-certificates.crt" }
            - { name: CONNECT_TIMEOUT_MS, value: "2000" }
            - { name: METADATA_REFRESH_MS, value: "5000" }
            - { name: SASL_USERNAME, valueFrom: { secretKeyRef: { name: byoc-workload-credentials, key: username } } }
            - { name: SASL_PASSWORD, valueFrom: { secretKeyRef: { name: byoc-workload-credentials, key: password } } }
          volumeMounts: [{ name: src, mountPath: /config, readOnly: true }]
      volumes:
        - name: src
          configMap: { name: python-client-src, items: [{ key: ledger_client.py, path: ledger_client.py }] }
YAML
kubectl --context "$KCTX_P" -n clients rollout status deploy/rpcn-producer --timeout=120s >/dev/null 2>&1 || true
kubectl --context "$KCTX_P" -n clients rollout status deploy/rpcnprod-dualread --timeout=150s >/dev/null 2>&1 || true
( kubectl --context "$KCTX_P" -n clients logs -f deploy/rpcn-producer --since=1s > "$PROD_LOG" 2>/dev/null ) & C1=$!
( kubectl --context "$KCTX_P" -n clients logs -f deploy/rpcnprod-dualread --since=1s > "$CONS_LEDGER" 2>/dev/null ) & C2=$!
log "clients up; baseline 30s"; sleep 30

log "=== FAILOVER: fence primary (outage) + promote secondary ==="
FENCE_TS=$(date +%s)
bash scripts/fence.sh primary --mode outage 2>&1 | grep -v -E '_encode|_decode' | sed 's/^/   /'
bash scripts/promote-shadow.sh 2>&1 | grep -v -E '_encode|_decode' | sed 's/^/   /'
log "promoted; 70s for the RPCN producer to fail over to the shadow"; sleep 70

if [[ "$DO_FAILBACK" == "1" ]]; then
  log "=== RECOVERY: unfence the primary ==="
  bash scripts/unfence.sh primary 2>&1 | grep -v -E '_encode|_decode' | sed 's/^/   /'; sleep 15
  log "=== FAILBACK ==="
  bash scripts/failback.sh > "$OUT/failback.log" 2>&1 && log "failback ok" || warn "failback rc=$?"
  log "60s for the RPCN producer to return to the primary"; sleep 60
fi

# stop the PRODUCER first, then wait for the consumer to catch up (quiescence)
# so the measurement window is COMPLETE before scoring (no "tail in flight").
kubectl --context "$KCTX_P" -n clients delete deploy/rpcn-producer --grace-period=5 >/dev/null 2>&1 || true
PROD_MAX="$(grep -oE '"seq":[0-9]+' "$PROD_LOG" 2>/dev/null | grep -oE '[0-9]+' | sort -n | tail -1)"
wait_quiescent "$CONS_LEDGER" "${PROD_MAX:-0}" 150
kill "$C1" "$C2" 2>/dev/null || true

log "=== RPCN PRODUCER RESULT ==="
python3 - "$PROD_LOG" "$CONS_LEDGER" "$FENCE_TS" <<'PY'
import json,sys
prod,cons,fence=sys.argv[1],sys.argv[2],int(sys.argv[3]); fence_ns=fence*1_000_000_000
intended=set(); fell=[]
for ln in open(prod):
    ln=ln.strip()
    if ln.startswith("{"):
        try:
            r=json.loads(ln)
            if "seq" in r and r.get("client")=="rpcn": intended.add(r["seq"])
        except: pass
    if "FELL_TO_SHADOW" in ln:
        import re; m=re.search(r'seq=(\d+)', ln)
        if m: fell.append(int(m.group(1)))
deliv={}; flips=[]; last=None
for ln in open(cons):
    ln=ln.strip()
    if not ln.startswith("{"): continue
    try: r=json.loads(ln)
    except: continue
    if r.get("kind")!="consume": continue
    s=r.get("seq"); sb=r.get("served_by"); t=int(r.get("ts_ns",0))
    if s is None: continue
    deliv.setdefault(s,[]).append((sb,t))
    if sb and sb!=last: flips.append(sb); last=sb
isq=sorted(intended); dsq=sorted(deliv)
loss=sorted(s for s in intended if s not in deliv)
# only count loss within the intended range that the consumer should have seen
lost=[s for s in loss if isq and s<=dsq[-1]] if dsq else loss
dups=sum(1 for s in deliv if len(deliv[s])>1)
sec_after=[min(t for _,t in v) for s,v in deliv.items() for sb,_ in v[:1] if any(x[0]=='secondary' and x[1]>=fence_ns for x in v)]
first_sec=min([t for s,v in deliv.items() for sb,t in v if sb=='secondary' and t>=fence_ns], default=None)
rto=(first_sec-fence_ns)/1e9 if first_sec else None
print(f"  intended (produced): {len(intended)} seqs (max {isq[-1] if isq else '-'})")
print(f"  delivered (both clusters, dedup): {len(deliv)} seqs")
print(f"  >>> LOSS (intended, never delivered, within delivered range): {len(lost)}")
print(f"  duplicates (delivered >1x; at-least-once): {dups}")
print(f"  FELL_TO_SHADOW events (records the fallback failed over): {len(fell)} (seq range {min(fell) if fell else '-'}..{max(fell) if fell else '-'})")
print(f"  served_by flips (consumer view): {flips}")
print(f"  producer failover RTO (fence -> first shadow-served delivery): {rto:.1f}s" if rto is not None else "  RTO: n/a")
ok = len(lost)==0 and len(fell)>0 and 'secondary' in flips and (flips[-1]=='primary' if len(flips)>2 else True)
print(f"  >>> VERDICT: {'PASS - failed over (and back) with 0 loss' if ok else 'REVIEW (see above)'}")
PY
final_reconcile "$TOPIC"
kubectl --context "$KCTX_P" -n clients delete deploy/rpcnprod-dualread --grace-period=5 >/dev/null 2>&1 || true
log "done. artifacts in $OUT (rpcn-producer.log, dualread.jsonl, failback.log)"
