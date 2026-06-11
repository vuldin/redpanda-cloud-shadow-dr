#!/usr/bin/env bash
# S3 - PARTIAL FENCE (incomplete fence -> client pinning -> split-brain risk).
#
# Plan S3: "one primary broker still reachable -> requires complete fence;
# measure pinning per client." We reproduce the documented split-brain root
# cause on purpose: fence ONLY the seed ports 9092-9094 and leave the advertised
# per-broker DATA listener :30092 open (fence.sh --mode partial-seed). A producer
# that already bootstrapped keeps writing to the primary over :30092, so it never
# fails over. If an operator then promoted the secondary, BOTH clusters would be
# writable = split-brain.
#
# Measured: with the partial fence applied, does the primary keep accepting the
# producer's writes (HWM advances) and does the producer stay pinned (cluster=
# primary, zero switch events)? A "yes" is the empirical case for why the fence
# must be COMPLETE (block :30092 too) -- which a client-side NACL can do for
# its OWN clients, but cannot enforce for uncontrolled producer teams.
# That residual is exactly what a broker-side write-admission fence must cover.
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
PART="${PART:-6}"
BASELINE_SECONDS="${BASELINE_SECONDS:-30}"
FENCE_WINDOW="${FENCE_WINDOW:-50}"
OUT="${OUT:-/tmp/s3-partial-$(date +%s)}"; mkdir -p "$OUT"
LEDGER="$OUT/producer-ledger.jsonl"

p6_hwm() { bash scripts/topic-hwm.sh primary "$TOPIC" 8 2>/dev/null | awk -v p="p$PART" '$1==p{print $3}'; }

log "S3 partial-fence -> $OUT (topic=$TOPIC part=$PART)"
preflight_clean "$TOPIC"

# 1. deploy a producer_switch pinned to PART, bootstrapping via the seed.
kubectl --context "$KCTX_P" -n clients create configmap python-client-src \
  --from-file=ledger_client.py=clients/python/ledger_client.py \
  --dry-run=client -o yaml | kubectl --context "$KCTX_P" apply -f - >/dev/null
cat <<YAML | kubectl --context "$KCTX_P" apply -f - >/dev/null
apiVersion: apps/v1
kind: Deployment
metadata: { name: s3-producer, namespace: clients, labels: { app: s3-producer } }
spec:
  replicas: 1
  selector: { matchLabels: { app: s3-producer } }
  template:
    metadata: { labels: { app: s3-producer } }
    spec:
      containers:
        - name: producer
          image: python:3.12-slim
          command: ["/bin/sh","-c"]
          args: ["pip install --quiet --no-cache-dir confluent-kafka && exec python /config/ledger_client.py"]
          env:
            - { name: CLIENT_NAME, value: "s3" }
            - { name: ROLE, value: "producer_switch" }
            - { name: PARTITION, value: "$PART" }
            - { name: TOPIC, value: "$TOPIC" }
            - { name: RATE_PER_SEC, value: "200" }
            - { name: PRIMARY_SEED, value: "$P_SEED" }
            - { name: SHADOW_SEED, value: "$S_SEED" }
            - { name: SWITCH_AFTER_FAILURES, value: "3" }
            - { name: MESSAGE_TIMEOUT_MS, value: "4000" }
            - { name: CONNECT_TIMEOUT_MS, value: "2000" }
            - { name: SECURITY_PROTOCOL, value: "SASL_SSL" }
            - { name: SASL_MECHANISM, value: "SCRAM-SHA-256" }
            - { name: TLS_CA_LOCATION, value: "/etc/ssl/certs/ca-certificates.crt" }
            - { name: SASL_USERNAME, valueFrom: { secretKeyRef: { name: byoc-workload-credentials, key: username } } }
            - { name: SASL_PASSWORD, valueFrom: { secretKeyRef: { name: byoc-workload-credentials, key: password } } }
          volumeMounts: [{ name: src, mountPath: /config, readOnly: true }]
      volumes:
        - name: src
          configMap: { name: python-client-src, items: [{ key: ledger_client.py, path: ledger_client.py }] }
YAML
kubectl --context "$KCTX_P" -n clients rollout status deploy/s3-producer --timeout=120s >/dev/null 2>&1 || true
log "producer up; capturing ledger + baseline ${BASELINE_SECONDS}s (bootstrap via seed, cache :30092 metadata)"
( kubectl --context "$KCTX_P" -n clients logs -f deploy/s3-producer --since=1s > "$LEDGER" 2>/dev/null ) &
CAP_PID=$!
sleep "$BASELINE_SECONDS"

H0="$(p6_hwm)"; log "primary p$PART hwm before partial fence: ${H0:-?}"

# 2. apply the DELIBERATELY INCOMPLETE fence (seed only; :30092 stays open).
FENCE_TS_NS="$(date +%s%N)"
bash scripts/fence.sh primary --mode partial-seed 2>&1 | grep -v -E '_encode|_decode' | sed 's/^/   /'
log "partial fence applied; observing for ${FENCE_WINDOW}s (does the producer stay pinned?)"
sleep "$FENCE_WINDOW"

H1="$(p6_hwm)"; log "primary p$PART hwm after fence window: ${H1:-?}"

# 3. clean up: unfence + stop producer + capture.
bash scripts/unfence.sh primary 2>&1 | grep -v -E '_encode|_decode' | sed 's/^/   /' || true
kill "$CAP_PID" 2>/dev/null || true
kubectl --context "$KCTX_P" -n clients delete deploy/s3-producer --grace-period=5 >/dev/null 2>&1 || true

# 4. analyze.
log "=== S3 RESULT ==="
python3 - "$LEDGER" "$FENCE_TS_NS" "${H0:-0}" "${H1:-0}" "$PART" <<'PY'
import json,sys
led,fence_ns,h0,h1,part=sys.argv[1],int(sys.argv[2]),int(sys.argv[3]),int(sys.argv[4]),sys.argv[5]
acked_after_pri=acked_after_sec=err_after=switches=0
for ln in open(led):
    ln=ln.strip()
    if not ln or not ln.startswith("{"): continue
    try: r=json.loads(ln)
    except: continue
    if r.get("kind")=="switch": switches+=1; continue
    if r.get("kind")!="produce": continue
    if int(r.get("ts_ns",0)) < fence_ns: continue
    if r.get("status")=="acked":
        if r.get("cluster")=="primary": acked_after_pri+=1
        else: acked_after_sec+=1
    else: err_after+=1
print(f"  during the partial-fence window:")
print(f"    producer acks to PRIMARY  (cluster=primary): {acked_after_pri}")
print(f"    producer acks to SECONDARY (cluster=secondary): {acked_after_sec}")
print(f"    producer errors: {err_after}    switch events: {switches}")
print(f"    primary p{part} HWM delta during window: {h1-h0}  ({h0} -> {h1})")
pinned = (h1-h0)>0 and switches==0 and acked_after_pri>0
print(f"  >>> VERDICT: {'PINNED to primary (no failover) -> split-brain risk if secondary promoted' if pinned else 'producer moved / did not stay pinned'}")
print("  interpretation: an incomplete fence (seed blocked, :30092 open) does NOT")
print("  move the client. The fence must block :30092 too; for uncontrolled teams")
print("  only a broker-side write-admission fence can guarantee this.")
PY
log "S3 done. ledger=$LEDGER"
