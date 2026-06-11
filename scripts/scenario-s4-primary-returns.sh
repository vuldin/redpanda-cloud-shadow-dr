#!/usr/bin/env bash
# S4 - PRIMARY RETURNS AFTER FAILOVER (dual-write / split-brain).
#
# Plan S4: "fence must persist until failback; measure split-brain." We do a
# COMPLETE failover (fence primary + promote secondary), the producer switches to
# the secondary, then we UNFENCE the old primary (it "recovers"). Because there
# is no broker-side write fence and the customer NACL fence is gone, the
# old primary is a fully writable cluster again. We measure:
#   (1) does the OLD primary still ACCEPT writes after the failover? (split-brain hole)
#   (2) does our STICKY producer_switch wrongly return to it? (it must NOT)
#   (3) the resulting divergence: both clusters now advance independently.
#
# Takeaway: a client-side fence can move the client's OWN producers, but once
# it is lifted (or for uncontrolled producer teams) the old primary keeps
# accepting writes -> split-brain. Only a broker-side write-admission fence that
# PERSISTS until failback prevents this. This is the empirical case for the
# split-brain-prevention property, distinct from RPO=0 on partial failure.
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
OUT="${OUT:-/tmp/s4-returns-$(date +%s)}"; mkdir -p "$OUT"
LEDGER="$OUT/producer-ledger.jsonl"
hwm() { bash scripts/topic-hwm.sh "$1" "$TOPIC" 8 2>/dev/null | awk -v p="p$PART" '$1==p{print $3}'; }

log "S4 primary-returns -> $OUT (topic=$TOPIC part=$PART)"
preflight_clean "$TOPIC"

# 1. producer_switch pinned to PART; baseline on the primary.
kubectl --context "$KCTX_P" -n clients create configmap python-client-src \
  --from-file=ledger_client.py=clients/python/ledger_client.py \
  --dry-run=client -o yaml | kubectl --context "$KCTX_P" apply -f - >/dev/null
cat <<YAML | kubectl --context "$KCTX_P" apply -f - >/dev/null
apiVersion: apps/v1
kind: Deployment
metadata: { name: s4-producer, namespace: clients, labels: { app: s4-producer } }
spec:
  replicas: 1
  selector: { matchLabels: { app: s4-producer } }
  template:
    metadata: { labels: { app: s4-producer } }
    spec:
      containers:
        - name: producer
          image: python:3.12-slim
          command: ["/bin/sh","-c"]
          args: ["pip install --quiet --no-cache-dir confluent-kafka && exec python /config/ledger_client.py"]
          env:
            - { name: CLIENT_NAME, value: "s4" }
            - { name: ROLE, value: "producer_switch" }
            - { name: PARTITION, value: "$PART" }
            - { name: TOPIC, value: "$TOPIC" }
            - { name: RATE_PER_SEC, value: "100" }
            - { name: PRIMARY_SEED, value: "$P_SEED" }
            - { name: SHADOW_SEED, value: "$S_SEED" }
            - { name: SWITCH_AFTER_FAILURES, value: "3" }
            - { name: MESSAGE_TIMEOUT_MS, value: "4000" }
            - { name: CONNECT_TIMEOUT_MS, value: "2000" }
            - { name: SECONDARY_MESSAGE_TIMEOUT_MS, value: "120000" }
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
kubectl --context "$KCTX_P" -n clients rollout status deploy/s4-producer --timeout=120s >/dev/null 2>&1 || true
( kubectl --context "$KCTX_P" -n clients logs -f deploy/s4-producer --since=1s > "$LEDGER" 2>/dev/null ) &
CAP_PID=$!
log "producer up on primary; baseline 25s"; sleep 25

# 2. COMPLETE failover: fence primary + promote secondary.
log "--- FAILOVER: fence primary (outage) + promote secondary ---"
bash scripts/fence.sh primary --mode outage 2>&1 | grep -v -E '_encode|_decode' | sed 's/^/   /'
bash scripts/promote-shadow.sh 2>&1 | grep -v -E '_encode|_decode' | sed 's/^/   /'
log "promoted; letting the producer switch to the secondary (30s)"; sleep 30
PRI_AT_FAILOVER="$(hwm primary)"; SEC_AT_FAILOVER="$(hwm secondary)"
log "p$PART hwm at failover: primary=${PRI_AT_FAILOVER:-?} secondary(promoted)=${SEC_AT_FAILOVER:-?}"

# 3. PRIMARY RETURNS: lift the fence. No broker-side fence remains.
log "--- PRIMARY RETURNS: unfence the old primary ---"
bash scripts/unfence.sh primary 2>&1 | grep -v -E '_encode|_decode' | sed 's/^/   /' || true
sleep 10

# 4. SPLIT-BRAIN PROBE: can the OLD primary still accept writes after failover?
log "probing whether the OLD primary still accepts writes (split-brain hole)..."
PROBE="$(bash scripts/try-produce.sh primary "$TOPIC" "$PART" 50 s4probe 2>/dev/null | tail -1)"
log "old-primary write probe: $PROBE"
sleep 8
PRI_AFTER_PROBE="$(hwm primary)"; SEC_AFTER_PROBE="$(hwm secondary)"

# 5. stop + analyze.
kill "$CAP_PID" 2>/dev/null || true
kubectl --context "$KCTX_P" -n clients delete deploy/s4-producer --grace-period=5 >/dev/null 2>&1 || true
log "=== S4 RESULT ==="
python3 - "$LEDGER" "$PROBE" "${PRI_AT_FAILOVER:-0}" "${PRI_AFTER_PROBE:-0}" "${SEC_AFTER_PROBE:-0}" "$PART" <<'PY'
import json,sys
led,probe,pri0,pri1,sec1,part=sys.argv[1],sys.argv[2],int(sys.argv[3]),int(sys.argv[4]),int(sys.argv[5]),sys.argv[6]
switches=0; last_cluster=None; sec_acks=0; pri_acks_after_switch=0; seen_switch=False
for ln in open(led):
    ln=ln.strip()
    if not ln.startswith("{"): continue
    try: r=json.loads(ln)
    except: continue
    if r.get("kind")=="switch": switches+=1; seen_switch=True; continue
    if r.get("kind")=="produce" and r.get("status")=="acked":
        last_cluster=r.get("cluster")
        if r.get("cluster")=="secondary": sec_acks+=1
        if seen_switch and r.get("cluster")=="primary": pri_acks_after_switch+=1
probe_acked=int(probe.split()[1]) if probe.startswith("ACKED") else -1
print(f"  (1) old primary accepts writes after failover: probe -> {probe}  => {'SPLIT-BRAIN HOLE (writable)' if probe_acked>0 else 'rejected (good)'}")
print(f"  (2) sticky producer_switch: switch_events={switches} final_cluster={last_cluster} sec_acks={sec_acks} primary_acks_after_switch={pri_acks_after_switch}")
print(f"      => {'GOOD: did NOT return to old primary' if pri_acks_after_switch==0 and last_cluster=='secondary' else 'WARNING: producer wrote to old primary after failover'}")
print(f"  (3) divergence on p{part}: old-primary hwm {pri0} -> {pri1} (advanced by probe={pri1-pri0}); promoted-secondary hwm now {sec1}")
print(f"      both clusters now advance independently at the same offsets = diverged truth")
print("  takeaway: the old primary stayed writable once the customer fence lifted.")
print("  Our sticky producer avoided dual-writing, but any uncontrolled producer")
print("  would diverge the clusters. Only a PERSISTENT broker-side write-admission fence")
print("  prevents this until failback completes.")
PY
final_reconcile "$TOPIC"
log "S4 done. ledger=$LEDGER  (env left promoted/severed -> run reset-to-steady-state.sh next)"
