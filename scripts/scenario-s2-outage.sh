#!/usr/bin/env bash
# S2 - TOTAL REGION OUTAGE. Measures the un-replicated RPO tail of a no-drain
# promote and contrasts it with S1 (drain-first -> RPO 0).
#
# What the RPO of a total outage actually is:
#   In a real region loss the source brokers die WITH the region, so the shadow
#   link cannot drain. The RPO is exactly the async backlog the SL had not yet
#   replicated at the instant of death:
#       RPO_outage = sum_partitions( source_high_watermark - high_watermark )   (the SL "lag")
#   So this test measures the SL lag under sustained max-rate load: that lag IS
#   the worst-case total-outage RPO. We also do a demonstrative no-drain promote
#   (force-killing the producers first, to model the region dying so the primary
#   cannot overshoot) and read both clusters' frozen high-watermarks for the
#   realized divergence.
#
# Why we measure the lag rather than freeze a giant backlog: the cross-region SL
# out-replicates customer-side producers (lag stays near 0), and the SL's
# replication path runs inside the managed broker VPCs, so it cannot be throttled
# or cut customer-side to force a large backlog. The lag distribution under load
# is therefore the honest, reproducible RPO characterization. A materially larger
# RPO requires sustained produce > replication bandwidth, or SL impairment.
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR/.."
source scripts/common.sh
source scripts/lib-byoc-admin.sh
source scripts/scenario-lib.sh
[[ -f .env ]] && source .env

SL_NAME="${SHADOW_LINK_NAME:-operational-to-dr}"
KCTX_P="$(kctx_for_role primary)"
KCTX_S="$(kctx_for_role secondary)"
DEST_API="$(tf_output "$(tf_dir_for_role secondary)" byoc_dataplane_api_url)"
P_SEED="$(tf_output_json "$(tf_dir_for_role primary)" byoc_seed_brokers | jq -r '.[0]')"
TOPIC="${TOPIC:-dr-test}"
FLOOD_PARTS="${FLOOD_PARTS:-0 1 2 3 4 5 6 7}"
FLOOD_SECONDS="${FLOOD_SECONDS:-75}"
OUT="${OUT:-/tmp/s2-outage-$(date +%s)}"; mkdir -p "$OUT"
TOKEN="$(mint_cloud_token)"

lag_now() { shadowlink_topic_status "$KCTX_S" "$DEST_API" "$TOKEN" "$SL_NAME" \
  | jq -r '[.shadow_topics[].partitions[] | ((.source_high_watermark|tonumber) - (.high_watermark|tonumber))] | add // 0' 2>/dev/null || echo -1; }

log "S2 total-outage RPO -> $OUT (SL=$SL_NAME topic=$TOPIC flood=${FLOOD_SECONDS}s parts='$FLOOD_PARTS')"
preflight_clean "$TOPIC"
kubectl --context "$KCTX_P" -n clients get secret byoc-workload-credentials >/dev/null \
  || die "byoc-workload-credentials secret missing on primary"
log "steady-state lag: $(lag_now)"

# 1. script ConfigMap + flood producers (one per partition, max rate).
kubectl --context "$KCTX_P" -n clients create configmap python-client-src \
  --from-file=ledger_client.py=clients/python/ledger_client.py \
  --dry-run=client -o yaml | kubectl --context "$KCTX_P" apply -f - >/dev/null
for p in $FLOOD_PARTS; do
cat <<YAML | kubectl --context "$KCTX_P" apply -f - >/dev/null
apiVersion: apps/v1
kind: Deployment
metadata: { name: s2-flood-$p, namespace: clients, labels: { app: s2-flood } }
spec:
  replicas: 1
  selector: { matchLabels: { app: s2-flood-$p } }
  template:
    metadata: { labels: { app: s2-flood-$p } }
    spec:
      terminationGracePeriodSeconds: 1
      containers:
        - name: producer
          image: python:3.12-slim
          command: ["/bin/sh","-c"]
          args: ["pip install --quiet --no-cache-dir confluent-kafka && exec python /config/ledger_client.py"]
          env:
            - { name: CLIENT_NAME, value: "s2flood" }
            - { name: ROLE, value: "producer" }
            - { name: PARTITION, value: "$p" }
            - { name: TOPIC, value: "$TOPIC" }
            - { name: RATE_PER_SEC, value: "0" }
            - { name: BOOTSTRAP_SERVERS, value: "$P_SEED" }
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
done
log "flood on partitions: $FLOOD_PARTS (pip install ~20s, then sampling SL lag for ${FLOOD_SECONDS}s)"

# 2. sample SL lag for the flood window (this distribution = the total-outage RPO).
: > "$OUT/lag-samples.txt"
deadline=$(( $(date +%s) + FLOOD_SECONDS ))
while [[ $(date +%s) -lt $deadline ]]; do
  l="$(lag_now)"; printf '%s %s\n' "$(date +%s)" "$l" >> "$OUT/lag-samples.txt"
  printf '%s lag=%s\n' "$(date +%H:%M:%S)" "$l" >&2
done

# 3. DEMONSTRATIVE no-drain promote: force-kill the producers (region dies, primary
#    cannot overshoot), then promote immediately, then read both frozen hwms.
log "force-killing producers (model region death) + promoting with NO drain"
for p in $FLOOD_PARTS; do
  kubectl --context "$KCTX_P" -n clients delete deploy/s2-flood-$p --grace-period=0 --force >/dev/null 2>&1 || true
done
resp="$(dataplane_rpc "$KCTX_S" "$DEST_API" "$TOKEN" "v1/shadow-links/${SL_NAME}/failover" "{}")"
printf '%s' "$resp" > "$OUT/failover-resp.json"
log "promote issued; reading frozen high-watermarks on both clusters"
bash scripts/topic-hwm.sh primary   "$TOPIC" 8 > "$OUT/primary-hwm.txt"   2>/dev/null
bash scripts/topic-hwm.sh secondary "$TOPIC" 8 > "$OUT/secondary-hwm.txt" 2>/dev/null

# 4. report.
log "=== S2 RESULT ==="
python3 - "$OUT/lag-samples.txt" "$OUT/primary-hwm.txt" "$OUT/secondary-hwm.txt" <<'PY'
import sys,statistics
lags=[int(x.split()[1]) for x in open(sys.argv[1]) if x.split() and x.split()[1].lstrip('-').isdigit() and int(x.split()[1])>=0]
def total(path):
    for ln in open(path):
        if ln.startswith("TOTAL_HWM"): return int(ln.split()[1])
    return -1
pri=total(sys.argv[2]); sec=total(sys.argv[3])
if lags:
    print(f"  SL lag under load (records): min={min(lags)} median={int(statistics.median(lags))} max={max(lags)}  (n={len(lags)})")
    print(f"  >>> worst-case TOTAL-OUTAGE RPO (instant-of-death lag) = {max(lags)} records")
print(f"  post-promote frozen hwm: primary={pri} secondary={sec}  realized_divergence={pri-sec if pri>=0 and sec>=0 else 'n/a'}")
print("  note: realized divergence ~0 means the SL drained the in-flight tail before the sever took effect")
print("        (partial failure). A true region death freezes the SL at the lag above = the RPO.")
PY
log "S2 done. artifacts in $OUT (lag-samples.txt, primary-hwm.txt, secondary-hwm.txt, failover-resp.json)"
