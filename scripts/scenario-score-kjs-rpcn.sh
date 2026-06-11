#!/usr/bin/env bash
# Re-measure kafkajs + RPCN under the DR approach through ONE controlled failover, to
# refresh Section 6 with proper numbers (runbook comments 3/4/5/7):
#   - kafkajs: sticky-switch producer WITH the app-level send-timeout fix.
#   - RPCN:    dual-read consumer (two kafka_franz inputs + dedup) - the proper
#              dual-read config, not the old multi-seed run.
# A kafkajs sticky producer (partition 4) feeds the shared topic; both the kjs and
# rpcn dual-read consumers read it. Scores producer RTO + each consumer scorecard.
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
TOPIC="${TOPIC:-dr-test}"; PART="${PART:-4}"
OUT="${OUT:-/tmp/kjs-rpcn-$(date +%s)}"; mkdir -p "$OUT"

log "kjs+rpcn DR failover scoring -> $OUT"
preflight_clean "$TOPIC"
# ConfigMaps: kjs source, rpcn pipelines, and the shared env the rpcn deploy reads.
kubectl --context "$KCTX_P" -n clients create configmap node-kafkajs-src \
  --from-file=index.js=clients/node-kafkajs/index.js --dry-run=client -o yaml | kubectl --context "$KCTX_P" apply -f - >/dev/null
kubectl --context "$KCTX_P" -n clients create configmap shadow-dr-client-env \
  --from-literal=PRIMARY_SEED="$P_SEED" --from-literal=SHADOW_SEED="$S_SEED" \
  --from-literal=BOOTSTRAP_SERVERS="$P_SEED" --from-literal=TOPIC="$TOPIC" \
  --from-literal=CONNECT_TIMEOUT=2s --from-literal=METADATA_MAX_AGE=5s \
  --dry-run=client -o yaml | kubectl --context "$KCTX_P" apply -f - >/dev/null
# RPCN dual-read: pipeline config is the canonical source at clients/rpcn/consumer-dualread.yaml.
kubectl --context "$KCTX_P" -n clients create configmap rpcn-dualread-pipelines \
  --from-file=consumer-dualread.yaml=clients/rpcn/consumer-dualread.yaml \
  --dry-run=client -o yaml | kubectl --context "$KCTX_P" apply -f - >/dev/null
kubectl --context "$KCTX_P" apply -f k8s/clients/rpcn-dualread.yaml >/dev/null

kjs() { # name role extra_env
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
          image: node:20-slim
          command: ["/bin/sh","-c"]
          args: ["cd /tmp && npm install --silent --no-save kafkajs >/dev/null 2>&1 && NODE_PATH=/tmp/node_modules exec node /config/index.js"]
          env:
            - { name: CLIENT_NAME, value: "kjs" }
            - { name: ROLE, value: "$2" }
            - { name: PARTITION, value: "$PART" }
            - { name: TOPIC, value: "$TOPIC" }
            - { name: PRIMARY_SEED, value: "$P_SEED" }
            - { name: SHADOW_SEED, value: "$S_SEED" }
            - { name: BOOTSTRAP_SERVERS, value: "$P_SEED" }
            - { name: GROUP, value: "kjs-dualread" }
            - { name: CONNECT_TIMEOUT_MS, value: "2000" }
            - { name: REQUEST_TIMEOUT_MS, value: "4000" }
            $3
            - { name: SASL_USERNAME, valueFrom: { secretKeyRef: { name: byoc-workload-credentials, key: username } } }
            - { name: SASL_PASSWORD, valueFrom: { secretKeyRef: { name: byoc-workload-credentials, key: password } } }
          volumeMounts: [{ name: src, mountPath: /config, readOnly: true }]
      volumes:
        - name: src
          configMap: { name: node-kafkajs-src, items: [{ key: index.js, path: index.js }] }
YAML
}
# kafkajs needs SASL too - kjs index.js reads SASL_* + builds the kafkajs sasl block.
kjs kjs-producer-switch producer_switch '- { name: RATE_PER_SEC, value: "50" }
            - { name: STICKY, value: "true" }
            - { name: SWITCH_AFTER_FAILURES, value: "3" }
            - { name: SEND_TIMEOUT_MS, value: "4000" }
            - { name: SECONDARY_SEND_TIMEOUT_MS, value: "120000" }'
kjs kjs-dualread dualread ''

kubectl --context "$KCTX_P" -n clients rollout status deploy/kjs-producer-switch --timeout=150s >/dev/null 2>&1 || true
kubectl --context "$KCTX_P" -n clients rollout status deploy/rpcn-dualread --timeout=150s >/dev/null 2>&1 || true
for d in kjs-producer-switch kjs-dualread rpcn-dualread; do
  ( kubectl --context "$KCTX_P" -n clients logs -f deploy/$d --since=1s > "$OUT/$d.jsonl" 2>/dev/null ) &
done
log "clients up; baseline 35s"; sleep 35

log "=== FAILOVER: fence primary (outage) + promote secondary ==="
FENCE_TS=$(date +%s)
bash scripts/fence.sh primary --mode outage 2>&1 | grep -v -E '_encode|_decode' | sed 's/^/   /'
bash scripts/promote-shadow.sh 2>&1 | grep -v -E '_encode|_decode' | sed 's/^/   /'
log "promoted; 70s for clients to settle on the secondary"; sleep 70

# stop the producer, wait for the consumers to catch up (quiescence) before scoring
kubectl --context "$KCTX_P" -n clients delete deploy/kjs-producer-switch --grace-period=5 >/dev/null 2>&1 || true
PROD_MAX="$(grep -oE '"seq":[0-9]+' "$OUT/kjs-producer-switch.jsonl" 2>/dev/null | grep -oE '[0-9]+' | sort -n | tail -1)"
wait_quiescent "$OUT/kjs-dualread.jsonl" "${PROD_MAX:-0}" 120
# capture restartCounts
for d in kjs-dualread rpcn-dualread; do
  rc=$(kubectl --context "$KCTX_P" -n clients get pod -l app=$d -o jsonpath='{.items[0].status.containerStatuses[0].restartCount}' 2>/dev/null || echo "?")
  echo "  $d restartCount: $rc" >> "$OUT/restarts.txt"
done
pkill -f "logs -f deploy/kjs" 2>/dev/null || true; pkill -f "logs -f deploy/rpcn" 2>/dev/null || true

log "=== SCORE (fence_ts=$FENCE_TS) ==="
echo "--- restarts ---"; cat "$OUT/restarts.txt" 2>/dev/null
echo "--- kafkajs producer RTO ---"
LEDGER_FILE="$OUT/kjs-producer-switch.jsonl" bash scripts/score-producer.sh kjs-producer-switch "$FENCE_TS" 2>&1 | grep -v -E '_encode|_decode' | grep -vE 'usage'
echo "--- kafkajs dual-read consumer ---"
LEDGER_FILE="$OUT/kjs-dualread.jsonl" bash scripts/score-failover.sh kjs-dualread kjs-producer-switch 60000 "$FENCE_TS" 2>&1 | grep -v -E '_encode|_decode' | tail -12
echo "--- RPCN dual-read consumer ---"
LEDGER_FILE="$OUT/rpcn-dualread.jsonl" bash scripts/score-failover.sh rpcn-dualread kjs-producer-switch 60000 "$FENCE_TS" 2>&1 | grep -v -E '_encode|_decode' | tail -12
final_reconcile "$TOPIC"
kubectl --context "$KCTX_P" -n clients delete deploy/kjs-dualread rpcn-dualread --grace-period=5 >/dev/null 2>&1 || true
log "done. ledgers in $OUT  (env left promoted -> run reset-to-steady-state.sh next)"
