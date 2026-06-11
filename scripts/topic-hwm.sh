#!/usr/bin/env bash
# Cluster truth: per-partition + total high-watermark for a topic on one cluster.
# Spins a one-shot confluent-kafka pod in the clients ns and reads
# get_watermark_offsets directly (independent of the shadow-link status API).
# Reused by the scenario scripts to measure real divergence between clusters.
#
# Usage:  topic-hwm.sh <primary|secondary> [topic] [num_partitions]
# Stdout: "pN <lo> <hi>" per partition, then "TOTAL_HWM <sum>".
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR/.."
source scripts/common.sh
[[ -f .env ]] && source .env

ROLE="${1:?usage: topic-hwm.sh <primary|secondary> [topic] [num_partitions]}"
TOPIC="${2:-dr-test}"
NP="${3:-8}"
KCTX="$(kctx_for_role "$ROLE")"
SEED="$(tf_output_json "$(tf_dir_for_role "$ROLE")" byoc_seed_brokers | jq -r '.[0]')"
U="$(kubectl --context "$KCTX" -n clients get secret byoc-workload-credentials -o jsonpath='{.data.username}' | base64 -d)"
P="$(kubectl --context "$KCTX" -n clients get secret byoc-workload-credentials -o jsonpath='{.data.password}' | base64 -d)"
POD="hwm-$ROLE-$RANDOM"

kubectl --context "$KCTX" -n clients delete pod "$POD" --ignore-not-found >/dev/null 2>&1 || true
kubectl --context "$KCTX" -n clients run "$POD" --image=python:3.12-slim --restart=Never \
  --env="SEED=$SEED" --env="U=$U" --env="P=$P" --env="TOPIC=$TOPIC" --env="NP=$NP" \
  --command -- /bin/sh -c \
  'pip install -q --no-cache-dir confluent-kafka >/dev/null 2>&1; python3 -c "
from confluent_kafka import Consumer, TopicPartition
import os
c=Consumer({\"bootstrap.servers\":os.environ[\"SEED\"],\"group.id\":\"hwm-probe\",\"security.protocol\":\"SASL_SSL\",\"sasl.mechanism\":\"SCRAM-SHA-256\",\"sasl.username\":os.environ[\"U\"],\"sasl.password\":os.environ[\"P\"]})
tot=0
for p in range(int(os.environ[\"NP\"])):
    lo,hi=c.get_watermark_offsets(TopicPartition(os.environ[\"TOPIC\"],p),timeout=20)
    tot+=hi; print(f\"p{p} {lo} {hi}\")
print(f\"TOTAL_HWM {tot}\")
"' >/dev/null 2>&1 || true

for _ in $(seq 1 40); do
  ph="$(kubectl --context "$KCTX" -n clients get pod "$POD" -o jsonpath='{.status.phase}' 2>/dev/null || true)"
  [[ "$ph" == "Succeeded" || "$ph" == "Failed" ]] && break; sleep 3
done
kubectl --context "$KCTX" -n clients logs "$POD" 2>/dev/null | grep -E '^p[0-9]+ |^TOTAL_HWM ' || true
kubectl --context "$KCTX" -n clients delete pod "$POD" --ignore-not-found >/dev/null 2>&1 || true
