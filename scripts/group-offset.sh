#!/usr/bin/env bash
# Cluster truth: the COMMITTED offset of a consumer group on one cluster.
# Non-destructive: spins a one-shot confluent-kafka pod that calls committed()
# for the group (it does NOT join, consume, or commit). Used by the S10
# consumer-group test to PROVE the shadow link synced a group's offset from the
# primary onto the secondary (group_filters "*") before reading.
#
# Usage:  group-offset.sh <primary|secondary> <group> [topic] [num_partitions]
# Stdout: "pN <committed_offset>" per partition (-1001 = no commit), then
#         "TOTAL_COMMITTED <sum of non-negative offsets>".
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR/.."
source scripts/common.sh
[[ -f .env ]] && source .env

ROLE="${1:?usage: group-offset.sh <primary|secondary> <group> [topic] [num_partitions]}"
GROUP="${2:?group required}"
TOPIC="${3:-dr-test}"
NP="${4:-8}"
KCTX="$(kctx_for_role "$ROLE")"
SEED="$(tf_output_json "$(tf_dir_for_role "$ROLE")" byoc_seed_brokers | jq -r '.[0]')"
U="$(kubectl --context "$KCTX" -n clients get secret byoc-workload-credentials -o jsonpath='{.data.username}' | base64 -d)"
P="$(kubectl --context "$KCTX" -n clients get secret byoc-workload-credentials -o jsonpath='{.data.password}' | base64 -d)"
POD="grpoff-$ROLE-$RANDOM"

kubectl --context "$KCTX" -n clients delete pod "$POD" --ignore-not-found >/dev/null 2>&1 || true
kubectl --context "$KCTX" -n clients run "$POD" --image=python:3.12-slim --restart=Never \
  --env="SEED=$SEED" --env="U=$U" --env="P=$P" --env="TOPIC=$TOPIC" --env="NP=$NP" --env="GRP=$GROUP" \
  --command -- /bin/sh -c \
  'pip install -q --no-cache-dir confluent-kafka >/dev/null 2>&1; python3 -c "
from confluent_kafka import Consumer, TopicPartition
import os
c=Consumer({\"bootstrap.servers\":os.environ[\"SEED\"],\"group.id\":os.environ[\"GRP\"],\"security.protocol\":\"SASL_SSL\",\"sasl.mechanism\":\"SCRAM-SHA-256\",\"sasl.username\":os.environ[\"U\"],\"sasl.password\":os.environ[\"P\"]})
tps=[TopicPartition(os.environ[\"TOPIC\"],p) for p in range(int(os.environ[\"NP\"]))]
res=c.committed(tps,timeout=20)
tot=0
for tp in res:
    off=tp.offset
    if off is not None and off>=0: tot+=off
    print(f\"p{tp.partition} {off}\")
print(f\"TOTAL_COMMITTED {tot}\")
c.close()
"' >/dev/null 2>&1 || true

for _ in $(seq 1 40); do
  ph="$(kubectl --context "$KCTX" -n clients get pod "$POD" -o jsonpath='{.status.phase}' 2>/dev/null || true)"
  [[ "$ph" == "Succeeded" || "$ph" == "Failed" ]] && break; sleep 3
done
kubectl --context "$KCTX" -n clients logs "$POD" 2>/dev/null | grep -E '^p[0-9]+ |^TOTAL_COMMITTED ' || true
kubectl --context "$KCTX" -n clients delete pod "$POD" --ignore-not-found >/dev/null 2>&1 || true
