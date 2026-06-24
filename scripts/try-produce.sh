#!/usr/bin/env bash
# Try to produce N records to a topic/partition on one cluster; report how many
# acked. Used to confirm whether a cluster ACCEPTS writes (split-brain / fence
# checks). Complements confirm-not-writable.sh (which asserts a produce FAILS).
#
# Usage:  try-produce.sh <primary|secondary> [topic] [partition] [count] [key]
# Stdout: "ACKED <n> of <count>"  (n>0 => cluster accepted writes)
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR/.."
source scripts/common.sh
[[ -f .env ]] && source .env

ROLE="${1:?usage: try-produce.sh <primary|secondary> [topic] [partition] [count] [key]}"
TOPIC="${2:-dr-test}"; PART="${3:-7}"; COUNT="${4:-10}"; KEY="${5:-probe}"
KCTX="$(kctx_for_role "$ROLE")"
SEED="$(tf_output_json "$(tf_dir_for_role "$ROLE")" byoc_seed_brokers | jq -r '.[0]')"
U="$(kubectl --context "$KCTX" -n clients get secret byoc-workload-credentials -o jsonpath='{.data.username}' | base64 -d)"
P="$(kubectl --context "$KCTX" -n clients get secret byoc-workload-credentials -o jsonpath='{.data.password}' | base64 -d)"
POD="tryprod-$ROLE-$RANDOM"

kubectl --context "$KCTX" -n clients delete pod "$POD" --ignore-not-found >/dev/null 2>&1 || true
kubectl --context "$KCTX" -n clients run "$POD" --image=python:3.12-slim --restart=Never \
  --env="SEED=$SEED" --env="U=$U" --env="P=$P" --env="TOPIC=$TOPIC" \
  --env="PART=$PART" --env="COUNT=$COUNT" --env="KEY=$KEY" \
  --command -- /bin/sh -c \
  'pip install -q --no-cache-dir confluent-kafka >/dev/null 2>&1; python3 -c "
from confluent_kafka import Producer
import os
acked=[0]
def cb(e,m):
    if e is None: acked[0]+=1
p=Producer({\"bootstrap.servers\":os.environ[\"SEED\"],\"security.protocol\":\"SASL_SSL\",\"sasl.mechanism\":\"SCRAM-SHA-256\",\"sasl.username\":os.environ[\"U\"],\"sasl.password\":os.environ[\"P\"],\"message.timeout.ms\":8000,\"acks\":\"all\",\"socket.connection.setup.timeout.ms\":4000})
n=int(os.environ[\"COUNT\"])
for i in range(n):
    p.produce(os.environ[\"TOPIC\"], value=f\"probe-{i}\".encode(), key=os.environ[\"KEY\"].encode(), partition=int(os.environ[\"PART\"]), on_delivery=cb)
p.flush(25)
print(f\"ACKED {acked[0]} of {n}\")
"' >/dev/null 2>&1 || true

for _ in $(seq 1 40); do
  ph="$(kubectl --context "$KCTX" -n clients get pod "$POD" -o jsonpath='{.status.phase}' 2>/dev/null || true)"
  [[ "$ph" == "Succeeded" || "$ph" == "Failed" ]] && break; sleep 3
done
kubectl --context "$KCTX" -n clients logs "$POD" 2>/dev/null | grep -E '^ACKED ' || echo "ACKED 0 of $COUNT"
kubectl --context "$KCTX" -n clients delete pod "$POD" --ignore-not-found >/dev/null 2>&1 || true
