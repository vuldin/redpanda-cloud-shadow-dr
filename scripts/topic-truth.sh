#!/usr/bin/env bash
# Authoritative cluster-truth loss check: consume a topic from EARLIEST on one
# cluster and report, per client, the distinct seq count, max seq, and GAPS in
# 0..max. Contiguous (0 gaps) = no loss. This is the reliable loss signal - it
# reads what is actually durable on the cluster, independent of any in-process
# producer/consumer ledger that can be truncated at teardown or drop lines under
# backpressure. Run it at the END of a scenario (after a quiescence wait) for the
# definitive loss number.
#
# Usage:  topic-truth.sh <primary|secondary> [topic] [idle_polls]
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR/.."
source scripts/common.sh
[[ -f .env ]] && source .env

ROLE="${1:?usage: topic-truth.sh <primary|secondary> [topic] [idle_polls]}"
TOPIC="${2:-dr-test}"; IDLE="${3:-8}"
KCTX="$(kctx_for_role "$ROLE")"
SEED="$(tf_output_json "$(tf_dir_for_role "$ROLE")" byoc_seed_brokers | jq -r '.[0]')"
U="$(kubectl --context "$KCTX" -n clients get secret byoc-workload-credentials -o jsonpath='{.data.username}' | base64 -d)"
P="$(kubectl --context "$KCTX" -n clients get secret byoc-workload-credentials -o jsonpath='{.data.password}' | base64 -d)"
POD="truth-$ROLE-$RANDOM"

kubectl --context "$KCTX" -n clients delete pod "$POD" --ignore-not-found >/dev/null 2>&1 || true
kubectl --context "$KCTX" -n clients run "$POD" --image=python:3.12-slim --restart=Never \
  --env="SEED=$SEED" --env="U=$U" --env="P=$P" --env="TOPIC=$TOPIC" --env="IDLE=$IDLE" \
  --command -- /bin/sh -c \
  'pip install -q --no-cache-dir confluent-kafka >/dev/null 2>&1; python3 -c "
from confluent_kafka import Consumer
import os,json,time
c=Consumer({\"bootstrap.servers\":os.environ[\"SEED\"],\"group.id\":\"truth-\"+str(time.time()),\"security.protocol\":\"SASL_SSL\",\"sasl.mechanism\":\"SCRAM-SHA-256\",\"sasl.username\":os.environ[\"U\"],\"sasl.password\":os.environ[\"P\"],\"auto.offset.reset\":\"earliest\"})
c.subscribe([os.environ[\"TOPIC\"]])
by={}; idle=0; lim=int(os.environ[\"IDLE\"])
while idle<lim:
    m=c.poll(2.0)
    if m is None: idle+=1; continue
    if m.error(): continue
    idle=0
    try:
        v=json.loads(m.value()); cl=v.get(\"client\",\"?\"); s=v.get(\"seq\")
        if s is not None: by.setdefault(cl,set()).add(s)
    except: pass
for cl in sorted(by):
    sq=by[cl]; mx=max(sq); gaps=[s for s in range(0,mx+1) if s not in sq]
    st=(\"CONTIGUOUS_NO_LOSS\" if not gaps else (\"first_gaps=\"+str(gaps[:8])))
    print(f\"TRUTH client={cl} distinct={len(sq)} max={mx} gaps={len(gaps)} {st}\")
if not by: print(\"TRUTH no_records\")
"' >/dev/null 2>&1 || true

for _ in $(seq 1 40); do
  ph="$(kubectl --context "$KCTX" -n clients get pod "$POD" -o jsonpath='{.status.phase}' 2>/dev/null || true)"
  [[ "$ph" == "Succeeded" || "$ph" == "Failed" ]] && break; sleep 3
done
kubectl --context "$KCTX" -n clients logs "$POD" 2>/dev/null | grep -E '^TRUTH ' || echo "TRUTH (no output - pod $ph)"
kubectl --context "$KCTX" -n clients delete pod "$POD" --ignore-not-found >/dev/null 2>&1 || true
