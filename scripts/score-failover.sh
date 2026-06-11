#!/usr/bin/env bash
# score-failover.sh <consumer_deploy> [producer_deploy] [tail_lines]
#
# Produces ONE uniform failover scorecard for ANY client, so every
# client in the matrix is measured identically. Everything is derived from the
# dual-read consumer's JSON-Lines ledger (kubectl logs) + pod restartCount, which
# is language-agnostic (every client emits the same ledger fields per
# docs/client-contract.md). Metrics:
#
#   restarts_consumer / restarts_producer : pod restartCount (gate: must be 0)
#   served_by_flip                        : did delivery move primary->secondary
#   delivered / distinct / duplicates     : dedup correctness (dups must be 0)
#   gaps (RPO / silent_loss)              : missing seqs in the delivered run -
#                                           a record acked but on NEITHER cluster
#                                           is never delivered => this is the RPO
#                                           AND the silent-loss number for this approach
#   producer_rto_ms (= failover RTO)      : gap in reconstructed produce_ts
#                                           (produce_ts = ts_ns - e2e_ms) that
#                                           spans the fence = how long the
#                                           PRODUCER could not write. This is the
#                                           real failover RTO. A dual-read
#                                           consumer's "delivery gap" just mirrors
#                                           this (it can only deliver as fast as
#                                           records are produced), so we do NOT
#                                           report a separate consumer RTO.
#   consumer_max_staleness_ms             : max e2e_ms among records DELIVERED
#                                           after the fence = the consumer's own
#                                           added latency through the cutover
#                                           (stays small for dual-read; excludes
#                                           the startup backlog by windowing).
#   verdict                               : PASS iff restarts=0 AND dups=0 AND
#                                           gaps=0 (no loss) AND served_by flipped
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"
need kubectl; need python3

CONS="${1:?usage: score-failover.sh <consumer_deploy> [producer_deploy] [tail_lines] [fence_ts_epoch]}"
PROD="${2:-rpcn-producer}"
TAIL="${3:-60000}"
FENCE_TS="${4:-}"   # epoch seconds of the fence/outage; falls back to .test-windows.json
KCTX_P="$(kctx_for_role primary)"
NS=clients
if [[ -z "$FENCE_TS" && -f "$PROJECT_DIR/.test-windows.json" ]]; then
  FENCE_TS="$(jq -r '.failover.fenced // empty' "$PROJECT_DIR/.test-windows.json" 2>/dev/null || true)"
fi

rc() { # restartCount for a deployment's pod (0 if not found)
  kubectl --context "$KCTX_P" -n "$NS" get pod -l "app=$1" \
    -o jsonpath='{.items[0].status.containerStatuses[0].restartCount}' 2>/dev/null || echo "?"
}
RC_CONS="$(rc "$CONS")"; RC_PROD="$(rc "$PROD")"

# Source the ledger from a captured FILE if given (reliable; survives kubelet log
# rotation), else from kubectl logs (fast, but only the recent ~10MB is retained
# -- score promptly after a failover or the boundary rotates out). Capture a
# durable ledger with: scripts/capture-ledgers.sh <deploy...>
ledger_source() {
  if [[ -n "${LEDGER_FILE:-}" ]]; then cat "$LEDGER_FILE"
  else kubectl --context "$KCTX_P" -n "$NS" logs "deploy/$CONS" --tail="$TAIL" 2>/dev/null; fi
}
ledger_source \
  | grep -E '"kind":"consume"' \
  | RC_CONS="$RC_CONS" RC_PROD="$RC_PROD" CONS="$CONS" PROD="$PROD" FENCE_TS="${FENCE_TS:-}" python3 -c '
import json, sys, os
from collections import Counter
fence_ns = int(float(os.environ["FENCE_TS"]) * 1e9) if os.environ.get("FENCE_TS") else None
rows=[]
for ln in sys.stdin:
    ln=ln.strip()
    if not ln.startswith("{"): continue
    try: o=json.loads(ln)
    except Exception: continue
    if o.get("kind")=="consume" and o.get("seq") is not None:
        rows.append(o)
out={"consumer":os.environ["CONS"],"producer":os.environ["PROD"],
     "fence_ts":os.environ.get("FENCE_TS") or "global-max(no fence_ts)",
     "restarts_consumer":os.environ["RC_CONS"],"restarts_producer":os.environ["RC_PROD"]}
if not rows:
    out["error"]="no consume ledger rows (logs rotated? wrong deploy?)"
    print(json.dumps(out,indent=2)); sys.exit(0)
cnt=Counter(r["seq"] for r in rows)
uniq=sorted(cnt)
dups=sum(c-1 for c in cnt.values() if c>1)
gaps=[(a,b,b-a-1) for a,b in zip(uniq,uniq[1:]) if b!=a+1]
total_gap=sum(g[2] for g in gaps)
# served_by flip (in delivery order)
flip=None; prev=None
for r in sorted(rows,key=lambda r:r.get("ts_ns",0)):
    sv=r.get("served_by")
    if prev and sv and sv!=prev: flip={"from":prev,"to":sv,"at_seq":r["seq"]}
    if sv: prev=sv
sv_counts=dict(Counter(r.get("served_by") for r in rows if r.get("served_by")))
# producer RTO = produce_ts gap spanning the fence (produce_ts = ts_ns - e2e_ms)
pts=sorted((r["ts_ns"]-r["e2e_ms"]*1e6) for r in rows if r.get("e2e_ms") is not None and r.get("ts_ns"))
def gap_at_fence(vals):
    best=None
    for a,b in zip(vals,vals[1:]):
        span=b-a
        if fence_ns is not None:
            if a<=fence_ns<=b: return span
        else:
            if best is None or span>best: best=span
    return best
prod_rto_ns=gap_at_fence(pts)
# consumer added latency = max e2e among records DELIVERED after the fence
post=[r["e2e_ms"] for r in rows if r.get("e2e_ms") is not None and (fence_ns is None or r.get("ts_ns",0)>=(fence_ns or 0))]
cons_stale=max(post) if post else None
verdict="PASS" if (str(out["restarts_consumer"])=="0" and dups==0 and total_gap==0 and flip) else "FAIL/REVIEW"
out.update({
  "delivered":len(rows),"distinct_seq":len(uniq),"duplicates":dups,
  "seq_min":uniq[0],"seq_max":uniq[-1],
  "gaps_rpo_silentloss":total_gap,"gap_detail":gaps[:5],
  "served_by_counts":sv_counts,"served_by_flip":flip,
  "producer_rto_ms":(round(prod_rto_ns/1e6,1) if prod_rto_ns is not None else None),
  "consumer_max_staleness_ms":(round(cons_stale,1) if cons_stale is not None else None),
  "verdict":verdict,
})
print(json.dumps(out,indent=2))
'
