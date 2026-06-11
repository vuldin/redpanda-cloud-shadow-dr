#!/usr/bin/env bash
# score-producer.sh <producer_deploy> <fence_ts_epoch> [tail]   (or LEDGER_FILE=...)
#
# Authoritative producer failover RTO for an explicit-switch (producer_switch)
# client, from the PRODUCER's own ledger. We measure fence -> first secondary
# ack, NOT last-primary-ack -> first-secondary-ack: an idempotent producer's
# delivery callbacks for primary records can fire LATE (after the switch), which
# makes a last-primary-ack measure go negative. fence_ts (the outage) and the
# first durable secondary ack are both reliable, so their difference is the real
# write-downtime. Also reports the switch event + rewind + producer-side loss
# (acked seqs never acked on either cluster).
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"
need kubectl; need python3

PROD="${1:?usage: score-producer.sh <producer_deploy> <fence_ts> [tail]}"
FENCE_TS="${2:?need fence_ts epoch}"
TAIL="${3:-100000}"
KCTX_P="$(kctx_for_role primary)"

src() { if [[ -n "${LEDGER_FILE:-}" ]]; then cat "$LEDGER_FILE"; else kubectl --context "$KCTX_P" -n clients logs "deploy/$PROD" --tail="$TAIL" 2>/dev/null; fi; }

src | PROD="$PROD" FENCE_TS="$FENCE_TS" python3 -c '
import json, sys, os
fence_ns=int(float(os.environ["FENCE_TS"])*1e9)
last_primary_ack=None; first_secondary_ack=None; sw=None
acked={"primary":set(),"secondary":set()}
for ln in sys.stdin:
    ln=ln.strip()
    if not ln.startswith("{"): continue
    try: o=json.loads(ln)
    except: continue
    if o.get("kind")=="switch": sw=o
    if o.get("kind")=="produce" and o.get("status")=="acked":
        c=o.get("cluster"); s=o.get("seq"); t=o.get("ts_ns")
        if c=="primary":
            acked["primary"].add(s)
            if last_primary_ack is None or t>last_primary_ack: last_primary_ack=t
        elif c=="secondary":
            acked["secondary"].add(s)
            if first_secondary_ack is None or t<first_secondary_ack: first_secondary_ack=t
out={"producer":os.environ["PROD"],"fence_ts":os.environ["FENCE_TS"]}
if first_secondary_ack:
    out["producer_rto_s"]=round((first_secondary_ack-fence_ns)/1e9,1)  # fence -> first secondary ack
else:
    out["producer_rto_s"]=None; out["note"]="no secondary ack yet (did it switch?)"
if sw: out["switch"]={"at_seq":sw.get("at_seq"),"last_acked":sw.get("last_acked"),"rewound":(sw.get("at_seq",0)-sw.get("last_acked",-1)-1)}
allk=acked["primary"]|acked["secondary"]
if allk:
    lo,hi=min(allk),max(allk)
    out["producer_side_loss"]=sum(1 for s in range(lo,hi+1) if s not in allk)
    out["acked_on_both"]=len(acked["primary"]&acked["secondary"])
print(json.dumps(out))
'
