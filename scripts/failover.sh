#!/usr/bin/env bash
# failover.sh [--mode controlled|outage]
#
# Orchestrates the Approach B failover, in the order the design requires:
#
#   1. FENCE primary      (block + drop client path to the old primary, all brokers)
#   2. CONFIRM not writable (prove no client path to the old primary remains)
#   3. PROMOTE shadow     (drain SL, then FailOver -> shadow topics writable)
#   4. UNFENCE shadow     (clients rebootstrap from their seed list and resume)
#
# Clients (configured once with BOTH clusters' seeds) are never touched. The
# RPO at sever is recorded to .test-windows.json along with timing.
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"
need jq

MODE="controlled"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --mode) MODE="$2"; shift 2 ;;
    *) die "unknown arg: $1" ;;
  esac
done

WINDOW_FILE="${WINDOW_FILE:-$PROJECT_DIR/.test-windows.json}"
SL_NAME="${SHADOW_LINK_NAME:-operational-to-dr}"
t_start=$(date +%s)

log "=== FAILOVER start (mode=$MODE, SL=$SL_NAME) ==="

log "[1/4] FENCE primary"
"$SCRIPT_DIR/fence.sh" primary --mode "$MODE"
t_fence=$(date +%s)

log "[2/4] CONFIRM primary not writable"
"$SCRIPT_DIR/confirm-not-writable.sh" primary

log "[3/4] PROMOTE shadow (drain + FailOver)"
promote_out="$("$SCRIPT_DIR/promote-shadow.sh")"
echo "$promote_out"
RPO="$(printf '%s\n' "$promote_out" | sed -n 's/^RPO_MESSAGES=//p' | tail -1)"
t_promote=$(date +%s)

log "[4/4] UNFENCE shadow"
"$SCRIPT_DIR/unfence.sh" shadow
t_done=$(date +%s)

# Record the failover window + RPO (clients' resume RTO is measured separately
# by the reconciliation step from the per-client ledgers).
[[ -f "$WINDOW_FILE" ]] || echo '{}' > "$WINDOW_FILE"
tmp=$(mktemp)
jq --arg rpo "${RPO:-unknown}" --arg s "$t_start" --arg f "$t_fence" \
   --arg p "$t_promote" --arg d "$t_done" \
   '.failover = {start:($s|tonumber), fenced:($f|tonumber), promoted:($p|tonumber),
                 done:($d|tonumber), fence_to_promote_s:(($p|tonumber)-($f|tonumber)),
                 rpo_messages_at_sever:$rpo}' \
   "$WINDOW_FILE" > "$tmp" && mv "$tmp" "$WINDOW_FILE"

log "=== FAILOVER complete: RPO=${RPO:-unknown} msgs, fence->promote=$((t_promote - t_fence))s ==="
log "clients should now be resuming against the shadow. Run scripts/score-failover.sh"
log "+ scripts/topic-truth.sh to score continuity and confirm zero loss from cluster truth."
